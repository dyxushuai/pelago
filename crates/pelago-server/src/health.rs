//! Lightweight HTTP/1.1 `/health`, `/livez`, and `/readyz` probe server for `pelagod`.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use pelago_node::NodeHandle;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tracing::debug;

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_REQ_BYTES: usize = 8192;

/// Serves HTTP `/health`, `/livez`, and `/readyz` on `addr` until `shutdown` resolves.
///
/// # Errors
///
/// Returns [`io::Error`] if binding `addr` fails.
pub async fn serve_health<F>(addr: SocketAddr, node: NodeHandle, shutdown: F) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(addr).await?;
    serve_health_incoming(listener, node, shutdown).await
}

/// Serves HTTP `/health`, `/livez`, and `/readyz` on an already-bound [`TcpListener`].
///
/// # Errors
///
/// Returns [`io::Error`] on fatal listener failure.
pub async fn serve_health_incoming<F>(
    listener: TcpListener,
    node: NodeHandle,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let (sd_tx, mut sd_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown.await;
        let _ = sd_tx.send(true);
    });

    loop {
        tokio::select! {
            _ = sd_rx.changed() => {
                if *sd_rx.borrow() {
                    return Ok(());
                }
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let h = node.clone();
                        tokio::spawn(async move {
                            let _ = handle_conn(stream, h).await;
                        });
                    }
                    Err(e) => {
                        debug!("health accept error: {e}");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
    }
}

async fn handle_conn(mut stream: TcpStream, node: NodeHandle) -> io::Result<()> {
    let mut buf = [0u8; MAX_REQ_BYTES];
    let n = tokio::time::timeout(PROBE_TIMEOUT, stream.read(&mut buf))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "health read timeout"))??;
    if n == 0 {
        return Ok(());
    }

    let req = std::str::from_utf8(&buf[..n]).unwrap_or("");
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");

    if method != "GET" && method != "HEAD" {
        return write_response(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain",
            if method == "HEAD" { "" } else { "method not allowed\n" },
        )
        .await;
    }

    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let (status, content_type, body) = match path {
        "/livez" => check_livez(&node).await,
        "/readyz" => check_readyz(&node).await,
        "/health" => check_health(&node, query).await,
        _ => ("404 Not Found", "text/plain", "not found\n".to_owned()),
    };

    let wire_body = if method == "HEAD" { "" } else { body.as_str() };
    write_response(&mut stream, status, content_type, wire_body).await
}

async fn check_livez(node: &NodeHandle) -> (&'static str, &'static str, String) {
    match tokio::time::timeout(PROBE_TIMEOUT, node.status()).await {
        Ok(Ok(st)) if !st.fenced => ("200 OK", "text/plain", "ok\n".to_owned()),
        Ok(Ok(_)) => ("503 Service Unavailable", "text/plain", "replica fenced\n".to_owned()),
        _ => ("503 Service Unavailable", "text/plain", "node unavailable\n".to_owned()),
    }
}

async fn check_readyz(node: &NodeHandle) -> (&'static str, &'static str, String) {
    if node.is_fenced() {
        return ("503 Service Unavailable", "text/plain", "replica fenced\n".to_owned());
    }
    match tokio::time::timeout(PROBE_TIMEOUT, node.members(true)).await {
        Ok(Ok(_)) => ("200 OK", "text/plain", "ok\n".to_owned()),
        _ => ("503 Service Unavailable", "text/plain", "quorum unavailable\n".to_owned()),
    }
}

async fn check_health(node: &NodeHandle, query: &str) -> (&'static str, &'static str, String) {
    let serializable = query.split('&').any(|kv| kv == "serializable=true");
    if node.is_fenced() {
        return (
            "503 Service Unavailable",
            "application/json",
            r#"{"health":"false","reason":"replica fenced after storage failure"}"#.to_owned(),
        );
    }
    let ok = if serializable {
        matches!(tokio::time::timeout(PROBE_TIMEOUT, node.status()).await, Ok(Ok(st)) if !st.fenced)
    } else {
        matches!(tokio::time::timeout(PROBE_TIMEOUT, node.members(true)).await, Ok(Ok(_)))
    };
    if ok {
        ("200 OK", "application/json", r#"{"health":"true","reason":""}"#.to_owned())
    } else {
        (
            "503 Service Unavailable",
            "application/json",
            r#"{"health":"false","reason":"quorum unavailable"}"#.to_owned(),
        )
    }
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
) -> io::Result<()> {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await
}
