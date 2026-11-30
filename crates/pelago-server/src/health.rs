//! Lightweight HTTP/1.1 `/health`, `/livez`, `/readyz`, and Prometheus `/metrics` server for `pelagod`.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use pelago_node::NodeHandle;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;
use tracing::debug;

use crate::metrics::{PROMETHEUS_CONTENT_TYPE, render_prometheus};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_REQ_BYTES: usize = 8192;
const MAX_CONCURRENT_PROBES: usize = 128;

/// Serves HTTP `/health`, `/livez`, `/readyz`, and `/metrics` on `addr` until `shutdown` resolves.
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

/// Serves HTTP `/health`, `/livez`, `/readyz`, and `/metrics` on an already-bound [`TcpListener`].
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

    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_PROBES));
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
                        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let h = node.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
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

enum ReadHead {
    Empty,
    Ready(usize),
    TooLarge,
}

async fn read_http_head(stream: &mut TcpStream, buf: &mut [u8]) -> io::Result<ReadHead> {
    let deadline = Instant::now() + PROBE_TIMEOUT;
    let mut len = 0usize;
    loop {
        if has_header_terminator(&buf[..len]) {
            return Ok(ReadHead::Ready(len));
        }
        if len >= buf.len() {
            return Ok(ReadHead::TooLarge);
        }
        let n = tokio::time::timeout_at(deadline, stream.read(&mut buf[len..]))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "health read timeout"))??;
        if n == 0 {
            return Ok(if len == 0 { ReadHead::Empty } else { ReadHead::Ready(len) });
        }
        len += n;
    }
}

fn has_header_terminator(buf: &[u8]) -> bool {
    buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n")
}

async fn handle_conn(mut stream: TcpStream, node: NodeHandle) -> io::Result<()> {
    let mut buf = [0u8; MAX_REQ_BYTES];
    let n = match read_http_head(&mut stream, &mut buf).await? {
        ReadHead::Empty => return Ok(()),
        ReadHead::TooLarge => {
            return write_response(
                &mut stream,
                "431 Request Header Fields Too Large",
                "text/plain",
                "request header fields too large\n",
                false,
            )
            .await;
        }
        ReadHead::Ready(n) => n,
    };

    let Ok(req) = std::str::from_utf8(&buf[..n]) else {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain",
            "bad request\n",
            false,
        )
        .await;
    };
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("");
    if method.is_empty() || target.is_empty() || !version.starts_with("HTTP/") {
        return write_response(
            &mut stream,
            "400 Bad Request",
            "text/plain",
            "bad request\n",
            false,
        )
        .await;
    }

    if method != "GET" && method != "HEAD" {
        return write_response_with_headers(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain",
            "Allow: GET, HEAD\r\n",
            "method not allowed\n",
            false,
        )
        .await;
    }

    let is_head = method == "HEAD";
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let (status, content_type, body) = match path {
        "/livez" => check_livez(&node).await,
        "/readyz" => check_readyz(&node, query).await,
        "/health" => check_health(&node, query).await,
        "/metrics" => check_metrics(&node).await,
        _ => ("404 Not Found", "text/plain", "not found\n".to_owned()),
    };

    write_response(&mut stream, status, content_type, &body, is_head).await
}

fn alarm_name(code: u8) -> Option<&'static str> {
    match code {
        1 => Some("NOSPACE"),
        2 => Some("CORRUPT"),
        _ => None,
    }
}

fn first_unexcluded_alarm(alarms: &[(u64, u8)], query: &str) -> Option<&'static str> {
    let mut excluded = Vec::new();
    for kv in query.split('&') {
        if let Some(val) = kv.strip_prefix("exclude=") {
            excluded.push(val);
        }
    }
    for &(_, code) in alarms {
        if let Some(name) = alarm_name(code)
            && !excluded.contains(&name)
        {
            return Some(name);
        }
    }
    None
}

async fn check_livez(node: &NodeHandle) -> (&'static str, &'static str, String) {
    match tokio::time::timeout(PROBE_TIMEOUT, node.status()).await {
        Ok(Ok(st)) if !st.fenced => ("200 OK", "text/plain", "ok\n".to_owned()),
        Ok(Ok(_)) => ("503 Service Unavailable", "text/plain", "replica fenced\n".to_owned()),
        _ => ("503 Service Unavailable", "text/plain", "node unavailable\n".to_owned()),
    }
}

async fn check_metrics(node: &NodeHandle) -> (&'static str, &'static str, String) {
    match tokio::time::timeout(PROBE_TIMEOUT, node.metrics()).await {
        Ok(Ok(m)) => ("200 OK", PROMETHEUS_CONTENT_TYPE, render_prometheus(&m)),
        _ => ("503 Service Unavailable", "text/plain", "node unavailable\n".to_owned()),
    }
}

async fn check_readyz(node: &NodeHandle, query: &str) -> (&'static str, &'static str, String) {
    if node.is_fenced() {
        return ("503 Service Unavailable", "text/plain", "replica fenced\n".to_owned());
    }
    match tokio::time::timeout(PROBE_TIMEOUT, node.alarms(true)).await {
        Ok(Ok((_, alarms))) => {
            if let Some(name) = first_unexcluded_alarm(&alarms, query) {
                ("503 Service Unavailable", "text/plain", format!("ALARM {name}\n"))
            } else {
                ("200 OK", "text/plain", "ok\n".to_owned())
            }
        }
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
    match tokio::time::timeout(PROBE_TIMEOUT, node.alarms(!serializable)).await {
        Ok(Ok((_, alarms))) => {
            if let Some(name) = first_unexcluded_alarm(&alarms, query) {
                (
                    "503 Service Unavailable",
                    "application/json",
                    format!(r#"{{"health":"false","reason":"ALARM {name}"}}"#),
                )
            } else {
                ("200 OK", "application/json", r#"{"health":"true","reason":""}"#.to_owned())
            }
        }
        _ => (
            "503 Service Unavailable",
            "application/json",
            r#"{"health":"false","reason":"quorum unavailable"}"#.to_owned(),
        ),
    }
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
    is_head: bool,
) -> io::Result<()> {
    write_response_with_headers(stream, status, content_type, "", body, is_head).await
}

async fn write_response_with_headers(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    extra_headers: &str,
    body: &str,
    is_head: bool,
) -> io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status}\r\n{extra_headers}Content-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    tokio::time::timeout(PROBE_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        if !is_head {
            stream.write_all(body.as_bytes()).await?;
        }
        stream.flush().await?;
        let _ = stream.shutdown().await;
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "health write timeout"))?
}
