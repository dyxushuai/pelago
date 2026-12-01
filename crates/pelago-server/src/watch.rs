//! `etcdserverpb.Watch` bidirectional streaming gRPC service.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pelago_mvcc::KeyRange;
use pelago_node::NodeHandle;
use pelago_proto::etcdserverpb::watch_server::Watch;
use pelago_proto::etcdserverpb::{
    WatchCreateRequest, WatchRequest, WatchResponse, watch_create_request, watch_request,
};
use pelago_watch::{StreamId, WatchFilter, WatchMessage, WatchReceiver, WatchSpec, watch_channel};
use tokio::sync::{oneshot, watch};
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::convert::{from_event, header};

pub(crate) const DEFAULT_MAX_LIVE_WATCH_QUEUE: usize = 1024;

pub(crate) struct WatchGrpcStream {
    node: NodeHandle,
    rx: WatchReceiver,
    shutdown: watch::Receiver<bool>,
    _closed: Option<oneshot::Sender<()>>,
    done: bool,
}

impl std::fmt::Debug for WatchGrpcStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchGrpcStream").field("done", &self.done).finish()
    }
}

impl Stream for WatchGrpcStream {
    type Item = Result<WatchResponse, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done || *self.shutdown.borrow() {
            self.done = true;
            return std::task::Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(None) => {
                self.done = true;
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Some(WatchMessage::StreamError { reason })) => {
                self.done = true;
                std::task::Poll::Ready(Some(Err(Status::unavailable(reason))))
            }
            std::task::Poll::Ready(Some(other)) => {
                let resp = watch_msg_to_proto(&self.node, other);
                std::task::Poll::Ready(Some(Ok(resp)))
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct WatchService {
    node: NodeHandle,
    shutdown: watch::Receiver<bool>,
    next_stream_id: Arc<AtomicU64>,
    max_live_watch_queue: usize,
}

impl WatchService {
    pub(crate) fn new(
        node: NodeHandle,
        shutdown: watch::Receiver<bool>,
        max_live_watch_queue: usize,
    ) -> Self {
        Self {
            node,
            shutdown,
            next_stream_id: Arc::new(AtomicU64::new(1)),
            max_live_watch_queue: max_live_watch_queue.max(1),
        }
    }
}

#[tonic::async_trait]
impl Watch for WatchService {
    type WatchStream = WatchGrpcStream;

    async fn watch(
        &self,
        request: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        if self.node.is_fenced() {
            return Err(Status::unavailable("replica is fenced after a storage failure"));
        }
        let mut inbound = request.into_inner();
        let node = self.node.clone();
        let stream_id = StreamId(self.next_stream_id.fetch_add(1, Ordering::Relaxed));
        let mut req_sd = self.shutdown.clone();
        let stream_sd = self.shutdown.clone();

        let (hub_sink, hub_rx) = watch_channel(self.max_live_watch_queue);
        let (closed_tx, mut closed_rx) = oneshot::channel::<()>();

        // Handle incoming WatchRequest messages and clean up the stream namespace on close.
        let req_node = node.clone();
        tokio::spawn(async move {
            let mut inbound_open = true;
            loop {
                let item = tokio::select! {
                    _ = req_sd.changed() => {
                        if *req_sd.borrow() {
                            break;
                        }
                        continue;
                    }
                    _ = &mut closed_rx => break,
                    next = async {
                        if inbound_open {
                            inbound.next().await
                        } else {
                            std::future::pending().await
                        }
                    } => next,
                };
                let req = match item {
                    Some(Ok(req)) => req,
                    Some(Err(_)) => break,
                    None => {
                        // Client half-closed inbound (CloseSend); keep active watchers alive
                        // until the outbound stream drops or server shuts down.
                        inbound_open = false;
                        continue;
                    }
                };
                if hub_sink.is_failed() {
                    break;
                }
                match req.request_union {
                    Some(watch_request::RequestUnion::CreateRequest(cr)) => {
                        let spec = parse_watch_create(cr);
                        if req_node.create_watch(stream_id, spec, hub_sink.clone()).await.is_err() {
                            break;
                        }
                    }
                    Some(watch_request::RequestUnion::CancelRequest(cancel)) => {
                        let _ = req_node.cancel_watch(stream_id, cancel.watch_id).await;
                    }
                    Some(watch_request::RequestUnion::ProgressRequest(_)) => {
                        req_node.request_watch_progress(stream_id, hub_sink.clone()).await;
                    }
                    None => {}
                }
            }
            req_node.drop_watch_stream(stream_id).await;
        });

        Ok(Response::new(WatchGrpcStream {
            node,
            rx: hub_rx,
            shutdown: stream_sd,
            _closed: Some(closed_tx),
            done: false,
        }))
    }
}

fn parse_watch_create(cr: WatchCreateRequest) -> WatchSpec {
    let mut filters = Vec::new();
    for f in cr.filters {
        match watch_create_request::FilterType::try_from(f) {
            Ok(watch_create_request::FilterType::Noput) => filters.push(WatchFilter::NoPut),
            Ok(watch_create_request::FilterType::Nodelete) => filters.push(WatchFilter::NoDelete),
            Err(_) => {}
        }
    }
    WatchSpec {
        watch_id: if cr.watch_id != 0 { Some(cr.watch_id) } else { None },
        range: KeyRange::new(cr.key, cr.range_end),
        start_revision: cr.start_revision,
        prev_kv: cr.prev_kv,
        progress_notify: cr.progress_notify,
        filters,
    }
}

fn watch_msg_to_proto(node: &NodeHandle, msg: WatchMessage) -> WatchResponse {
    match msg {
        WatchMessage::Created { watch_id, revision } => WatchResponse {
            header: header(node, revision),
            watch_id,
            created: true,
            canceled: false,
            compact_revision: 0,
            cancel_reason: String::new(),
            fragment: false,
            events: Vec::new(),
        },
        WatchMessage::Rejected { revision, reason } => WatchResponse {
            header: header(node, revision),
            watch_id: -1,
            created: true,
            canceled: true,
            compact_revision: 0,
            cancel_reason: reason,
            fragment: false,
            events: Vec::new(),
        },
        WatchMessage::Events { watch_id, revision, events } => WatchResponse {
            header: header(node, revision),
            watch_id,
            created: false,
            canceled: false,
            compact_revision: 0,
            cancel_reason: String::new(),
            fragment: false,
            events: events.iter().cloned().map(from_event).collect(),
        },
        WatchMessage::Progress { watch_id, revision } => WatchResponse {
            header: header(node, revision),
            watch_id,
            created: false,
            canceled: false,
            compact_revision: 0,
            cancel_reason: String::new(),
            fragment: false,
            events: Vec::new(),
        },
        WatchMessage::Canceled { watch_id, revision, compact_revision, reason } => WatchResponse {
            header: header(node, revision),
            watch_id,
            created: false,
            canceled: true,
            compact_revision,
            cancel_reason: reason,
            fragment: false,
            events: Vec::new(),
        },
        WatchMessage::StreamError { .. } => unreachable!("handled before proto conversion"),
    }
}
