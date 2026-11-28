//! `etcdserverpb.Watch` bidirectional streaming gRPC service.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use pelago_mvcc::KeyRange;
use pelago_node::NodeHandle;
use pelago_proto::etcdserverpb::watch_server::Watch;
use pelago_proto::etcdserverpb::{
    WatchCreateRequest, WatchRequest, WatchResponse, watch_create_request, watch_request,
};
use pelago_watch::{StreamId, WatchFilter, WatchMessage, WatchSpec, watch_channel};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::convert::{from_event, header};

const GRPC_WATCH_BUFFER: usize = 256;
pub(crate) const DEFAULT_MAX_LIVE_WATCH_QUEUE: usize = 1024;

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
    type WatchStream = ReceiverStream<Result<WatchResponse, Status>>;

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
        let mut fwd_sd = self.shutdown.clone();
        let mut req_sd = self.shutdown.clone();

        let grpc_buf = self.max_live_watch_queue.min(GRPC_WATCH_BUFFER);
        let (grpc_tx, grpc_rx) = mpsc::channel::<Result<WatchResponse, Status>>(grpc_buf);
        let (hub_sink, mut hub_rx) = watch_channel(self.max_live_watch_queue);
        let (fwd_closed_tx, mut fwd_closed_rx) = oneshot::channel::<()>();

        // Forward WatchHub messages to gRPC response stream until shutdown or disconnect.
        let fwd_node = node.clone();
        let fwd_tx = grpc_tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = fwd_sd.changed() => {
                        if *fwd_sd.borrow() {
                            break;
                        }
                    }
                    msg = hub_rx.recv() => {
                        let Some(msg) = msg else { break };
                        match msg {
                            WatchMessage::StreamError { reason } => {
                                tokio::select! {
                                    _ = fwd_sd.wait_for(|v| *v) => {}
                                    _ = fwd_tx.send(Err(Status::unavailable(reason))) => {}
                                }
                                break;
                            }
                            other => {
                                let resp = watch_msg_to_proto(&fwd_node, other);
                                let sent = tokio::select! {
                                    _ = fwd_sd.wait_for(|v| *v) => false,
                                    res = fwd_tx.send(Ok(resp)) => res.is_ok(),
                                };
                                if !sent {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            let _ = fwd_closed_tx.send(());
        });

        // Handle incoming WatchRequest messages and clean up the stream namespace on close.
        tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    _ = req_sd.changed() => {
                        if *req_sd.borrow() {
                            break;
                        }
                        continue;
                    }
                    _ = &mut fwd_closed_rx => break,
                    next = inbound.next() => next,
                };
                let Some(Ok(req)) = item else { break };
                if hub_sink.is_failed() {
                    break;
                }
                match req.request_union {
                    Some(watch_request::RequestUnion::CreateRequest(cr)) => {
                        let spec = parse_watch_create(cr);
                        if node.create_watch(stream_id, spec, hub_sink.clone()).await.is_err() {
                            break;
                        }
                    }
                    Some(watch_request::RequestUnion::CancelRequest(cancel)) => {
                        let _ = node.cancel_watch(stream_id, cancel.watch_id).await;
                    }
                    Some(watch_request::RequestUnion::ProgressRequest(_)) => {
                        node.request_watch_progress(stream_id, hub_sink.clone()).await;
                    }
                    None => {}
                }
            }
            node.drop_watch_stream(stream_id).await;
        });

        Ok(Response::new(ReceiverStream::new(grpc_rx)))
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
        range: KeyRange::new(Bytes::from(cr.key), Bytes::from(cr.range_end)),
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
            events: events.into_iter().map(from_event).collect(),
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
