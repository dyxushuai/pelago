//! Wire-compatible etcd v3.7.2 protobuf and gRPC definitions.
//!
//! All generated modules preserve upstream `mvccpb` and `etcdserverpb` package, service,
//! message, and field numbers verbatim.

#![allow(missing_docs, clippy::all)]

pub mod mvccpb {
    tonic::include_proto!("mvccpb");
}

pub mod etcdserverpb {
    tonic::include_proto!("etcdserverpb");
}
