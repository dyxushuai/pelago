//! Compiles vendored etcd v3.7.2 protos with `protox` so no system `protoc` is needed.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let files = ["proto/etcd/api/etcdserverpb/rpc.proto"];
    let fds = protox::compile(files, ["proto"])?;
    tonic_prost_build::configure().bytes(".").compile_fds(fds)?;
    for f in ["proto/etcd/api/etcdserverpb/rpc.proto", "proto/etcd/api/mvccpb/kv.proto"] {
        println!("cargo:rerun-if-changed={f}");
    }
    Ok(())
}
