use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = manifest_dir.join("../../proto");

    println!("cargo:rerun-if-changed={}", proto_root.display());

    let protos = [
        proto_root.join("rustflow/v1/common.proto"),
        proto_root.join("rustflow/v1/orchestration.proto"),
        proto_root.join("rustflow/v1/worker.proto"),
        proto_root.join("rustflow/v1/events.proto"),
    ];
    for proto in &protos {
        println!("cargo:rerun-if-changed={}", proto.display());
    }

    let protoc_path = protoc_bin_vendored::protoc_bin_path()?;
    let vendored_includes = protoc_bin_vendored::include_path()?;

    let mut prost_config = prost_build::Config::new();
    prost_config.protoc_executable(protoc_path);

    let includes = [proto_root, vendored_includes];

    tonic_prost_build::configure().compile_with_config(prost_config, &protos, &includes)?;
    Ok(())
}
