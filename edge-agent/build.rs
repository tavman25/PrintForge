fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../proto");
    let descriptor = protox::compile(
        [
            proto_root.join("print/v1/edge.proto"),
            proto_root.join("print/v1/types.proto"),
        ],
        [&proto_root],
    )?;
    tonic_build::configure()
        .build_server(false)
        .compile_fds(descriptor)?;
    println!("cargo:rerun-if-changed=../proto");
    Ok(())
}
