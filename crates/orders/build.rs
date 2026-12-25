use prost::Message;

fn main() {
    let files = protox::compile(["proto/shop.proto"], ["proto"]).unwrap();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(out.join("descriptors.pb"), files.encode_to_vec()).unwrap();
    prost_build::Config::new()
        .enable_type_names()
        .compile_fds(files)
        .unwrap();
    println!("cargo:rerun-if-changed=proto");
}
