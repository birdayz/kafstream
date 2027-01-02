use prost::Message;

fn main() {
    let files = protox::compile(["proto/shop.proto"], ["proto"]).unwrap();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(out.join("descriptors.pb"), files.encode_to_vec()).unwrap();
    #[cfg(feature = "buffa-bench")]
    {
        use buffa_codegen::generated::descriptor::FileDescriptorSet;
        let descriptors = buffa_codegen::tooling_decode_options()
            .unwrap()
            .decode_from_slice::<FileDescriptorSet>(&files.encode_to_vec())
            .unwrap();
        let generated = buffa_codegen::generate(
            &descriptors.file,
            &["shop.proto".into()],
            &Default::default(),
        )
        .unwrap();
        for file in generated {
            std::fs::write(out.join(file.name), file.content).unwrap();
        }
    }
    prost_build::Config::new()
        .enable_type_names()
        // Columns for Postgres and Iceberg, which have no unsigned numbers.
        .type_attribute("Totals", "#[derive(kafstream::Row)]")
        .field_attribute("Totals.orders", "#[row(as = \"i64\")]")
        .compile_fds(files)
        .unwrap();
    println!("cargo:rerun-if-changed=proto");
}
