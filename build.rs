fn main() {
    println!("cargo::rerun-if-changed=Cargo.toml");
    #[cfg(windows)]
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        res.compile()
            .expect("failed to compile Windows resource metadata");
    }
}
