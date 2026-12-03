//! `ck-basal-harness`: the module against the mock hosts, over stdio. See
//! `basal_module::harness`.

fn main() -> std::process::ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    basal_module::harness::main()
}
