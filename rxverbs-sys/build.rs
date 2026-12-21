use std::env;
use std::path::PathBuf;

fn main() {
    let lib = pkg_config::Config::new()
        .atleast_version("1.8")
        .probe("libibverbs")
        .expect("libibverbs not found (install libibverbs-dev / rdma-core)");

    let mut shim = cc::Build::new();
    shim.file("shim.c").warnings(true);
    for p in &lib.include_paths {
        shim.include(p);
    }
    shim.compile("rxverbs_shim");
    println!("cargo:rerun-if-changed=shim.c");

    let mut b = bindgen::Builder::default()
        .header_contents("wrapper.h", "#include <infiniband/verbs.h>\n")
        .allowlist_function("ibv_.*")
        .allowlist_type("ibv_.*")
        .allowlist_var("IBV_.*")
        // The inline functions are reached through the shim instead
        .blocklist_function("ibv_(post_recv|poll_cq|create_flow|destroy_flow|query_port)")
        .constified_enum_module("ibv_qp_type")
        .constified_enum_module("ibv_qp_state")
        .constified_enum_module("ibv_wc_status")
        .constified_enum_module("ibv_wc_opcode")
        .constified_enum_module("ibv_flow_spec_type")
        .constified_enum_module("ibv_flow_attr_type")
        .bitfield_enum("ibv_access_flags")
        .bitfield_enum("ibv_qp_attr_mask")
        .derive_default(true)
        .prepend_enum_name(false)
        .layout_tests(true)
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()));
    for p in &lib.include_paths {
        b = b.clang_arg(format!("-I{}", p.display()));
    }
    // If libclang's own resource headers (stddef.h etc.; Ubuntu package
    // libclang-common-N-dev) are missing, fall back on the C compiler's.
    if let Some(dir) = compiler_include_dir() {
        b = b.clang_arg(format!("-idirafter{dir}"));
    }
    let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join("bindings.rs");
    b.generate().expect("bindgen failed").write_to_file(out).unwrap();
}

/// The C compiler's freestanding header directory, e.g. /usr/lib/gcc/<triple>/13/include
fn compiler_include_dir() -> Option<String> {
    let cc = cc::Build::new().get_compiler();
    let out = std::process::Command::new(cc.path())
        .arg("-print-file-name=include")
        .output()
        .ok()?;
    let dir = String::from_utf8(out.stdout).ok()?.trim().to_string();
    std::path::Path::new(&dir).join("stddef.h").exists().then_some(dir)
}
