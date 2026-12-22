// Compile the kernels to PTX. Without nvcc the build still succeeds with empty
// PTX, and whatever needs the kernels says so at run time.
use std::{env, fs, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-env-changed=NVCC");
    let nvcc = env::var("NVCC").unwrap_or_else(|_| {
        if std::path::Path::new("/usr/local/cuda/bin/nvcc").exists() {
            "/usr/local/cuda/bin/nvcc".into()
        } else {
            "nvcc".into()
        }
    });
    for kernel in ["bitshuffle", "jungfrau"] {
        let source = format!("kernels/{kernel}.cu");
        println!("cargo:rerun-if-changed={source}");
        let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join(format!("{kernel}.ptx"));
        let ok = Command::new(&nvcc)
            .args([
                "-ptx",
                "-arch=sm_90",
                "-O3",
                "-std=c++20",
                "--expt-relaxed-constexpr",
                &source,
                "-o",
            ])
            .arg(&out)
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !ok {
            println!("cargo:warning=nvcc failed or missing ({nvcc}); {source} unavailable");
            fs::write(&out, "").unwrap();
        }
    }
}
