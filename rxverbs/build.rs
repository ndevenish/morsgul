// Compile kernels/bench.cu to PTX for the gpu-bench binary. Without nvcc the
// build still succeeds with an empty PTX, and gpu-bench says so at run time.
use std::{env, fs, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=kernels/bench.cu");
    println!("cargo:rerun-if-env-changed=NVCC");
    let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join("bench.ptx");
    let nvcc = env::var("NVCC").unwrap_or_else(|_| {
        if std::path::Path::new("/usr/local/cuda/bin/nvcc").exists() {
            "/usr/local/cuda/bin/nvcc".into()
        } else {
            "nvcc".into()
        }
    });
    let ok = Command::new(&nvcc)
        .args([
            "-ptx",
            "-arch=sm_90",
            "-O3",
            "-std=c++20",
            "--expt-relaxed-constexpr",
            "kernels/bench.cu",
            "-o",
        ])
        .arg(&out)
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !ok {
        println!("cargo:warning=nvcc failed or missing ({nvcc}); gpu-bench kernels unavailable");
        fs::write(&out, "").unwrap();
    }
}
