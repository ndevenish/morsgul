//! Read and write the run's PVs, as served by `fauxdin-meta`.
//!
//! Uses a port of its own on loopback, and a test prefix, so that it can neither
//! see nor answer for a real IOC. Keep this the only test in this file: it sets
//! environment variables.

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use epicars::Client;
use morsgul::pvs::{MetaPv, MetaPvOptions, RunMode};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn served_and_writable() {
    let port = std::net::UdpSocket::bind("127.0.0.1:0")
        .and_then(|s| s.local_addr())
        .unwrap()
        .port();
    let pvs = MetaPvOptions {
        meta_prefix: format!("TEST-{}:", std::process::id()),
        wavelength_pv: String::new(),
    };
    // SAFETY: nothing else is running in this process yet
    unsafe {
        std::env::set_var("EPICS_CA_SERVER_PORT", port.to_string());
        std::env::set_var("EPICS_CA_AUTO_ADDR_LIST", "NO");
        std::env::set_var("EPICS_CA_ADDR_LIST", "127.0.0.1");
    }
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_fauxdin-meta"))
            .args(["--meta-prefix", &pvs.meta_prefix])
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(20), async {
            let mut client = Client::new().await.unwrap();
            // The server may still be starting, so allow the first a few tries
            let mode = pvs.name(MetaPv::RunMode);
            let mut first = client.get::<i32>(&mode).await;
            for _ in 0..5 {
                if first.is_ok() {
                    break;
                }
                first = client.get::<i32>(&mode).await;
            }
            assert_eq!(first.unwrap(), RunMode::Normal as i32);

            for (pv, value) in [
                (MetaPv::RunMode, RunMode::Pedestal as i32),
                (MetaPv::NumCapture, 2000),
                (MetaPv::PedestalFrames, 20),
                (MetaPv::PedestalLoops, 50),
            ] {
                let name = pvs.name(pv);
                client.put(&name, value).await.unwrap();
                assert_eq!(client.get::<i32>(&name).await.unwrap(), value, "{name}");
            }
            client.stop().await;
        })
        .await
        .expect("timed out")
    });
}
