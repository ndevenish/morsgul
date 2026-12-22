#![deny(clippy::indexing_slicing)]

use std::collections::HashMap;

use clap::Parser;
use colored::Colorize;
use epicars::{ServerBuilder, ServerEvent, providers::IntercomProvider};
use morsgul::pvs::{MetaPv, MetaPvOptions};
use time::macros::format_description;
use tokio::{select, sync::broadcast::error::RecvError};
use tracing::{debug, info, level_filters::LevelFilter};
use tracing_subscriber::{filter::Targets, fmt::time::LocalTime, prelude::*};

#[derive(Parser)]
struct Options {
    /// Show every read of a PV. Twice for all debug output.
    #[clap(short, action = clap::ArgAction::Count)]
    verbose: u8,
    /// Starting value of a numeric PV, e.g. NumCapture=100. Can be repeated.
    #[arg(long, value_name = "PV=VALUE", value_parser = parse_setting)]
    set: Vec<(String, i32)>,
    /// Value of the PV called Wavelength, in Angstrom
    #[arg(long, default_value_t = 1.0)]
    wavelength: f64,
    #[command(flatten)]
    pvs: MetaPvOptions,
}

fn parse_setting(s: &str) -> Result<(String, i32), String> {
    let (name, value) = s.split_once('=').ok_or("expected PV=VALUE")?;
    let known = [
        MetaPv::NumCapture,
        MetaPv::RunMode,
        MetaPv::PedestalFrames,
        MetaPv::PedestalLoops,
    ];
    if !known.iter().any(|pv| pv.to_string() == name) {
        return Err(format!("can only set {known:?}"));
    }
    let value = value.parse().map_err(|e| format!("{value}: {e}"))?;
    Ok((name.to_string(), value))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() {
    let opts = Options::parse();
    // One -v is for our own messages, as epicars has many more
    let (own, others) = match opts.verbose {
        0 => (LevelFilter::INFO, LevelFilter::INFO),
        1 => (LevelFilter::DEBUG, LevelFilter::INFO),
        2 => (LevelFilter::DEBUG, LevelFilter::DEBUG),
        3.. => (LevelFilter::TRACE, LevelFilter::TRACE),
    };
    let format = tracing_subscriber::fmt::layer()
        .with_timer(LocalTime::new(format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:3]"
        )))
        .with_target(opts.verbose > 1)
        .with_level(opts.verbose > 1);
    let filter = Targets::new()
        .with_default(others)
        .with_target(module_path!(), own);
    tracing_subscriber::registry()
        .with(format)
        .with(filter)
        .init();

    let pvs = &opts.pvs;
    let initial = |pv: MetaPv| {
        let set = opts.set.iter().rfind(|(name, _)| *name == pv.to_string());
        set.map_or(0, |(_, value)| *value)
    };
    let mut provider = IntercomProvider::new();

    let _pv_path = provider
        .build_pv(&pvs.name(MetaPv::FilePath), String::new())
        .minimum_length(128)
        .rbv(true)
        .build()
        .unwrap();
    let _pv_name = provider
        .build_pv(&pvs.name(MetaPv::FileName), String::new())
        .rbv(true)
        .minimum_length(128)
        .build()
        .unwrap();
    let _pv_count = provider
        .build_pv(&pvs.name(MetaPv::NumCapture), initial(MetaPv::NumCapture))
        .rbv(true)
        .build()
        .unwrap();
    let _pv_count_captured = provider
        .build_pv(&pvs.name(MetaPv::NumCaptured), 0i32)
        .build()
        .unwrap();
    let _pv_subfolder = provider
        .build_pv(&pvs.name(MetaPv::Subfolder), 0i8)
        .rbv(true)
        .build()
        .unwrap();
    let _pv_ready = provider
        .build_pv(&pvs.name(MetaPv::Ready), 0i8)
        .rbv(true)
        .build()
        .unwrap();
    let _pv_run_mode = provider
        .build_pv(&pvs.name(MetaPv::RunMode), initial(MetaPv::RunMode))
        .rbv(true)
        .build()
        .unwrap();
    let _pv_pedestal_frames = provider
        .build_pv(
            &pvs.name(MetaPv::PedestalFrames),
            initial(MetaPv::PedestalFrames),
        )
        .rbv(true)
        .build()
        .unwrap();
    let _pv_pedestal_loops = provider
        .build_pv(
            &pvs.name(MetaPv::PedestalLoops),
            initial(MetaPv::PedestalLoops),
        )
        .rbv(true)
        .build()
        .unwrap();

    let _pv_wavelength = provider
        .add_pv(&format!("{}Wavelength", pvs.meta_prefix), opts.wavelength)
        .unwrap();

    let mut server = ServerBuilder::new(provider).start().await.unwrap();

    // The widest name, so that what happened to each PV lines up
    let name_width = [
        MetaPv::FilePath,
        MetaPv::FileName,
        MetaPv::NumCapture,
        MetaPv::NumCaptured,
        MetaPv::Subfolder,
        MetaPv::Ready,
        MetaPv::RunMode,
        MetaPv::PedestalFrames,
        MetaPv::PedestalLoops,
    ]
    .map(|pv| pvs.name(pv).len() + "_RBV:".len())
    .into_iter()
    .max()
    .unwrap_or(0);

    let listen = server.listen_to_events();
    let listener = tokio::spawn(async move {
        watch_lifecycle(listen, name_width).await;
    });

    select! {
        _ = listener => {},
        _ = server.join() => {},
        _ = tokio::signal::ctrl_c() => {
            println!("Ctrl-C: Shutting down");
        },
    };
    // Wait for shutdown, unless another ctrl-c
    select! {
        _ = server.stop() => (),
        _ = tokio::signal::ctrl_c() => println!("Terminating"),
    };
}

async fn watch_lifecycle(
    mut recv: tokio::sync::broadcast::Receiver<ServerEvent>,
    name_width: usize,
) {
    let mut peers = HashMap::new();
    let mut client_id: HashMap<u64, String> = HashMap::new();
    let mut channel_names = HashMap::new();
    loop {
        let event = match recv.recv().await {
            Ok(event) => event,
            Err(RecvError::Closed) => break,
            Err(RecvError::Lagged(n)) => {
                info!("Warning: Lagged behind in server event listening (missed {n} events)");
                continue;
            }
        };

        match event {
            ServerEvent::CircuitOpened { id, peer } => {
                peers.insert(id, peer);
            }
            ServerEvent::CircuitClose { id } => {
                peers.remove(&id);
                client_id.remove(&id);
                channel_names.remove(&id);
            }
            ServerEvent::ClientIdentified {
                circuit_id,
                client_hostname,
                client_username,
            } => {
                let user_str = format!("{}@{}", client_username.magenta(), client_hostname.blue());
                client_id.insert(circuit_id, user_str);
                channel_names.insert(circuit_id, HashMap::new());
            }
            ServerEvent::CreateChannel {
                circuit_id,
                channel_id,
                channel_name,
            } => {
                channel_names
                    .entry(circuit_id)
                    .or_insert_with(HashMap::new)
                    .insert(channel_id, channel_name);
            }
            ServerEvent::ClearChannel {
                circuit_id,
                channel_id,
            } => {
                channel_names
                    .get_mut(&circuit_id)
                    .and_then(|v| v.remove(&channel_id));
            }
            ServerEvent::Read {
                circuit_id,
                channel_id,
                success,
            } => {
                let user_str = &client_id
                    .get(&circuit_id)
                    .cloned()
                    .unwrap_or_else(|| format!("(unknown user {}", circuit_id.to_string().green()));
                let channel_name = channel_names
                    .get(&circuit_id)
                    .and_then(|m| m.get(&channel_id))
                    .cloned()
                    .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                let name = format!("{:name_width$}", format!("{channel_name}:")).bold();
                // Clients may read all the time, to check that we are still here
                if success {
                    debug!("{name} {:5} by {user_str}", "Read".green());
                } else {
                    info!("{name} {} by {user_str}", "Read (failed)".red());
                }
            }
            ServerEvent::Write {
                circuit_id,
                channel_id,
                success,
            } => {
                let user_str = &client_id
                    .get(&circuit_id)
                    .cloned()
                    .unwrap_or_else(|| format!("(unknown user {}", circuit_id.to_string().green()));
                let channel_name = channel_names
                    .get(&circuit_id)
                    .and_then(|m| m.get(&channel_id))
                    .cloned()
                    .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                info!(
                    "{} {:5} by {user_str}",
                    format!("{:name_width$}", format!("{channel_name}:")).bold(),
                    if success {
                        "Write".yellow()
                    } else {
                        "Write (failed)".red()
                    },
                );
            }
            ServerEvent::Subscribe {
                circuit_id,
                channel_id,
            } => {
                let user_str = &client_id
                    .get(&circuit_id)
                    .cloned()
                    .unwrap_or_else(|| format!("(unknown user {}", circuit_id.to_string().green()));
                let channel_name = channel_names
                    .get(&circuit_id)
                    .and_then(|m| m.get(&channel_id))
                    .cloned()
                    .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                info!("{user_str} subscribed to {}", channel_name.bold());
            }
            ServerEvent::Unsubscribe {
                circuit_id,
                channel_id,
            } => {
                let user_str = &client_id
                    .get(&circuit_id)
                    .cloned()
                    .unwrap_or_else(|| format!("(unknown user {}", circuit_id.to_string().green()));
                let channel_name = channel_names
                    .get(&circuit_id)
                    .and_then(|m| m.get(&channel_id))
                    .cloned()
                    .unwrap_or(format!("(Unknown {circuit_id}:{channel_id})"));
                info!("{user_str} unsubscribed from {}", channel_name.bold());
            }
        }
    }
}
