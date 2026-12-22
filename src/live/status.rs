//! PVs that say how the receiver is doing, for the control system to watch

use anyhow::{Result, anyhow};
use epicars::providers::IntercomProvider;
use epicars::providers::intercom::Intercom;
use epicars::{ServerBuilder, ServerHandle};

use crate::pvs::StatusPv;

/// Room for the names of every half module
const TEXT_LENGTH: usize = 1024;

/// What to publish at the end of a run
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Status {
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub modules_silent: Vec<String>,
    /// None if this run says nothing about them, to leave the PV as it is
    pub pedestals_bad: Option<Vec<String>>,
}

impl Status {
    /// Value of the `State` PV
    pub fn state(&self) -> i32 {
        match (self.errors.is_empty(), self.warnings.is_empty()) {
            (false, _) => 2,
            (true, false) => 1,
            (true, true) => 0,
        }
    }

    fn message(&self, run: u32) -> String {
        let all: Vec<_> = self.errors.iter().chain(&self.warnings).cloned().collect();
        match all.is_empty() {
            true => format!("Run {run}: OK"),
            false => format!("Run {run}: {}", all.join("; ")),
        }
    }
}

pub struct StatusPvs {
    state: Intercom<i32>,
    message: Intercom<String>,
    modules_silent: Intercom<String>,
    pedestals_bad: Intercom<String>,
}

impl StatusPvs {
    pub async fn serve(prefix: &str) -> Result<(Self, ServerHandle)> {
        let mut provider = IntercomProvider::new();
        let name = |pv: StatusPv| format!("{prefix}{pv}");
        let mut text = |pv: StatusPv, value: &str| {
            provider
                .build_pv(&name(pv), value.to_string())
                .minimum_length(TEXT_LENGTH)
                .read_only(true)
                .build()
                .map_err(|_| anyhow!("there are two PVs called {}", name(pv)))
        };
        let pvs = StatusPvs {
            message: text(StatusPv::Message, "No runs yet")?,
            modules_silent: text(StatusPv::ModulesSilent, "")?,
            pedestals_bad: text(StatusPv::PedestalsBad, "")?,
            state: provider
                .build_pv(&name(StatusPv::State), 0i32)
                .read_only(true)
                .build()
                .map_err(|_| anyhow!("there are two PVs called {}", name(StatusPv::State)))?,
        };
        let server = ServerBuilder::new(provider)
            .start()
            .await
            .map_err(|_| anyhow!("cannot start the EPICS server for the status PVs"))?;
        Ok((pvs, server))
    }

    pub fn publish(&self, run: u32, status: &Status) {
        let fit = |mut s: String| {
            // Leave room for the terminator
            while s.len() >= TEXT_LENGTH {
                s.pop();
            }
            s
        };
        self.message.store(fit(status.message(run)));
        self.modules_silent
            .store(fit(status.modules_silent.join(", ")));
        if let Some(bad) = &status.pedestals_bad {
            self.pedestals_bad.store(fit(bad.join(", ")));
        }
        // Last, so that whoever is told about it finds the rest up to date
        self.state.store(status.state());
    }
}
