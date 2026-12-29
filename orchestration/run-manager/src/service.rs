//! Entry client: durable acceptance followed by a detached worker process.
use crate::{Result, RunManager};
use orchestration_contract::run::*;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub struct Service {
    pub manager: RunManager,
    pub configuration: PathBuf,
    pub executable: PathBuf,
}

impl Service {
    pub fn start_run(&self, request: StartRequest) -> Result<StartResponse> {
        self.spawn_accepted(self.manager.start_run(request)?)
    }

    pub async fn supervise_worker(&self, run_id: &str) -> Result<()> {
        let exit = tokio::process::Command::new(&self.executable)
            .arg("--config")
            .arg(&self.configuration)
            .arg("worker")
            .arg(run_id)
            .status()
            .await;
        // Allow one final recheck across clock rounding, but bound wall-clock rollback.
        let deadline = Instant::now()
            + Duration::from_millis(crate::store::CLAIM_GRACE_MS)
            + Duration::from_secs(1);
        while let Some(remaining) = self.manager.worker_exited(run_id)? {
            let budget = deadline.saturating_duration_since(Instant::now());
            if budget.is_zero() {
                break;
            }
            tokio::time::sleep(remaining.min(budget)).await;
        }
        exit?;
        Ok(())
    }

    pub(crate) fn spawn_accepted(&self, response: StartResponse) -> Result<StartResponse> {
        if self.launch(&response).is_err() {
            // A disconnect can cancel this run before we look up its receipt.
            self.manager
                .check_open()
                .map_err(|_| RunError::start_incomplete(&response.run_id))?;
            // Another submission may already have launched the same durable run.
            if let Ok(current) = self.manager.result_run(ResultRequest {
                run_id: response.run_id.clone(),
            }) {
                if current.run.status != RunStatus::Accepted {
                    return Ok(StartResponse {
                        run_id: response.run_id,
                        status: current.run.status,
                    });
                }
            }
            return Err(RunError::start_incomplete(&response.run_id).into());
        }
        Ok(response)
    }

    fn launch(&self, response: &StartResponse) -> Result<()> {
        if response.status == RunStatus::Accepted {
            // Multiple identical entry requests may spawn workers; the durable
            // claim admits exactly one. Children have no entry-owned stdio.
            let mut command = Command::new(&self.executable);
            crate::config::Configuration::load_for_existing_run(&self.configuration)?
                .limits
                .configure_worker(&mut command);
            command
                .arg("--config")
                .arg(&self.configuration)
                .arg("worker")
                .arg("--supervise")
                .arg(&response.run_id)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            // Start a new session as well as disconnecting stdio: terminal
            // hangup and entry-process group signals must not stop this run.
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() == -1 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            self.manager.check_open()?;
            let child = command.spawn()?;
            std::thread::spawn(move || {
                let mut child = child;
                let _ = child.wait();
            });
        }
        Ok(())
    }
}
