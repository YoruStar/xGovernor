use clap::{Parser, Subcommand};
use orchestration_contract::{execution::ExecutionBackend, run::*};
use orchestration_run_manager::{
    config::{BackendRegistration, Configuration},
    service::Service,
    Result, RunManager,
};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "mcts", about = "Run algorithms in durable background workers")]
struct Arguments {
    /// Explicit unified configuration; no legacy environment fallback.
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Accept a typed StartRequest JSON file and return immediately.
    Run {
        #[arg(long)]
        request: PathBuf,
    },
    Status {
        run_id: String,
        #[arg(long, default_value_t = 0)]
        after_sequence: u64,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    Cancel {
        run_id: String,
        #[arg(long, default_value = "user requested cancellation")]
        reason: String,
    },
    Result {
        run_id: String,
    },
    List {
        #[arg(long)]
        source_session_id: Option<String>,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    Mcp,
    Install {
        #[arg(long)]
        target: String,
        #[arg(long)]
        config_dir: Option<PathBuf>,
        #[arg(long)]
        uninstall: bool,
    },
    #[command(hide = true)]
    Worker {
        run_id: String,
    },
}

fn backend(driver: &str) -> Result<Arc<dyn ExecutionBackend>> {
    #[cfg(feature = "test-support")]
    if driver == "memory-test" {
        return Ok(Arc::new(orchestration_compat::memory::MemoryBackend::new(
            false,
        )));
    }
    Err(format!("backend driver {driver:?} is not linked in this distribution").into())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(error) = run().await {
        eprintln!(
            "{}",
            error
                .downcast_ref::<RunError>()
                .map_or_else(|| error.to_string(), RunError::json)
        );
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let args = Arguments::parse();
    let path = match args.config {
        Some(path) => path,
        None => {
            let home = std::env::var_os("HOME")
                .ok_or("HOME is required to find ~/.config/mcts/config.json; or pass --config")?;
            PathBuf::from(home).join(".config/mcts/config.json")
        }
    };
    let config_path = std::fs::canonicalize(path)?;
    let config = Configuration::load(&config_path)?;
    if let Action::Install {
        target,
        config_dir,
        uninstall,
    } = args.action
    {
        if target != "opencode" {
            return Err("unsupported install target".into());
        }
        let root = config
            .package_directory
            .as_ref()
            .ok_or("package_directory is required for install")?;
        let mut command = std::process::Command::new(&config.python_executable);
        command.arg(root.join("plugins/opencode/install.py"));
        if let Some(directory) = config_dir {
            command.arg("--config-dir").arg(directory);
        }
        if uninstall {
            command.arg("--uninstall");
        }
        if !command.status()?.success() {
            return Err("OpenCode installation failed".into());
        }
        return Ok(());
    }
    let mut registrations = Vec::new();
    let mut providers = Vec::new();
    for descriptor in &config.backends {
        if providers.iter().any(|(kind, _)| kind == &descriptor.kind) {
            return Err("duplicate backend registration".into());
        }
        let provider = backend(&descriptor.driver)?;
        registrations.push(BackendRegistration {
            kind: descriptor.kind,
            capabilities: provider.capabilities(),
        });
        providers.push((descriptor.kind, provider));
    }
    let manager = RunManager::open(&config.runs_dir, registrations)?;
    let service = Service {
        manager,
        configuration: config_path,
        executable: std::env::current_exe()?,
    };
    let value = match args.action {
        Action::Run { request } => {
            let request: StartRequest = serde_json::from_slice(&std::fs::read(request)?)?;
            serde_json::to_value(service.start_run(request)?)?
        }
        Action::Status {
            run_id,
            after_sequence,
            limit,
        } => serde_json::to_value(service.manager.status_run(StatusRequest {
            run_id,
            after_sequence,
            limit,
        })?)?,
        Action::Cancel { run_id, reason } => serde_json::to_value(
            service
                .manager
                .cancel_run(CancelRequest { run_id, reason })?,
        )?,
        Action::Result { run_id } => {
            serde_json::to_value(service.manager.result_run(ResultRequest { run_id })?)?
        }
        Action::List {
            source_session_id,
            cursor,
            limit,
        } => serde_json::to_value(service.manager.list_runs(ListRequest {
            source_session_id,
            cursor,
            limit,
        })?)?,
        Action::Mcp => {
            xgovernor_mcp::McpServer::new(service)
                .serve(
                    tokio::io::BufReader::new(tokio::io::stdin()),
                    tokio::io::stdout(),
                )
                .await?;
            return Ok(());
        }
        Action::Worker { run_id } => {
            let selected = service
                .manager
                .result_run(ResultRequest {
                    run_id: run_id.clone(),
                })?
                .run
                .backend
                .ok_or("run has no selected backend")?;
            let provider = providers
                .into_iter()
                .find(|(kind, _)| *kind == selected)
                .ok_or("recorded backend is no longer configured")?
                .1;
            orchestration_run_manager::worker::execute(
                &service.manager,
                &config,
                provider,
                &run_id,
            )
            .await?;
            return Ok(());
        }
        Action::Install { .. } => unreachable!(),
    };
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}
