use super::*;
use orchestration_contract::execution::*;

const DEPS: &str = "backend/node_modules";

#[test]
fn environment_selection_is_host_only_and_validated_before_capture() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (service, mut config, request) = worktree_fixture(root.path())?;
    for paths in [
        json!(["/tmp/deps"]),
        json!(["../deps"]),
        json!(["*/deps"]),
        json!(["backend", DEPS]),
        json!([DEPS, DEPS]),
    ] {
        config.backends = vec![serde_json::from_value(json!({
            "kind":"worktree", "driver":"own",
            "worktree":{"isolation":"none", "environment_paths":paths}
        }))?];
        fs::write(&service.configuration, serde_json::to_vec(&config)?)?;
        assert!(Configuration::load(&service.configuration).is_err());
        assert!(config.backends[0].with_resolved_worktree_paths().is_err());
        Configuration::load_for_existing_run(&service.configuration)?;
        Configuration::load_for_recovery(&service.configuration)?;
    }
    let mut input = json!(request);
    input["config"]["backend"]["environment_paths"] = json!([DEPS]);
    let error = orchestration_query::validate_start_fields(&input).unwrap_err();
    assert!(error.message.contains("environment_paths"));
    Ok(())
}

struct Run {
    backend: Arc<dyn ExecutionBackend>,
    call: CallContext,
    directory: PathBuf,
    root: String,
}

impl Run {
    async fn start(path: &Path, settings: Value, changed: Option<Value>) -> Result<Self> {
        Self::start_with(path, settings, changed, |_| Ok(())).await
    }

    async fn start_with(
        path: &Path,
        settings: Value,
        changed: Option<Value>,
        configure: impl FnOnce(&mut Configuration) -> Result<()>,
    ) -> Result<Self> {
        let (mut service, mut config, request) = worktree_fixture(path)?;
        configure(&mut config)?;
        config.backends = vec![serde_json::from_value(json!({
            "kind":"worktree", "driver":"own", "worktree":settings
        }))?];
        fs::write(&service.configuration, serde_json::to_vec(&config)?)?;
        let config = Configuration::load(&service.configuration)?;
        service.manager = service.manager.with_configuration(&config);
        let admitted =
            admitted_service_on_path(&service, &config, &request, Some(path.as_os_str())).await?;
        let id = admitted
            .manager
            .start_repository(request, &[], false)?
            .run_id;
        let directory = admitted.manager.run_directory(&id)?;
        let state: Value = serde_json::from_slice(&fs::read(directory.join("state.json"))?)?;
        assert_eq!(
            state["worktree_environment_paths"],
            json!(config.backends[0].environment_paths())
        );
        assert!(!directory.join("worktree/environment").exists());
        if let Some(paths) = changed {
            let mut disk = json!(config);
            disk["backends"][0]["worktree"]["environment_paths"] = paths;
            fs::write(&service.configuration, serde_json::to_vec(&disk)?)?;
        }

        let worker = Configuration::load_for_existing_run(&service.configuration)?;
        let manager = RunManager::open(&worker.runs_dir, vec![])?;
        let request = crate::worker::claim(&manager, &id).await?.unwrap();
        let backend = open_run_backend(
            &manager,
            &worker,
            &id,
            Some(BackendKind::Worktree),
            &request,
            true,
            None,
        )
        .await?;
        let call = CallContext {
            plugin_id: request.config.algorithm.namespace.clone(),
            run_id: id,
            timeout_ms: None,
        };
        let context = |key: &str| MutationContext {
            call: call.clone(),
            idempotency_key: key.into(),
        };
        backend
            .renew_run_lease(RenewRunLeaseRequest {
                context: context("lease"),
                ttl_ms: 60000,
            })
            .await?;
        let root = backend
            .prepare_root(PrepareRootRequest {
                context: context("prepare"),
                root: worktree_root(worktree_path(&request).unwrap(), &request)?,
            })
            .await?
            .state_id;
        Ok(Self {
            backend,
            call,
            directory,
            root,
        })
    }

    fn mutation(&self, key: &str) -> MutationContext {
        MutationContext {
            call: self.call.clone(),
            idempotency_key: key.into(),
        }
    }

    async fn fork(&self, key: &str, state: &str, mode: EnvironmentRestore) -> Result<String> {
        let branch = self
            .backend
            .fork(ForkRequest {
                context: self.mutation(key),
                parent_state_id: state.into(),
                network_policy: NetworkPolicy::AllowInternet,
                inherit_history: false,
                environment_restore: mode,
            })
            .await?;
        Ok(branch.branch_id)
    }

    async fn exec(&self, branch: &str, command: &str) -> Result<()> {
        let job = self
            .backend
            .exec(ExecRequest {
                context: self.mutation(&format!("exec-{branch}")),
                branch_id: branch.into(),
                argv: vec!["sh".into(), "-ec".into(), command.into()],
                cwd: ".".into(),
            })
            .await?;
        let state = self
            .backend
            .wait_job(self.call.clone(), &job.job_id)
            .await?;
        assert!(
            matches!(&state, JobState::Completed(done) if done.exit_code == Some(0)),
            "{state:?}"
        );
        Ok(())
    }

    async fn archive(&self, source: WorkspaceRef) -> Result<PathBuf> {
        self.backend
            .export_workspace(ExportWorkspaceRequest {
                context: self.mutation("export"),
                source,
                run_directory: self.directory.to_str().unwrap().into(),
                path: "workspace.tar".into(),
                max_bytes: None,
            })
            .await?;
        Ok(self.directory.join("workspace.tar"))
    }

    async fn cleanup(&self) -> Result<()> {
        let receipt = self
            .backend
            .reclaim_run(ReclaimRunRequest {
                context: self.mutation("reclaim"),
            })
            .await?;
        assert_eq!(receipt.status, ReclaimStatus::Complete);
        assert!(!self.directory.join("worktree/environment").exists());
        Ok(())
    }
}

#[tokio::test]
async fn approval_key_in_ignored_dependencies_prevents_publication() -> Result<()> {
    reject_protected_asset(WorktreeIsolation::None).await
}

#[tokio::test]
#[ignore = "requires bubblewrap and Linux namespaces"]
async fn bwrap_rejects_approval_key_in_ignored_dependencies() -> Result<()> {
    reject_protected_asset(WorktreeIsolation::Bwrap).await
}

async fn reject_protected_asset(isolation: WorktreeIsolation) -> Result<()> {
    if !in_private_deployment()? {
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let key = path.join("repo/other/data");
    let result = Run::start_with(
        path,
        json!({"isolation":isolation,"environment_paths":["other"]}),
        None,
        |config| {
            fs::write(&key, [0xff; 32])?;
            fs::set_permissions(&key, fs::Permissions::from_mode(0o600))?;
            config.workspace_approval_key_ref = Some(format!("file:{}", key.display()));
            Ok(())
        },
    )
    .await;
    let error = result.err().expect("protected file was admitted");
    assert!(error.to_string().contains("protected host path"), "{error}");
    let worktree = fs::read_dir(path.join("runs"))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path().join("worktree"))
        .find(|path| path.is_dir())
        .unwrap();
    assert!(!worktree.join("environment").exists());
    assert_eq!(fs::read(&key)?, [0xff; 32]);
    Ok(())
}

#[tokio::test]
async fn solver_resumes_private_changes_and_scoring_uses_clean_dependencies() -> Result<()> {
    if !in_private_deployment()? {
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    let run = Run::start(
        temp.path(),
        json!({"isolation":"none","environment_paths":[DEPS]}),
        None,
    )
    .await?;
    let solver = run.fork("solver", &run.root, Default::default()).await?;
    run.exec(
        &solver,
        r#"
        test "$(backend/node_modules/.bin/tool)" = clean
        echo fixed > backend/source
        echo tampered > backend/node_modules/value
    "#,
    )
    .await?;
    let state = run
        .backend
        .snapshot(SnapshotRequest {
            context: run.mutation("snapshot"),
            branch_id: solver,
        })
        .await?
        .state_id;
    assert_eq!(
        fs::read_to_string(temp.path().join("repo/backend/node_modules/value"))?,
        "clean\n"
    );
    let resumed = run.fork("resume", &state, EnvironmentRestore::Full).await?;
    run.exec(
        &resumed,
        r#"
        test "$(cat backend/source)" = fixed
        test "$(backend/node_modules/.bin/tool)" = tampered
    "#,
    )
    .await?;
    let score = run
        .fork("score", &state, EnvironmentRestore::Baseline)
        .await?;
    run.exec(
        &score,
        r#"
        test "$(cat backend/source)" = fixed
        test "$(backend/node_modules/.bin/tool)" = clean
    "#,
    )
    .await?;

    let patch = run
        .backend
        .diff(DiffRequest {
            context: run.call.clone(),
            branch_id: resumed,
            base_state_id: run.root.clone(),
        })
        .await?
        .content;
    assert!(patch.contains("backend/source") && patch.contains("+fixed"));
    assert!(!patch.contains("node_modules") && !patch.contains("tampered"));
    let archive = run.archive(WorkspaceRef::Snapshot(state)).await?;
    let source = std::process::Command::new("tar")
        .arg("-xOf")
        .arg(&archive)
        .arg("backend/source")
        .output()?;
    assert!(source.status.success());
    assert_eq!(source.stdout, b"fixed\n");
    let bytes = fs::read(archive)?;
    for excluded in ["node_modules", "tampered"] {
        assert!(!bytes
            .windows(excluded.len())
            .any(|s| s == excluded.as_bytes()));
    }
    run.cleanup().await
}

#[tokio::test]
async fn worker_uses_only_the_paths_accepted_before_config_change() -> Result<()> {
    if !in_private_deployment()? {
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    let run = Run::start(
        temp.path(),
        json!({"isolation":"none","environment_paths":["other"]}),
        Some(json!([DEPS])),
    )
    .await?;
    let branch = run.fork("solver", &run.root, Default::default()).await?;
    run.exec(
        &branch,
        r#"
        test "$(cat other/marker)" = installed
        test ! -e backend/node_modules
        echo private > other/new
        echo public > backend/new
    "#,
    )
    .await?;
    let patch = run
        .backend
        .diff(DiffRequest {
            context: run.call.clone(),
            branch_id: branch.clone(),
            base_state_id: run.root.clone(),
        })
        .await?
        .content;
    assert!(patch.contains("backend/new") && !patch.contains("other/"));
    let archive = run.archive(WorkspaceRef::Branch(branch)).await?;
    let listing = std::process::Command::new("tar")
        .arg("-tf")
        .arg(archive)
        .output()?;
    assert!(listing.status.success());
    let names = String::from_utf8(listing.stdout)?;
    assert!(names.lines().any(|p| p == "backend/new"));
    assert!(names.lines().any(|p| p == "backend/source"));
    assert!(!names.contains("other/"), "{names}");
    run.cleanup().await
}

#[tokio::test]
async fn omitted_environment_paths_leave_ignored_dependencies_behind() -> Result<()> {
    if !in_private_deployment()? {
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    let run = Run::start(
        temp.path(),
        json!({"isolation":"none"}),
        Some(json!([DEPS])),
    )
    .await?;
    let branch = run.fork("solver", &run.root, Default::default()).await?;
    run.exec(
        &branch,
        "test -f backend/source && test ! -e backend/node_modules",
    )
    .await?;
    assert!(!run.directory.join("worktree/environment").exists());
    run.cleanup().await
}
