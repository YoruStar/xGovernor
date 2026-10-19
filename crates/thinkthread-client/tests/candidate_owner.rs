#![cfg(unix)]
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use xgovernor_core::{
    candidate_capacity::CandidateCapacityBounds, candidate_manifest::CollectorLimits, *,
};
use xgovernor_thinkthread_client::{
    candidate_owner::*, sdk, ManagementConfig, EXPECTED_CONTRACT_FINGERPRINT,
};

struct Fixture {
    dir: TempDir,
    config: ManagementConfig,
}
impl Fixture {
    fn new(scenario: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let host = dir.path().join("host");
        std::fs::write(&host, include_bytes!("support/lifecycle_host.py")).unwrap();
        std::fs::set_permissions(&host, std::fs::Permissions::from_mode(0o700)).unwrap();
        let fs = dir.path().join("fs");
        std::fs::create_dir(&fs).unwrap();
        std::fs::write(fs.join("source"), b"original").unwrap();
        let config = ManagementConfig {
            host_executable: host,
            state_root: dir.path().join("s"),
            runtime_root: dir.path().join("r"),
            config_root: dir.path().join("c"),
            cache_root: dir.path().join("k"),
            working_directory: fs.clone(),
            fs_root: fs.clone(),
            home_directory: dir.path().join("home"),
            executable_search_path: vec![PathBuf::from("/usr/bin")],
            base_environment: BTreeMap::from([
                ("XG_TEST_SCENARIO".into(), scenario.into()),
                ("XG_TEST_FS".into(), fs.to_string_lossy().into_owned()),
                (
                    "XG_TEST_TRACE".into(),
                    dir.path().join("trace").to_string_lossy().into_owned(),
                ),
                (
                    "XG_TEST_CANDIDATE_STATE".into(),
                    dir.path()
                        .join("native.json")
                        .to_string_lossy()
                        .into_owned(),
                ),
            ]),
            connect_timeout: Duration::from_secs(2),
        };
        Self { dir, config }
    }
    fn owner(&self) -> Result<CandidateSessionOwner, SessionDomainError> {
        let create: sdk::ThinkThreadCreateRequest = serde_json::from_value(
            json!({"agent":{"kind":"profile","name":"fixture"},"fs":self.config.fs_root}),
        )
        .unwrap();
        let bounds = CandidateCapacityBounds {
            trusted: true,
            calibration_digest: format!("sha256:{}", "0".repeat(64)),
            deployment_fingerprint: "fixture".into(),
            volume_bytes: 64 * 1024 * 1024,
            volume_inodes: 1000,
            root_bytes: 1,
            child_bytes: 1,
            cow_peak_bytes: 1,
            capture_peak_bytes: 1,
            reports_peak_bytes: 1,
            margin_bytes: 1024 * 1024,
            peak_inodes: 10,
            margin_inodes: 10,
            max_entries: 100,
            max_file_bytes: 65536,
            max_total_content_bytes: 65536,
        };
        let policy = CandidatePolicy {
            configuration_revision: "fixed".into(),
            deployment_fingerprint: "fixture".into(),
            sdk_fingerprint: EXPECTED_CONTRACT_FINGERPRINT.into(),
            session_format: r#"{"id":"fixture","version":1}"#.into(),
            asset_scope_digest: "b".repeat(64),
            target_replicas: 2,
            fault_limit: 3,
            max_primary_attempts: 3,
            max_prerequisite_repair_attempts: 3,
            resource_size_bounds: Some(bounds),
        };
        let limits = CollectorLimits {
            max_entries: 100,
            max_manifest_bytes: 65536,
            max_file_bytes: 65536,
            max_total_content_bytes: 65536,
            timeout_ms: 10000,
            max_page_bytes: 65536,
            max_pages: 1,
        };
        CandidateSessionOwner::new(
            self.config.clone(),
            create,
            policy,
            limits,
            "family".into(),
            3000,
        )
    }
    fn context(&self) -> JointOperationContext {
        JointOperationContext {
            intent_id: "opening".into(),
            operation: "open".into(),
            tenant_id: None,
            owner_ref: ADMIN_OWNER_REF.into(),
            principal: "admin".into(),
            actor_role: Role::Admin,
            quota: TenantQuota::default(),
            runtime_kind: CANDIDATE_RUNTIME_KIND.into(),
            configuration_revision: "fixed".into(),
            source_runtime_id: None,
            target_runtime_id: Some("public".into()),
            checkpoint_id: None,
        }
    }
    fn input(&self) -> JointOpenInput {
        JointOpenInput {
            request: serde_json::from_value(
                json!({"conversation_id":"conversation","sender_id":"sender"}),
            )
            .unwrap(),
            normalized: NormalizedSessionEnvironment {
                workspace: WorkspaceFacts {
                    workspace_id: "workspace".into(),
                    root: self.config.fs_root.to_string_lossy().into_owned(),
                    access: WorkspaceAccess::ReadWrite,
                    revision: None,
                    metadata: json!({}),
                },
                isolation: IsolationFacts {
                    boundary: IsolationBoundary::Host,
                    workspace_access: WorkspaceAccess::ReadWrite,
                    network: NetworkIsolation::None,
                    metadata: json!({}),
                },
                sandbox_capabilities: BTreeSet::new(),
                llm: None,
                lease: None,
            },
            capabilities: EffectiveCapabilities {
                runtime: BTreeSet::new(),
                sandbox: BTreeSet::new(),
            },
        }
    }
    fn path(&self) -> PathBuf {
        self.dir.path().join("db")
    }
    fn repository(&self) -> Arc<SqliteSessionRepository> {
        Arc::new(
            SqliteSessionRepository::open(&self.path())
                .unwrap()
                .with_joint_budget_policy(
                    ["session", "root", "replica", "checkpoint", "disk"]
                        .into_iter()
                        .map(|kind| {
                            (
                                kind.into(),
                                JointResourceBudget {
                                    total: 100,
                                    recovery_reserve: 2,
                                },
                            )
                        })
                        .collect(),
                )
                .unwrap(),
        )
    }
    fn trace(&self) -> Vec<Value> {
        std::fs::read_to_string(self.dir.path().join("trace"))
            .unwrap_or_default()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }
    fn scalar(&self, sql: &str) -> i64 {
        rusqlite::Connection::open(self.path())
            .unwrap()
            .query_row(sql, [], |r| r.get(0))
            .unwrap()
    }
}

#[tokio::test]
async fn candidate_owner_bootstrap_publishes_only_the_live_binding_and_replays_after_reopen() {
    let f = Fixture::new("candidate-ok");
    let owner = f.owner().unwrap();
    let repo = f.repository();
    assert!(!repo.supports_joint_transactions());
    let record = owner
        .open(f.context(), f.input(), repo.clone())
        .await
        .unwrap();
    assert_eq!(
        record.execution_backing.joint().unwrap().owner_kind,
        CANDIDATE_OWNER_KIND
    );
    assert_eq!(f.scalar("SELECT count(*) FROM joint_sessions"), 1);
    assert_eq!(f.scalar("SELECT count(*) FROM joint_binding_roles WHERE role='root' AND binding_id=root_binding_id"),1);
    assert_eq!(f.scalar("SELECT count(*) FROM joint_objects o JOIN joint_binding_roles r ON r.binding_id=o.binding_id WHERE o.kind='root' AND r.role='root'"),1);
    assert_eq!(f.scalar("SELECT count(*) FROM joint_native_lineage WHERE kind IN ('child','branch') AND owner_binding_id='candidate-live:public'"),2);
    assert_eq!(f.scalar("SELECT count(*) FROM joint_refs WHERE kind='session' AND binding_id='candidate-root:family'"),0);
    assert_eq!(
        f.scalar("SELECT count(*) FROM joint_resource_allocations WHERE state='committed'"),
        4
    );
    let before = f.trace();
    drop(repo);
    let next = f.repository();
    let replay = f
        .owner()
        .unwrap()
        .open(f.context(), f.input(), next.clone())
        .await
        .unwrap();
    assert_eq!(record, replay);
    let mut wrong = f.input();
    wrong.request.sender_id = "other".into();
    assert!(owner.open(f.context(), wrong, next).await.is_err());
    for (method, count) in [
        ("thinkthread.create", 1),
        ("thinkthread.fork", 1),
        ("thinkthread.start", 2),
    ] {
        assert_eq!(
            before.iter().filter(|r| r["method"] == method).count(),
            count
        );
        assert_eq!(
            f.trace().iter().filter(|r| r["method"] == method).count(),
            count
        );
    }
    assert_eq!(f.scalar("SELECT count(*) FROM joint_sessions"), 1);
    assert_eq!(f.scalar("SELECT count(*) FROM joint_bindings"), 2);
}

#[tokio::test]
async fn candidate_owner_accepts_native_lowercase_ready_and_replays_after_reopen() {
    let mut f = Fixture::new("candidate-ok");
    let overrides = f.dir.path().join("overrides.json");
    std::fs::write(
        &overrides,
        serde_json::to_vec(&json!({"thinkthread.get":{"patch":[
            {"path":["state"],"value":"running"},
            {"path":["sessionState"],"value":"ready"}
        ]}}))
        .unwrap(),
    )
    .unwrap();
    f.config.base_environment.insert(
        "XG_TEST_REPLY_OVERRIDES".into(),
        overrides.to_string_lossy().into_owned(),
    );
    let repo = f.repository();
    let record = f
        .owner()
        .unwrap()
        .open(f.context(), f.input(), repo.clone())
        .await
        .unwrap();
    assert_eq!(f.scalar("SELECT count(*) FROM joint_sessions"), 1);
    assert_eq!(f.scalar("SELECT count(*) FROM joint_native_observations WHERE observed_state='running' AND session_ready=1 AND valid=1"), 2);
    let before = f.trace();
    drop(repo);
    let replay = f
        .owner()
        .unwrap()
        .open(f.context(), f.input(), f.repository())
        .await
        .unwrap();
    assert_eq!(record, replay);
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "thinkthread.create"
                || r["method"] == "thinkthread.fork"
                || r["method"] == "thinkthread.start")
            .count(),
        before
            .iter()
            .filter(|r| r["method"] == "thinkthread.create"
                || r["method"] == "thinkthread.fork"
                || r["method"] == "thinkthread.start")
            .count()
    );
}

#[tokio::test]
async fn candidate_owner_publication_failure_resumes_original_steps_without_new_mutations() {
    let f = Fixture::new("candidate-ok");
    let repo = f.repository();
    let db = rusqlite::Connection::open(f.path()).unwrap();
    db.execute_batch("CREATE TRIGGER fail_publication BEFORE INSERT ON joint_sessions BEGIN SELECT RAISE(ABORT,'publication unavailable'); END;").unwrap();
    assert!(f
        .owner()
        .unwrap()
        .open(f.context(), f.input(), repo.clone())
        .await
        .is_err());
    assert_eq!(f.scalar("SELECT count(*) FROM joint_sessions"), 0);
    assert_eq!(
        f.scalar("SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL"),
        3
    );
    drop(repo);
    db.execute_batch("DROP TRIGGER fail_publication").unwrap();
    f.owner()
        .unwrap()
        .open(f.context(), f.input(), f.repository())
        .await
        .unwrap();
    for (method, count) in [
        ("thinkthread.create", 1),
        ("thinkthread.fork", 1),
        ("thinkthread.start", 2),
    ] {
        assert_eq!(
            f.trace().iter().filter(|r| r["method"] == method).count(),
            count
        );
    }
    assert_eq!(f.scalar("SELECT count(*) FROM joint_sessions"), 1);
}

#[tokio::test]
async fn candidate_owner_seed_attributes_refuse_before_any_native_create_or_fork() {
    let f = Fixture::new("candidate-ok");
    let owner = f.owner().unwrap();
    let repo = f.repository();
    let status = std::process::Command::new("python3")
        .args([
            "-c",
            "import os,sys;os.setxattr(sys.argv[1],'user.fixture',b'present')",
            f.config.fs_root.join("source").to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status.success());
    assert!(owner.open(f.context(), f.input(), repo).await.is_err());
    assert!(f.owner().is_err());
    assert!(f.trace().is_empty());
    assert_eq!(f.scalar("SELECT count(*) FROM joint_bindings"), 0);
    assert_eq!(
        f.scalar("SELECT count(*) FROM joint_resource_allocations"),
        0
    );
}

#[tokio::test]
async fn candidate_owner_failed_unlocated_fork_keeps_original_root_fence_and_charges_after_reopen()
{
    let f = Fixture::new("candidate-empty-fork");
    let repo = f.repository();
    assert!(f
        .owner()
        .unwrap()
        .open(f.context(), f.input(), repo.clone())
        .await
        .is_err());
    let pending = repo
        .pending_joint_operations()
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        f.scalar("SELECT count(*) FROM joint_recovery_blockers WHERE status='open'"),
        1
    );
    let charged =
        f.scalar("SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'");
    let fences = f.scalar("SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL");
    assert!(charged > 0 && fences > 0);
    drop(repo);
    let next = f.repository();
    assert!(f
        .owner()
        .unwrap()
        .reconcile(pending, next.clone())
        .await
        .is_err());
    assert_eq!(
        f.scalar("SELECT sum(units) FROM joint_resource_allocations WHERE state!='released'"),
        charged
    );
    assert_eq!(
        f.scalar("SELECT count(*) FROM joint_fences WHERE holder IS NOT NULL"),
        fences
    );
    assert_eq!(
        f.scalar("SELECT count(*) FROM joint_recovery_blockers WHERE status='open'"),
        1
    );
    assert_eq!(
        f.trace()
            .iter()
            .filter(|r| r["method"] == "thinkthread.fork")
            .count(),
        1
    );
    assert!(f
        .trace()
        .iter()
        .all(|r| !["thinkthread.stop", "thinkthread.remove"]
            .contains(&r["method"].as_str().unwrap())));
    assert_eq!(f.scalar("SELECT count(*) FROM joint_sessions"), 0);
}
