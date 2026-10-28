//! Explicit research deployment assembly. Session requests never supply this configuration.
use agent_runtime_protocol as rt;
use async_trait::async_trait;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use xgovernor_core::*;
use xgovernor_thinkthread_client::{
    profile::*, root_owner::ROOT_RUNTIME_KIND, sdk, ManagementConfig,
};

pub const CONFIG_ENV: &str = "XGOVERNOR_TT_DEPLOYMENT_CONFIG";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Context {
    host_executable: PathBuf,
    state_root: PathBuf,
    runtime_root: PathBuf,
    config_root: PathBuf,
    cache_root: PathBuf,
    working_directory: PathBuf,
    fs_root: PathBuf,
    home_directory: PathBuf,
    executable_search_path: Vec<PathBuf>,
    environment_keys: BTreeSet<String>,
    connect_timeout_ms: u64,
}
impl Context {
    fn management(self) -> Result<ManagementConfig, String> {
        if !self.environment_keys.contains("HOME") {
            return Err("environment_keys.HOME".into());
        }
        let mut environment = BTreeMap::new();
        for key in self.environment_keys {
            if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err("environment_keys".into());
            }
            let value = std::env::var(&key).map_err(|_| format!("environment_keys.{key}"))?;
            environment.insert(key, value);
        }
        if environment.get("HOME").map(Path::new) != Some(self.home_directory.as_path()) {
            return Err("home_directory/HOME".into());
        }
        let config = ManagementConfig {
            host_executable: self.host_executable,
            state_root: self.state_root,
            runtime_root: self.runtime_root,
            config_root: self.config_root,
            cache_root: self.cache_root,
            working_directory: self.working_directory,
            fs_root: self.fs_root,
            home_directory: self.home_directory,
            executable_search_path: self.executable_search_path,
            base_environment: environment,
            connect_timeout: Duration::from_millis(self.connect_timeout_ms),
        };
        config
            .validate()
            .map_err(|_| "management_context".to_string())?;
        Ok(config)
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revision {
    profile: ExecutionProfile,
    manifest: DeploymentManifest,
    management: Context,
    create: sdk::ThinkThreadCreateRequest,
    root_timeout_ms: u64,
    #[serde(default)]
    host_observation_timeout_ms: Option<u64>,
    endside_executable: PathBuf,
    endside_sha256: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Deployment {
    deployment_id: String,
    lock_namespace: PathBuf,
    provider_ledger_path: PathBuf,
    budget: DeploymentBudgetConfiguration,
    default_revision: String,
    revisions: Vec<Revision>,
}
impl Deployment {
    fn parse(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes).map_err(|error| {
            let message = error.to_string();
            message
                .strip_prefix("missing field `")
                .and_then(|s| s.split('`').next())
                .filter(|field| {
                    field
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                })
                .unwrap_or("deployment_config")
                .to_string()
        })
    }
}

pub struct Assembly {
    pub router: Arc<ProfileRouter>,
    pub provider_ledger_path: PathBuf,
    pub candidate_checkpoints: bool,
    provider_owner: Arc<ProviderOwner>,
}

pub fn from_env(
    database: &Path,
    clock: Arc<dyn Clock>,
    tokens: Option<&xgovernor_server::TokenTable>,
) -> Result<Option<Assembly>, String> {
    let Some(path) = std::env::var_os(CONFIG_ENV) else {
        return Ok(None);
    };
    let bytes = std::fs::read(path).map_err(|_| "deployment_config".to_string())?;
    assemble(Deployment::parse(&bytes)?, database, clock, tokens).map(Some)
}

fn assemble(
    deployment: Deployment,
    database: &Path,
    clock: Arc<dyn Clock>,
    tokens: Option<&xgovernor_server::TokenTable>,
) -> Result<Assembly, String> {
    if deployment.revisions.is_empty() {
        return Err("revisions".into());
    }
    let candidate_checkpoints = deployment
        .revisions
        .iter()
        .any(|r| r.profile.experimental_candidate_save.is_some());
    let mut revisions = Vec::new();
    let mut endsides = Vec::new();
    let mut resources = BTreeSet::new();
    let mut environments = Vec::new();
    for revision in deployment.revisions {
        if revision.profile.tt_profile_ref != "xiaoo" {
            return Err("tt_profile_ref".into());
        }
        if !revision.create.agent_args.is_empty() {
            return Err("create.agentArgs".into());
        }
        let management = revision.management.management()?;
        environments.push(management.base_environment.clone());
        let endside = std::fs::read(&revision.endside_executable)
            .map_err(|_| "endside_executable".to_string())?;
        let template = serde_json::to_value(&revision.create).map_err(|_| "create".to_string())?;
        let endside_matches = match &revision.profile.candidate_startup {
            Some(startup) => {
                startup.agent_executable == revision.endside_executable
                    && startup.agent_sha256 == revision.endside_sha256
                    && template["agent"].get("executableOverride").is_none()
            }
            None => {
                template["agent"]["executableOverride"].as_str()
                    == revision.endside_executable.to_str()
            }
        };
        if host_bytes_digest(&endside) != revision.endside_sha256 || !endside_matches {
            return Err("endside_sha256/executableOverride".into());
        }
        endsides.push((revision.profile.revision.clone(),serde_json::json!({"executable":revision.endside_executable,"sha256":revision.endside_sha256})));
        let config_dir = revision
            .create
            .config_dir_override
            .as_ref()
            .unwrap_or(&management.config_root);
        if !config_dir.join("config.toml").is_file() {
            return Err("configDirOverride.config.toml".into());
        }
        for path in [
            &management.state_root,
            &management.runtime_root,
            &management.config_root,
            &management.cache_root,
            &management.working_directory,
            &management.fs_root,
            &management.home_directory,
        ] {
            resources.insert(path.clone());
        }
        let profile = match revision.host_observation_timeout_ms {
            Some(observation) => ProfileRevision::root_with_host(
                revision.profile,
                &revision.manifest,
                management,
                revision.create,
                revision.root_timeout_ms,
                observation,
            ),
            None => ProfileRevision::root(
                revision.profile,
                &revision.manifest,
                management,
                revision.create,
                revision.root_timeout_ms,
            ),
        }
        .map_err(|_| "profile/manifest/revision".to_string())?;
        revisions.push(profile);
    }
    let ledger = provider_ledger(database, &deployment.provider_ledger_path)?;
    let db = database
        .canonicalize()
        .map_err(|_| "database".to_string())?;
    let guard = DeploymentGuard::acquire_with_configuration(
        &db,
        &deployment.deployment_id,
        &deployment.lock_namespace,
        &resources.into_iter().collect::<Vec<_>>(),
        &deployment.budget,
    )
    .map_err(|_| "deployment_ownership/budget".to_string())?;
    guard
        .protect_server_values(std::env::var("E2B_API_KEY").ok())
        .map_err(|_| "server_credentials")?;
    for environment in &environments {
        guard
            .validate_host_environment(environment)
            .map_err(|_| "server_credentials")?;
    }
    if let Some(tokens) = tokens {
        tokens
            .protect_deployment(guard.clone(), environments)
            .map_err(|_| "server_credentials")?;
    }
    let provider_owner = ProviderOwner::acquire(&ledger, &db, &guard)?;
    for (revision, references) in endsides {
        guard
            .register_configuration(
                &format!("server/endside/{}", host_bytes_digest(revision.as_bytes())),
                &host_digest(&references),
                &references,
            )
            .map_err(|_| "endside_sha256.original".to_string())?;
    }
    let references = serde_json::json!({"provider_ledger_path":ledger});
    guard
        .register_configuration(
            "server/provider-ledger-v1",
            &host_digest(&references),
            &references,
        )
        .map_err(|_| "provider_ledger_path.original".to_string())?;
    let router = ProfileRouter::assemble(
        guard,
        deployment.budget.resources,
        revisions,
        deployment.default_revision,
        true,
        clock,
    )
    .map_err(|_| "deployment_profiles".to_string())?;
    Ok(Assembly {
        router,
        candidate_checkpoints,
        provider_ledger_path: ledger,
        provider_owner: Arc::new(provider_owner),
    })
}

fn provider_ledger(database: &Path, configured: &Path) -> Result<PathBuf, String> {
    // An enrolled Session database and an unbound provider ledger cannot share a file.
    if !configured.is_absolute() {
        return Err("provider_ledger_path".into());
    }
    let parent = configured
        .parent()
        .and_then(|p| p.canonicalize().ok())
        .ok_or("provider_ledger_path")?;
    let name = configured.file_name().ok_or("provider_ledger_path")?;
    let mut ledger = parent.join(name);
    if ledger.exists() {
        ledger = ledger.canonicalize().map_err(|_| "provider_ledger_path")?;
    } else if ledger.is_symlink() {
        return Err("provider_ledger_path".into());
    }
    drop(SqliteSessionRepository::open(database).map_err(|_| "database".to_string())?);
    let db = database
        .canonicalize()
        .map_err(|_| "database".to_string())?;
    if ledger == db || ledger.canonicalize().is_ok_and(|p| p == db) {
        return Err("provider_ledger_path".into());
    }
    if ledger.exists() {
        use std::os::unix::fs::MetadataExt;
        let a = ledger.metadata().map_err(|_| "provider_ledger_path")?;
        let b = db.metadata().map_err(|_| "database")?;
        if a.dev() == b.dev() && a.ino() == b.ino() {
            return Err("provider_ledger_path".into());
        }
    }
    let connection = rusqlite::Connection::open(&db).map_err(|_| "database")?;
    let old_table: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='provider_instances')",[],|r|r.get(0)).map_err(|_| "database")?;
    if old_table {
        let rows: u64 = connection
            .query_row("SELECT count(*) FROM provider_instances", [], |r| r.get(0))
            .map_err(|_| "database")?;
        if rows != 0 {
            return Err("provider_ledger_path.existing_provider_data".into());
        }
    }
    let configured: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_configurations')",[],|r|r.get(0)).map_err(|_| "database")?;
    if configured {
        let original: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM execution_configurations WHERE revision='server/provider-ledger-v1')",[],|r|r.get(0)).map_err(|_| "database")?;
        if original && !ledger.is_file() {
            return Err("provider_ledger_path.original".into());
        }
    }
    drop(connection);
    Ok(ledger)
}

/// Owns the independent ledger for the entire daemon lifetime, including retries.
struct ProviderOwner {
    file: std::fs::File,
    path: PathBuf,
}
impl ProviderOwner {
    fn acquire(path: &Path, database: &Path, guard: &DeploymentGuard) -> Result<Self, String> {
        use std::io::Write;
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let fail = || "provider_ledger_path.ownership".to_string();
        if path
            .parent()
            .ok_or_else(fail)?
            .metadata()
            .map_err(|_| fail())?
            .mode()
            & 0o077
            != 0
        {
            return Err(fail());
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
            .map_err(|_| fail())?;
        file.try_lock().map_err(|_| fail())?;
        let metadata = file.metadata().map_err(|_| fail())?;
        let current = path.metadata().map_err(|_| fail())?;
        if metadata.nlink() != 1
            || metadata.dev() != current.dev()
            || metadata.ino() != current.ino()
        {
            return Err(fail());
        }
        let owner_path = path.with_file_name(format!(
            ".{}.xgovernor-owner",
            path.file_name()
                .ok_or_else(fail)?
                .to_str()
                .ok_or_else(fail)?
        ));
        let expected = serde_json::json!({"database_identity":guard.database_identity(),"deployment_id":guard.deployment_id(),"ledger_device":metadata.dev(),"ledger_inode":metadata.ino()});
        if owner_path.exists() {
            let old: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&owner_path).map_err(|_| fail())?)
                    .map_err(|_| fail())?;
            if old != expected {
                return Err(fail());
            }
        } else {
            let connection = rusqlite::Connection::open(path).map_err(|_| fail())?;
            let enrolled: bool = connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='local_deployment')",
                    [],
                    |r| r.get(0),
                )
                .map_err(|_| fail())?;
            if enrolled {
                return Err(fail());
            }
            let table:bool=connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='provider_instances')",[],|r|r.get(0)).map_err(|_| fail())?;
            if table
                && connection
                    .query_row("SELECT count(*) FROM provider_instances", [], |r| {
                        r.get::<_, u64>(0)
                    })
                    .map_err(|_| fail())?
                    != 0
            {
                return Err("provider_ledger_path.unowned_provider_data".into());
            }
            let session = rusqlite::Connection::open(database).map_err(|_| fail())?;
            let table:bool=session.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='execution_configurations')",[],|r|r.get(0)).map_err(|_| fail())?;
            let registered = table && session.query_row("SELECT EXISTS(SELECT 1 FROM execution_configurations WHERE revision='server/provider-ledger-v1')",[],|r|r.get::<_,bool>(0)).map_err(|_| fail())?;
            if registered {
                return Err(fail());
            }
            let mut receipt = tempfile::NamedTempFile::new_in(path.parent().ok_or_else(fail)?)
                .map_err(|_| fail())?;
            receipt
                .write_all(&serde_json::to_vec(&expected).map_err(|_| fail())?)
                .map_err(|_| fail())?;
            receipt.as_file().sync_all().map_err(|_| fail())?;
            receipt.persist_noclobber(&owner_path).map_err(|_| fail())?;
            std::fs::File::open(path.parent().ok_or_else(fail)?)
                .and_then(|dir| dir.sync_all())
                .map_err(|_| fail())?;
        }
        Ok(Self {
            file,
            path: path.to_path_buf(),
        })
    }
}

impl Assembly {
    pub fn open_provider_ledger(&self) -> Result<Arc<dyn backend::ProviderInstanceLedger>, String> {
        Ok(Arc::new(OwnedProviderLedger {
            inner: backend::SqliteProviderInstanceLedger::open(&self.provider_ledger_path)
                .map_err(|_| "provider_ledger_path")?,
            owner: self.provider_owner.clone(),
        }))
    }
}
struct OwnedProviderLedger {
    inner: backend::SqliteProviderInstanceLedger,
    owner: Arc<ProviderOwner>,
}
impl ProviderOwner {
    fn validate(&self) -> Result<(), provider_protocol::ProviderControlError> {
        use std::os::unix::fs::MetadataExt;
        let fail = || provider_protocol::ProviderControlError::Transport {
            message: "provider ledger ownership unavailable".into(),
        };
        let held = self.file.metadata().map_err(|_| fail())?;
        let current = self.path.metadata().map_err(|_| fail())?;
        if held.nlink() != 1 || current.dev() != held.dev() || current.ino() != held.ino() {
            return Err(fail());
        }
        Ok(())
    }
}
#[async_trait]
impl backend::ProviderInstanceLedger for OwnedProviderLedger {
    async fn record_created(
        &self,
        runtime_id: &str,
        owner_ref: &str,
        instance: &provider_protocol::ProviderInstance,
    ) -> Result<(), provider_protocol::ProviderControlError> {
        self.owner.validate()?;
        self.inner
            .record_created(runtime_id, owner_ref, instance)
            .await
    }
    async fn record_deleted(
        &self,
        runtime_id: &str,
    ) -> Result<(), provider_protocol::ProviderControlError> {
        self.owner.validate()?;
        self.inner.record_deleted(runtime_id).await
    }
    async fn list_active(
        &self,
        provider: &provider_protocol::ProviderKind,
    ) -> Result<Vec<backend::ActiveLedgerEntry>, provider_protocol::ProviderControlError> {
        self.owner.validate()?;
        self.inner.list_active(provider).await
    }
}

/// Registration metadata only. Joint execution must never call the split runtime.
pub struct JointRuntime;
fn split_error() -> rt::RuntimeError {
    rt::RuntimeError::UnsupportedCapability {
        capability: "joint_lifecycle_required".into(),
    }
}
#[async_trait]
impl rt::AgentRuntime for JointRuntime {
    fn runtime_kind(&self) -> &str {
        ROOT_RUNTIME_KIND
    }
    fn capabilities(&self) -> BTreeSet<rt::RuntimeCapability> {
        BTreeSet::new()
    }
    async fn start(
        &self,
        _: rt::RuntimeStartRequest,
        _: rt::RuntimeExecutionContext,
    ) -> Result<(), rt::RuntimeError> {
        Err(split_error())
    }
    async fn attach(
        &self,
        _: &str,
        _: rt::RuntimeExecutionContext,
    ) -> Result<(), rt::RuntimeError> {
        Err(split_error())
    }
    async fn stop(&self, _: &str) -> Result<(), rt::RuntimeError> {
        Err(split_error())
    }
    async fn check_alive(&self, _: &str) -> Result<bool, rt::RuntimeError> {
        Err(split_error())
    }
    async fn submit_turn(
        &self,
        _: rt::RuntimeTurnRequest,
    ) -> Result<rt::RuntimeEventReceiver, rt::RuntimeError> {
        Err(split_error())
    }
    async fn answer_interaction(
        &self,
        _: rt::RuntimeInteractionRequest,
    ) -> Result<(), rt::RuntimeError> {
        Err(split_error())
    }
    async fn cancel(&self, _: rt::RuntimeCancelRequest) -> Result<(), rt::RuntimeError> {
        Err(split_error())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deployment_parse_reports_only_missing_field() {
        assert_eq!(Deployment::parse(b"{}").err().unwrap(), "deployment_id");
        assert_eq!(
            Deployment::parse(br#"{"deployment_id":"private credential"}"#)
                .err()
                .unwrap(),
            "lock_namespace"
        );
        assert_eq!(
            Deployment::parse(b"private credential").err().unwrap(),
            "deployment_config"
        );
    }
    #[test]
    fn missing_home_is_rejected_before_context_or_host_access() {
        let context = Context {
            host_executable: "/missing/host".into(),
            state_root: "/missing/state".into(),
            runtime_root: "/missing/runtime".into(),
            config_root: "/missing/config".into(),
            cache_root: "/missing/cache".into(),
            working_directory: "/missing/work".into(),
            fs_root: "/missing/fs".into(),
            home_directory: "/missing/home".into(),
            executable_search_path: vec![],
            environment_keys: BTreeSet::new(),
            connect_timeout_ms: 100,
        };
        assert_eq!(context.management().err().unwrap(), "environment_keys.HOME");
    }
    #[test]
    fn provider_ledger_cannot_alias_or_discard_existing_data() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let ledger = dir.path().join("providers");
        drop(SqliteSessionRepository::open(&db).unwrap());
        assert!(provider_ledger(&db, &db).is_err());
        let alias = dir.path().join("alias");
        std::fs::hard_link(&db, &alias).unwrap();
        assert!(provider_ledger(&db, &alias).is_err());
        assert_eq!(provider_ledger(&db, &ledger).unwrap(), ledger);
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE provider_instances(id TEXT); INSERT INTO provider_instances VALUES('retained');").unwrap();
        assert!(provider_ledger(&db, &ledger)
            .err()
            .unwrap()
            .contains("existing_provider_data"));
    }
    #[test]
    fn registered_provider_ledger_must_be_reopened_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db");
        let ledger = dir.path().join("providers");
        drop(SqliteSessionRepository::open(&db).unwrap());
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE execution_configurations(revision TEXT); INSERT INTO execution_configurations VALUES('server/provider-ledger-v1');").unwrap();
        assert_eq!(
            provider_ledger(&db, &ledger).err().unwrap(),
            "provider_ledger_path.original"
        );
        std::fs::write(&ledger, b"original ledger").unwrap();
        assert_eq!(provider_ledger(&db, &ledger).unwrap(), ledger);
        let alias = dir.path().join("provider-alias");
        std::os::unix::fs::symlink(&ledger, &alias).unwrap();
        assert_eq!(provider_ledger(&db, &alias).unwrap(), ledger);
    }
    #[test]
    fn provider_ledger_connections_retain_exclusive_ownership() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let database = root.path().join("sessions");
        drop(SqliteSessionRepository::open(&database).unwrap());
        let namespace = root.path().join("locks");
        let managed = root.path().join("managed");
        std::fs::create_dir(&namespace).unwrap();
        std::fs::set_permissions(&namespace, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::create_dir(&managed).unwrap();
        let guard = DeploymentGuard::acquire(
            &database,
            "deployment",
            &namespace,
            &[managed],
            &BTreeMap::new(),
        )
        .unwrap();
        let path = root.path().join("providers");
        let owner = Arc::new(ProviderOwner::acquire(&path, &database, &guard).unwrap());
        let ledger = OwnedProviderLedger {
            inner: backend::SqliteProviderInstanceLedger::open(&path).unwrap(),
            owner: owner.clone(),
        };
        drop(owner);
        let probe = std::fs::File::open(&path).unwrap();
        assert!(probe.try_lock().is_err());
        drop(ledger);
        assert!(probe.try_lock().is_ok());
    }
}
