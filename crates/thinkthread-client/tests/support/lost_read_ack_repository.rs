//! Commit a read through SQLite, then drop its acknowledgement.
use serde_json::Value;
use std::sync::Arc;
use xgovernor_core::*;

pub struct LostReadAckRepository(pub Arc<SqliteSessionRepository>);
#[async_trait::async_trait]
impl SessionRepository for LostReadAckRepository {
    fn host_repository(&self) -> Option<&dyn HostRepository> {
        Some(self)
    }
    fn supports_joint_transactions(&self) -> bool {
        self.0.supports_joint_transactions()
    }
    async fn list_active(
        &self,
        tenant: Option<&str>,
        limit: usize,
    ) -> Result<SessionListPage, SessionDomainError> {
        self.0.list_active(tenant, limit).await
    }
    async fn get(&self, id: &str) -> Result<Option<SessionRecord>, SessionDomainError> {
        self.0.get(id).await
    }
    async fn save(&self, record: SessionRecord) -> Result<(), SessionDomainError> {
        self.0.save(record).await
    }
}
#[async_trait::async_trait]
impl HostRepository for LostReadAckRepository {
    async fn host_target(
        &self,
        runtime_id: String,
    ) -> Result<(HostTargetV1, HostCapabilityPolicyV1), SessionDomainError> {
        self.0.host_target(runtime_id).await
    }
    async fn prepare_host(
        &self,
        prepared: HostPreparedV1,
    ) -> Result<HostAccessTokenV1, SessionDomainError> {
        self.0.prepare_host(prepared).await
    }
    async fn host_intent(&self, id: String) -> Result<HostIntentV1, SessionDomainError> {
        self.0.host_intent(id).await
    }
    async fn claim_host_step(
        &self,
        access: HostAccessTokenV1,
        step: usize,
    ) -> Result<bool, SessionDomainError> {
        self.0.claim_host_step(access, step).await
    }
    async fn record_host_step(
        &self,
        access: HostAccessTokenV1,
        step: usize,
        observation: HostObservationV1,
    ) -> Result<(), SessionDomainError> {
        self.0.record_host_step(access, step, observation).await
    }
    async fn finish_host_cleanup(
        &self,
        access: HostAccessTokenV1,
    ) -> Result<(), SessionDomainError> {
        self.0.finish_host_cleanup(access).await
    }
    async fn finish_host(
        &self,
        access: HostAccessTokenV1,
        result: Value,
    ) -> Result<Value, SessionDomainError> {
        self.0.finish_host(access, result).await
    }
    async fn fail_stale_host_read(
        &self,
        access: HostAccessTokenV1,
    ) -> Result<Value, SessionDomainError> {
        self.0.fail_stale_host_read(access).await
    }
    async fn finish_host_read(
        &self,
        access: HostAccessTokenV1,
        result: Value,
        revision_before: String,
        revision_after: String,
    ) -> Result<Value, SessionDomainError> {
        self.0
            .finish_host_read(access, result, revision_before, revision_after)
            .await?;
        Err(host_unavailable("read commit acknowledgement lost"))
    }
}
