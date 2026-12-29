//! Transport for large artifact options and frozen rules, outside the candidate tree.
use super::*;
use crate::host::LocalTemporary;
use platform_contracts_operation::{capability::exec::ExecRequest, BackendPath, OperationBackend};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

pub(super) struct PolicyInput {
    path: String,
    digest: String,
    _local: Option<LocalTemporary>,
    remote: Option<Arc<dyn OperationBackend>>,
}

impl OwnBackend {
    pub(super) async fn policy_input(
        &self,
        branch: &str,
        backend: &Arc<dyn OperationBackend>,
        data: Vec<u8>,
    ) -> BackendResult<PolicyInput> {
        if self.0.worktree.is_some() {
            let local = self.worktree_temporary(branch).await?;
            let path = local
                .command_path
                .to_str()
                .ok_or_else(|| internal("non-UTF-8 worktree temporary path"))?
                .to_owned();
            let file = local.file.try_clone().map_err(internal)?;
            let mut file = tokio::fs::File::from_std(file);
            file.write_all(&data).await.map_err(internal)?;
            file.flush().await.map_err(internal)?;
            Ok(PolicyInput {
                path,
                digest: format!("{:x}", Sha256::digest(&data)),
                _local: Some(local),
                remote: None,
            })
        } else {
            PolicyInput::remote(backend, data).await
        }
    }
}

impl PolicyInput {
    pub(super) async fn remote(
        backend: &Arc<dyn OperationBackend>,
        data: Vec<u8>,
    ) -> BackendResult<Self> {
        let mut input = Self {
            path: format!("/tmp/.xg-policy-{}", id()),
            digest: format!("{:x}", Sha256::digest(&data)),
            _local: None,
            remote: Some(backend.clone()),
        };
        let upload = backend
            .files()
            .write_bytes(WriteBytesRequest {
                path: BackendPath(input.path.clone()),
                content: data,
                mode: WriteMode::Create,
            })
            .await;
        if matches!(upload, Err(OperationError::AlreadyExists { .. })) {
            input.remote = None;
        }
        upload.map_err(internal)?;
        Ok(input)
    }

    pub(super) async fn exec(
        mut self,
        backend: &dyn OperationBackend,
        mut request: ExecRequest,
    ) -> BackendResult<ExecResult> {
        request
            .args
            .extend([self.path.clone(), self.digest.clone()]);
        let result = backend.exec().exec(request).await.map_err(internal)?;
        // The reader unlinks its input before parsing. Only a failed or
        // cancelled dispatch may need out-of-band removal.
        if result.exit_code == Some(0) {
            self.remote = None;
        }
        Ok(result)
    }
}

impl Drop for PolicyInput {
    fn drop(&mut self) {
        if let Some(backend) = self.remote.take() {
            let path = self.path.clone();
            tokio::spawn(async move {
                let _ = backend
                    .exec()
                    .exec(ExecRequest {
                        command: "rm".into(),
                        args: vec!["-f".into(), "--".into(), path],
                        ..Default::default()
                    })
                    .await;
            });
        }
    }
}
