mod admission;
mod checkpoint;
mod instance;
mod tool_permission;
pub use tool_permission::{
    PermissionBroker, PermissionQuery, ToolPolicyContext, PERMISSION_BROKER,
};
mod turn;

pub use admission::*;
pub use checkpoint::*;
pub use instance::*;
pub use platform_sandbox::{
    execution::{CommandEvent, OperationExecutionExt, COMMAND_PROGRESS},
    policy::for_backend as provider_policy,
    process_group,
};
pub use turn::*;

use platform_contracts_operation::OperationContext;
use platform_sandbox::execution::OPERATION_CONTEXT;
use std::future::Future;

/// Run a tool operation with its originating turn and operation identifiers.
pub async fn with_operation_context<F: Future>(context: OperationContext, future: F) -> F::Output {
    OPERATION_CONTEXT.scope(context, future).await
}

/// Anchor an explicit timeout at construction, even if polling starts later.
pub fn with_timeout<F: Future>(
    limit: Option<std::time::Duration>,
    future: F,
) -> impl Future<Output = Result<F::Output, tokio::time::error::Elapsed>> {
    let deadline = limit.and_then(|duration| tokio::time::Instant::now().checked_add(duration));
    with_deadline(deadline.map(Into::into), future)
}

pub async fn with_deadline<F: Future>(
    deadline: Option<std::time::Instant>,
    future: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), future).await,
        None => Ok(future.await),
    }
}

#[tokio::test(start_paused = true)]
async fn delayed_first_poll_does_not_restart_timeout() {
    use std::time::Duration;
    let limit = Duration::from_secs(1);
    let wait = with_timeout(Some(limit), std::future::pending::<()>());
    tokio::time::advance(limit).await;
    let before = tokio::time::Instant::now();
    assert!(wait.await.is_err());
    assert!(before.elapsed() < limit);
}
