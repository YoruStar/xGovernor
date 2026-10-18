//! Public checkpoint fields are checked independently of operation identity.
use super::*;

pub(super) fn request(
    n: &JointNativeIntent,
    request: &sdk::CheckpointRequestView,
    old: Option<&JointNativeOutcome>,
) -> Result<()> {
    use sdk::{
        CheckpointMainResult as Main, CheckpointPhase as Phase, CheckpointRequestKind as Kind,
        CheckpointRequestState as State,
    };
    let capture = n.method == "checkpoint.create";
    let expected = if capture { Kind::Create } else { Kind::Remove };
    let identity = request.request_id.trim();
    if identity.is_empty() || request.kind != expected {
        return Err(DurableOperationError::Identity(
            "checkpoint request identity or kind changed",
        ));
    }
    if let Some(old) = old {
        if old.payload["request"]["requestId"]
            .as_str()
            .is_some_and(|id| id != request.request_id)
        {
            return Err(DurableOperationError::Identity(
                "checkpoint request identity changed",
            ));
        }
        let result = &old.payload["request"]["result"];
        if !result.is_null() && *result != encode(&request.result)? {
            return Err(DurableOperationError::Identity(
                "checkpoint committed result changed",
            ));
        }
    }
    let phase_valid = if capture {
        matches!(
            request.phase,
            Phase::Accepted | Phase::Capturing | Phase::Publishing | Phase::Resuming | Phase::Done
        )
    } else {
        matches!(
            request.phase,
            Phase::Accepted
                | Phase::Preparing
                | Phase::Prepared
                | Phase::Committing
                | Phase::Committed
                | Phase::Cleaning
                | Phase::Done
        )
    };
    if !phase_valid
        || (request.state == State::Accepted
            && (request.phase != Phase::Accepted || request.result.is_some()))
        || (request.state == State::Succeeded
            && (request.phase != Phase::Done || request.result.is_none()))
        || (request.state == State::Running && request.phase == Phase::Done)
    {
        return Err(DurableOperationError::Identity(
            "checkpoint state and phase disagree",
        ));
    }
    match &request.result {
        Some(Main::Created { checkpoint_id }) if capture && !checkpoint_id.trim().is_empty() => {}
        Some(Main::Removed { checkpoint_id })
            if !capture && Some(checkpoint_id.as_str()) == n.params["checkpointId"].as_str() => {}
        None => {}
        _ => {
            return Err(DurableOperationError::Identity(
                "checkpoint result target or kind changed",
            ))
        }
    }
    Ok(())
}

pub(super) fn metadata(
    n: &JointNativeIntent,
    request: &sdk::CheckpointRequestView,
    cp: &sdk::CheckpointRecord,
    current: &sdk::ThinkThreadView,
    pending: &CandidatePendingOperation,
) -> Result<()> {
    let Some(sdk::CheckpointMainResult::Created { checkpoint_id }) = &request.result else {
        return Err(DurableOperationError::Identity("capture result absent"));
    };
    let expected_private = current.fs_branch_id.is_some();
    let previous = pending
        .steps
        .iter()
        .filter(|(s, _)| {
            s.native.method == "thinkthread.get"
                && s.native.params["thinkthreadId"] == n.params["thinkthreadId"]
        })
        .filter_map(|(_, o)| o.as_ref())
        .last()
        .map(|o| &o.payload["view"]);
    if cp.id != *checkpoint_id
        || Some(cp.source_thinkthread_id.as_str()) != n.params["thinkthreadId"].as_str()
        || cp.created_by_request_id != request.request_id
        || cp.state != sdk::CheckpointState::Available
        || cp.source_content_revision.0 == 0
        || cp.source_content_revision != current.content_revision
        || (cp.source_fs_kind == sdk::CheckpointFsKind::Private) != expected_private
        || cp.fs_snapshot_id.trim().is_empty()
        || cp.session_format.id.trim().is_empty()
        || cp.session_format.version == 0
        || cp.session_artifact_digest.len() != 64
        || !cp
            .session_artifact_digest
            .bytes()
            .all(|v| v.is_ascii_hexdigit())
        || Some(current.thinkthread_id.as_str()) != n.params["thinkthreadId"].as_str()
        || Some(current.root_id.as_str()) != n.params["runtimeThinkthreadId"].as_str()
        || current.needs_recovery
        || !current.state.eq_ignore_ascii_case("running")
        || !current
            .session_state
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("ready"))
        || previous.is_some_and(|v| {
            v["fsBranchId"].as_str() != current.fs_branch_id.as_deref()
                || v["rootId"] != current.root_id
        })
    {
        return Err(DurableOperationError::Identity(
            "capture metadata or current source binding changed",
        ));
    }
    Ok(())
}
