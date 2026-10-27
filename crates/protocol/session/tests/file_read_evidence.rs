use session_protocol::{SessionFileReadEvidence, SessionFileReadResult};

#[test]
fn file_read_without_evidence_preserves_legacy_json() {
    let golden = r#"{"path":"/workspace/data.bin","content_base64":"AAH/gA==","media_type":null}"#;
    let result: SessionFileReadResult = serde_json::from_str(golden).unwrap();
    assert!(result.evidence.is_none());
    assert_eq!(serde_json::to_string(&result).unwrap(), golden);
    let with_future_field = golden.replace("null}", "null,\"future_field\":true}");
    assert_eq!(
        serde_json::from_str::<SessionFileReadResult>(&with_future_field).unwrap(),
        result
    );
}

#[test]
fn file_read_evidence_wire_golden() {
    let result = SessionFileReadResult {
        path: "/workspace/empty".into(),
        content_base64: "".into(),
        media_type: None,
        evidence: Some(SessionFileReadEvidence {
            evidence_id: "opaque-read-reference".into(),
            relative_path: "empty".into(),
            byte_length: 0,
            sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
            completeness: true,
            configuration_revision: "config-v1".into(),
            content_revision_before: "revision-1".into(),
            content_revision_after: "revision-1".into(),
            workspace_epoch: "epoch-1".into(),
        }),
    };
    let golden = r#"{"path":"/workspace/empty","content_base64":"","media_type":null,"evidence":{"evidence_id":"opaque-read-reference","relative_path":"empty","byte_length":0,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","completeness":true,"configuration_revision":"config-v1","content_revision_before":"revision-1","content_revision_after":"revision-1","workspace_epoch":"epoch-1"}}"#;
    assert_eq!(serde_json::to_string(&result).unwrap(), golden);
    assert_eq!(
        serde_json::from_str::<SessionFileReadResult>(golden).unwrap(),
        result
    );
}
