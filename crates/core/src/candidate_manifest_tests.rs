use super::*;
fn limits() -> CollectorLimits {
    CollectorLimits {
        max_entries: 10,
        max_manifest_bytes: 32768,
        max_file_bytes: 1024,
        max_total_content_bytes: 2048,
        timeout_ms: 1000,
        max_page_bytes: 1024,
        max_pages: 32,
    }
}
fn binding(l: &CollectorLimits) -> ReportBinding {
    ReportBinding {
        job_id: "job".into(),
        native_child_id: "child".into(),
        branch_id: "branch".into(),
        root_runtime_generation: 1,
        scope_digest: sha256(b"scope"),
        fence_digest: sha256(b"fence"),
        collector_sha256: sha256(b"collector"),
        limits_digest: l.digest().unwrap(),
        asset_admission_digest: sha256(b"assets"),
    }
}
fn entry(path: &str, kind: &str) -> HostManifestEntry {
    HostManifestEntry {
        path_bytes: STANDARD.encode(path),
        kind: kind.into(),
        mode: if kind == "directory" {
            0o40755
        } else {
            0o100644
        },
        uid: 65534,
        gid: 65534,
        size: (kind == "file").then_some(1),
        content_sha256: (kind == "file").then(|| sha256(b"a")),
        symlink_target_bytes: None,
        device: None,
        hardlink_group: None,
        mtime_ns: 1,
        acl_scan: "absent".into(),
        xattr_names: vec![],
        metadata_scan_digest: sha256(b"metadata"),
    }
}
fn manifest(l: &CollectorLimits) -> HostManifest {
    HostManifest {
        schema_version: 1,
        rules_version: 1,
        binding: binding(l),
        entries: vec![
            entry("", "directory"),
            entry(".hidden", "file"),
            entry("empty", "directory"),
        ],
    }
}
fn pages(m: &HostManifest, l: &CollectorLimits) -> (Vec<ManifestPage>, ManifestEnd) {
    let bytes = m.bytes().unwrap();
    let mut pages = vec![];
    for (i, chunk) in bytes.chunks(l.max_page_bytes as usize).enumerate() {
        pages.push(ManifestPage {
            binding: m.binding.clone(),
            sequence: i as u64,
            offset: (i as u64) * l.max_page_bytes,
            bytes: chunk.to_vec(),
            byte_length: chunk.len() as u64,
            sha256: sha256(chunk),
        });
    }
    let end = ManifestEnd {
        binding: m.binding.clone(),
        eof: true,
        pages: pages.len() as u64,
        entries: m.entries.len() as u64,
        bytes: bytes.len() as u64,
        sha256: sha256(&bytes),
    };
    (pages, end)
}
fn reopened(job: ManifestJob) -> ManifestJob {
    serde_json::from_slice(&serde_json::to_vec(&job).unwrap()).unwrap()
}
#[test]
fn candidate_manifest_complete_paging_survives_reopen_and_checks_full_hash() {
    let l = limits();
    let m = manifest(&l);
    let (p, end) = pages(&m, &l);
    assert!(p.len() > 1);
    let mut job = ManifestJob::new(m.binding.clone(), l, 10).unwrap();
    for page in p {
        job.accept(page, 20, &m.binding).unwrap();
        job = reopened(job);
    }
    assert_eq!(job.finish(end, 30, &m.binding).unwrap(), m);
    assert!(job.finish(pages(&m, &limits()).1, 31, &m.binding).is_err());
}
#[test]
fn candidate_manifest_rejects_missing_repeated_unordered_corrupt_or_foreign_pages_after_reopen() {
    let l = limits();
    let m = manifest(&l);
    let (p, end) = pages(&m, &l);
    for kind in [
        "missing", "repeat", "order", "offset", "hash", "length", "identity", "epoch", "eof",
        "total", "entries", "fullhash",
    ] {
        let mut job = ManifestJob::new(m.binding.clone(), l.clone(), 10).unwrap();
        let mut stream = p.clone();
        let mut end = end.clone();
        let mut current = m.binding.clone();
        match kind {
            "missing" => {
                stream.remove(0);
            }
            "repeat" => stream.insert(1, p[0].clone()),
            "order" => stream.swap(0, 1),
            "offset" => stream[0].offset = 1,
            "hash" => stream[0].sha256 = sha256(b"wrong"),
            "length" => stream[0].byte_length += 1,
            "identity" => stream[0].binding.native_child_id = "foreign".into(),
            "epoch" => current.fence_digest = sha256(b"new epoch"),
            "eof" => end.eof = false,
            "total" => end.bytes += 1,
            "entries" => end.entries += 1,
            "fullhash" => end.sha256 = sha256(b"prefix"),
            _ => unreachable!(),
        }
        let mut refused = false;
        for page in stream {
            if job.accept(page, 20, &current).is_err() {
                refused = true;
                break;
            }
            job = reopened(job);
        }
        if !refused {
            assert!(job.finish(end, 30, &current).is_err(), "{kind}");
        }
        job = reopened(job);
        assert!(
            job.finish(pages(&m, &l).1, 31, &m.binding).is_err(),
            "cannot rescue invalid {kind}"
        );
    }
}
#[test]
fn candidate_manifest_entry_file_total_report_and_page_budgets_are_cumulative() {
    for kind in ["entries", "file", "total", "report", "page", "pages"] {
        let mut l = limits();
        let mut m = manifest(&l);
        match kind {
            "entries" => l.max_entries = 2,
            "file" => m.entries[1].size = Some(l.max_file_bytes + 1),
            "total" => {
                l.max_total_content_bytes = 1024;
                m.entries[1].size = Some(600);
                m.entries.push(entry("second", "file"));
                m.entries.last_mut().unwrap().size = Some(600);
            }
            "report" => l.max_manifest_bytes = 10,
            "page" => {
                l.max_page_bytes = 512;
                l.max_pages = 64;
            }
            "pages" => {
                l.max_pages = 1;
                l.max_manifest_bytes = 1024;
            }
            _ => unreachable!(),
        }
        m.binding.limits_digest = l.digest().unwrap();
        let (p, end) = pages(&m, &limits());
        let mut job = ManifestJob::new(m.binding.clone(), l, 10).unwrap();
        let mut refused = false;
        for page in p {
            if job.accept(page, 20, &m.binding).is_err() {
                refused = true;
                break;
            }
            job = reopened(job);
        }
        if !refused {
            assert!(job.finish(end, 30, &m.binding).is_err(), "{kind}");
        }
        assert!(!job.complete, "{kind}");
    }
}
#[test]
fn candidate_manifest_deadline_never_resets_on_reopen_or_page_transition() {
    let l = limits();
    let m = manifest(&l);
    let (p, end) = pages(&m, &l);
    let mut job = ManifestJob::new(m.binding.clone(), l, 10).unwrap();
    job.accept(p[0].clone(), 1009, &m.binding).unwrap();
    let mut job = reopened(job);
    assert_eq!(job.started_at_ms, 10);
    assert_eq!(job.deadline_ms, 1010);
    assert!(job.accept(p[1].clone(), 1010, &m.binding).is_err());
    assert!(reopened(job).finish(end, 1009, &m.binding).is_err());
}
#[test]
fn candidate_manifest_required_differences_and_known_limits_are_reported_separately() {
    let l = limits();
    let a = manifest(&l);
    for kind in ["content", "mode", "uid", "gid", "path", "type", "symlink"] {
        let mut b = a.clone();
        let f = &mut b.entries[1];
        match kind {
            "content" => f.content_sha256 = Some(sha256(b"different")),
            "mode" => f.mode = 0o100600,
            "uid" => f.uid = 2,
            "gid" => f.gid = 2,
            "path" => f.path_bytes = STANDARD.encode(".other"),
            "type" => {
                f.kind = "directory".into();
                f.mode = 0o40755;
                f.size = None;
                f.content_sha256 = None;
            }
            "symlink" => {
                f.kind = "symlink".into();
                f.mode = 0o120777;
                f.size = None;
                f.content_sha256 = None;
                f.symlink_target_bytes = Some(STANDARD.encode("target"));
            }
            _ => unreachable!(),
        }
        let r = a.compare(&b, &l).unwrap();
        assert!(!r.equivalent, "{kind}");
        assert!(!r.required_differences.is_empty());
        assert_ne!(
            a.equivalence_digest().unwrap(),
            b.equivalence_digest().unwrap()
        );
    }
    let mut b = a.clone();
    b.entries[1].hardlink_group = Some("group".into());
    b.entries[1].mtime_ns += 1;
    let r = a.compare(&b, &l).unwrap();
    assert!(r.equivalent);
    assert!(r.required_differences.is_empty());
    assert_eq!(r.hardlink_differences.len(), 1);
    assert_eq!(r.mtime_differences.len(), 1);
    assert_eq!(
        a.equivalence_digest().unwrap(),
        b.equivalence_digest().unwrap()
    );
    assert_ne!(
        a.full_report_digest().unwrap(),
        b.full_report_digest().unwrap()
    );
}
#[test]
fn candidate_manifest_unknown_types_acl_xattrs_and_ambiguous_paths_fail_closed() {
    let l = limits();
    let a = manifest(&l);
    for kind in [
        "acl",
        "xattr",
        "unknown_acl",
        "unknown_type",
        "duplicate",
        "absolute",
        "parent",
        "empty",
        "noncanonical",
        "orphan",
        "type_mode",
    ] {
        let mut b = a.clone();
        match kind {
            "acl" => b.entries[1].acl_scan = "present".into(),
            "xattr" => b.entries[1].xattr_names.push("security.capability".into()),
            "unknown_acl" => b.entries[1].acl_scan = "unavailable".into(),
            "unknown_type" => b.entries[1].kind = "socket".into(),
            "duplicate" => b.entries[1].path_bytes = String::new(),
            "absolute" => b.entries[1].path_bytes = STANDARD.encode("/absolute"),
            "parent" => b.entries[1].path_bytes = STANDARD.encode("../parent"),
            "empty" => b.entries.clear(),
            "noncanonical" => b.entries[1].path_bytes = "a".into(),
            "orphan" => b.entries[1].path_bytes = STANDARD.encode("absent/child"),
            "type_mode" => b.entries[1].mode = 0o40755,
            _ => unreachable!(),
        }
        assert!(b.validate(&l).is_err(), "{kind}");
        assert!(a.compare(&b, &l).is_err());
    }
}

#[test]
fn candidate_collector_deployment_refuses_hash_or_any_effective_privilege_mismatch() {
    let collector = sha256(b"collector");
    let interpreter = sha256(b"python");
    let good = CollectorRunnerAttestation {
        collector_sha256: collector.clone(),
        interpreter_sha256: interpreter.clone(),
        uid: [65534; 3],
        gid: [65534; 3],
        supplementary_groups: vec![],
        capabilities: [0; 5],
        no_new_privileges: true,
    };
    good.validate(&collector, &interpreter).unwrap();
    for i in 0..15 {
        let mut bad = good.clone();
        match i {
            0 => bad.collector_sha256 = sha256(b"foreign"),
            1 => bad.interpreter_sha256 = sha256(b"foreign"),
            2..=4 => bad.uid[i - 2] = 0,
            5..=7 => bad.gid[i - 5] = 0,
            8 => bad.supplementary_groups.push(1),
            9..=13 => bad.capabilities[i - 9] = 1,
            14 => bad.no_new_privileges = false,
            _ => unreachable!(),
        }
        assert!(bad.validate(&collector, &interpreter).is_err(), "{i}");
    }
}
