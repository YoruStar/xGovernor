//! Preflight of the controlled deployment seed before native resources exist.
use crate::{candidate_capacity::CandidateCapacityBounds, candidate_manifest::CollectorLimits};
use crate::{candidate_store::fingerprint::sha256, SessionDomainError};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path, time::Instant};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateSeedInventory {
    pub entries: u64,
    pub max_file_bytes: u64,
    pub total_content_bytes: u64,
    pub digest: String,
}
fn reject(message: &str) -> SessionDomainError {
    SessionDomainError::Conflict {
        message: message.into(),
    }
}

/// This reads a deployment-owned import tree, never a running private branch.
#[cfg(unix)]
pub fn inspect_candidate_seed(
    root: &Path,
    bounds: &CandidateCapacityBounds,
    limits: &CollectorLimits,
) -> Result<CandidateSeedInventory, SessionDomainError> {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    };
    limits.validate()?;
    let started = Instant::now();
    let mut result = CandidateSeedInventory {
        entries: 0,
        max_file_bytes: 0,
        total_content_bytes: 0,
        digest: String::new(),
    };
    let mut stack = vec![root.to_path_buf()];
    let mut records = Vec::new();
    let mut record_bytes = 2u64;
    let mut directories = Vec::new();
    while let Some(path) = stack.pop() {
        if started.elapsed().as_millis() >= u128::from(limits.timeout_ms) {
            return Err(reject("deployment seed scan expired"));
        }
        let metadata = fs::symlink_metadata(&path)
            .map_err(|_| reject("deployment seed metadata unavailable"))?;
        result.entries += 1;
        if result.entries > limits.max_entries {
            return Err(reject("deployment seed entry budget exceeded"));
        }
        // The initial deployment profile supports ordinary files/directories.
        // Other types require a separately reviewed import profile.
        if metadata.file_type().is_symlink() {
            let name = std::ffi::CString::new(path.as_os_str().as_bytes())
                .map_err(|_| reject("invalid seed path"))?;
            if unsafe { libc::llistxattr(name.as_ptr(), std::ptr::null_mut(), 0) } != 0 {
                return Err(reject(
                    "deployment seed link metadata unreviewed or unavailable",
                ));
            }
            let target =
                fs::read_link(&path).map_err(|_| reject("deployment seed link unavailable"))?;
            let after =
                fs::symlink_metadata(&path).map_err(|_| reject("deployment seed link changed"))?;
            if metadata.ino() != after.ino()
                || metadata.ctime() != after.ctime()
                || metadata.ctime_nsec() != after.ctime_nsec()
            {
                return Err(reject("deployment seed link changed"));
            }
            let record = serde_json::json!([
                path.strip_prefix(root)
                    .map_err(|_| reject("deployment seed link scope"))?
                    .as_os_str()
                    .as_bytes(),
                metadata.mode(),
                metadata.uid(),
                metadata.gid(),
                ["symlink", target.as_os_str().as_bytes()]
            ]);
            record_bytes = record_bytes
                .checked_add(
                    serde_json::to_vec(&record)
                        .map_err(|_| reject("seed link encoding"))?
                        .len() as u64
                        + 1,
                )
                .ok_or_else(|| reject("seed inventory overflow"))?;
            if record_bytes > limits.max_manifest_bytes {
                return Err(reject("deployment seed record budget exceeded"));
            }
            bounds.admit_scope(
                result.entries,
                result.max_file_bytes,
                result.total_content_bytes,
            )?;
            records.push(record);
            continue;
        }
        if !(metadata.is_file() || metadata.is_dir()) {
            return Err(reject("unreviewed deployment seed object type"));
        }
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                libc::O_NOFOLLOW
                    | libc::O_NONBLOCK
                    | if metadata.is_dir() {
                        libc::O_DIRECTORY
                    } else {
                        0
                    },
            )
            .open(&path)
            .map_err(|_| reject("deployment seed is not readable"))?;
        let opened = file
            .metadata()
            .map_err(|_| reject("deployment seed descriptor unavailable"))?;
        let identity = |m: &fs::Metadata| {
            (
                m.dev(),
                m.ino(),
                m.mode(),
                m.uid(),
                m.gid(),
                m.size(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
            )
        };
        if identity(&metadata) != identity(&opened) {
            return Err(reject("deployment seed changed while opening"));
        }
        // A failed query is unknown metadata, never an empty attribute set.
        let attributes = unsafe { libc::flistxattr(file.as_raw_fd(), std::ptr::null_mut(), 0) };
        if attributes != 0 {
            return Err(reject(
                "deployment seed has unreviewed or unobservable ACL/xattr",
            ));
        }
        let content = if metadata.is_file() {
            if metadata.len() > bounds.max_file_bytes || metadata.len() > limits.max_file_bytes {
                return Err(reject("deployment seed file budget exceeded"));
            }
            let mut block = [0u8; 65536];
            let mut read = 0u64;
            let mut chain = sha256(b"deployment-seed-block-chain-v1");
            loop {
                if started.elapsed().as_millis() >= u128::from(limits.timeout_ms) {
                    return Err(reject("deployment seed scan expired"));
                }
                let mut n = 0;
                while n < block.len() {
                    let part = file
                        .read(&mut block[n..])
                        .map_err(|_| reject("deployment seed content unavailable"))?;
                    if part == 0 {
                        break;
                    }
                    n += part;
                }
                if n == 0 {
                    break;
                }
                read += n as u64;
                if read > metadata.len()
                    || read.saturating_add(result.total_content_bytes)
                        > bounds
                            .max_total_content_bytes
                            .min(limits.max_total_content_bytes)
                {
                    return Err(reject("deployment seed content budget exceeded"));
                }
                chain = sha256(
                    &serde_json::to_vec(&(chain, n, sha256(&block[..n])))
                        .map_err(|_| reject("deployment seed block encoding"))?,
                );
            }
            if read != metadata.len() {
                return Err(reject("deployment seed incomplete or changed"));
            }
            result.max_file_bytes = result.max_file_bytes.max(metadata.len());
            result.total_content_bytes = result
                .total_content_bytes
                .checked_add(metadata.len())
                .ok_or_else(|| reject("deployment seed content overflow"))?;
            Some(serde_json::json!(["block-chain-v1", read, chain]))
        } else {
            directories.push((path.clone(), identity(&metadata)));
            let mut children = Vec::new();
            for child in
                fs::read_dir(&path).map_err(|_| reject("deployment seed directory unavailable"))?
            {
                if result.entries + stack.len() as u64 + children.len() as u64
                    >= limits.max_entries.min(bounds.max_entries)
                {
                    return Err(reject("deployment seed enumeration budget exceeded"));
                }
                children.push(
                    child
                        .map_err(|_| reject("deployment seed enumeration failed"))?
                        .path(),
                );
            }
            children.sort();
            stack.extend(children.into_iter().rev());
            None
        };
        bounds.admit_scope(
            result.entries,
            result.max_file_bytes,
            result.total_content_bytes,
        )?;
        if result.total_content_bytes > limits.max_total_content_bytes
            || identity(&metadata)
                != identity(
                    &file
                        .metadata()
                        .map_err(|_| reject("deployment seed descriptor changed"))?,
                )
            || identity(&metadata)
                != identity(
                    &fs::symlink_metadata(&path)
                        .map_err(|_| reject("deployment seed path changed"))?,
                )
        {
            return Err(reject("deployment seed changed or exceeded content budget"));
        }
        let path_bytes = path
            .strip_prefix(root)
            .map_err(|_| reject("deployment seed scope changed"))?
            .as_os_str()
            .as_bytes();
        let record = serde_json::json!([
            path_bytes,
            metadata.mode(),
            metadata.uid(),
            metadata.gid(),
            content
        ]);
        record_bytes = record_bytes
            .checked_add(
                serde_json::to_vec(&record)
                    .map_err(|_| reject("deployment seed encoding"))?
                    .len() as u64
                    + 1,
            )
            .ok_or_else(|| reject("deployment seed record overflow"))?;
        if record_bytes > limits.max_manifest_bytes {
            return Err(reject("deployment seed record budget exceeded"));
        }
        records.push(record);
    }
    let bytes =
        serde_json::to_vec(&records).map_err(|_| reject("deployment seed inventory encoding"))?;
    if bytes.len() as u64 > limits.max_manifest_bytes
        || started.elapsed().as_millis() >= u128::from(limits.timeout_ms)
    {
        return Err(reject("deployment seed inventory budget exceeded"));
    }
    for (path, identity) in directories {
        let after =
            fs::symlink_metadata(path).map_err(|_| reject("deployment seed directory changed"))?;
        if identity
            != (
                after.dev(),
                after.ino(),
                after.mode(),
                after.uid(),
                after.gid(),
                after.size(),
                after.mtime(),
                after.mtime_nsec(),
                after.ctime(),
                after.ctime_nsec(),
            )
        {
            return Err(reject(
                "deployment seed directory changed during enumeration",
            ));
        }
    }
    result.digest = sha256(&bytes);
    Ok(result)
}

#[cfg(not(unix))]
pub fn inspect_candidate_seed(
    _: &Path,
    _: &CandidateCapacityBounds,
    _: &CollectorLimits,
) -> Result<CandidateSeedInventory, SessionDomainError> {
    Err(crate::unsupported_joint("candidate_seed"))
}
