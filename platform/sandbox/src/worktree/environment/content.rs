//! Bounded binary scanning, including signatures split across reads.

use super::{invalid, Result};
use memchr::memmem;
use sha2::{Digest, Sha256};
use std::fs::{File, Metadata};
use std::io::Read;
use std::os::unix::fs::MetadataExt;

const CHUNK: usize = 64 * 1024;
const SIGNATURE_WINDOW: usize = 96;

pub(super) struct Scanner<'a> {
    secrets: Vec<&'a [u8]>,
    overlap: usize,
    buffer: Vec<u8>,
}

impl<'a> Scanner<'a> {
    pub(super) fn new(known_secrets: &'a [String]) -> Self {
        let secrets: Vec<_> = known_secrets
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| s.as_bytes())
            .collect();
        let overlap = secrets
            .iter()
            .map(|s| s.len())
            .max()
            .unwrap_or(0)
            .max(SIGNATURE_WINDOW)
            - 1;
        Self {
            secrets,
            overlap,
            buffer: vec![0; CHUNK + overlap],
        }
    }

    pub(super) fn scan(&mut self, file: &mut File, before: &Metadata) -> Result<String> {
        let mut digest = Sha256::new();
        let failed = |_| invalid("cannot read environment file");
        let changed = || invalid("environment file changed during admission");
        let mut retained = 0;
        let mut size = 0;
        loop {
            let read = file
                .read(&mut self.buffer[retained..retained + CHUNK])
                .map_err(failed)?;
            if read == 0 {
                break;
            }
            size += read as u64;
            if size > before.len() {
                return Err(changed());
            }
            let end = retained + read;
            let bytes = &self.buffer[..end];
            if self
                .secrets
                .iter()
                .any(|secret| memmem::find(bytes, secret).is_some())
                || has_signature(bytes, size == end as u64, size == before.len())
            {
                return Err(invalid("private key or credential in environment file"));
            }
            digest.update(&bytes[retained..]);
            retained = self.overlap.min(end);
            self.buffer.copy_within(end - retained..end, 0);
        }
        let after = file.metadata().map_err(failed)?;
        if size != before.len()
            || after.len() != size
            || (before.ctime(), before.ctime_nsec()) != (after.ctime(), after.ctime_nsec())
        {
            return Err(changed());
        }
        Ok(format!("{:x}", digest.finalize()))
    }
}

fn identifier(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'$')
}

fn has_signature(bytes: &[u8], at_start: bool, at_end: bool) -> bool {
    for start in memmem::find_iter(bytes, b"-----BEGIN ") {
        let header = &bytes[start..bytes.len().min(start + SIGNATURE_WINDOW)];
        if memmem::find(header, b"PRIVATE KEY-----").is_some()
            || header.starts_with(b"-----BEGIN PGP PRIVATE KEY BLOCK-----")
        {
            return true;
        }
    }
    // Require a provider-specific prefix and a substantial token body. Generic
    // variable names (e.g. password or token) are common in installed sources.
    for (prefix, length) in [
        ("AKIA", 16),
        ("ASIA", 16),
        ("ghp_", 36),
        ("gho_", 36),
        ("ghu_", 36),
        ("ghs_", 36),
        ("ghr_", 36),
        ("github_pat_", 32),
        ("npm_", 36),
        ("AIza", 35),
        ("sk-", 32),
        ("glpat-", 20),
    ] {
        for start in memmem::find_iter(bytes, prefix.as_bytes()) {
            // A prefix at the start of the overlap was already checked with
            // its left context. Only the real start of the file is a boundary.
            if start == 0 && !at_start
                || start > 0 && (identifier(bytes[start - 1]) || bytes[start - 1] == b'.')
            {
                continue;
            }
            let body = start + prefix.len();
            let end = body + length;
            let Some(token) = bytes.get(body..end) else {
                continue;
            };
            let variable = matches!(prefix, "github_pat_" | "sk-" | "glpat-");
            // A fixed-width token needs a delimiter or EOF. If the read ends
            // here the overlap includes the prefix and both boundaries.
            if !variable
                && (end == bytes.len() && !at_end || bytes.get(end).is_some_and(|&b| identifier(b)))
            {
                continue;
            }
            if token.iter().all(|&b| match prefix {
                "AKIA" | "ASIA" => b.is_ascii_uppercase() || b.is_ascii_digit(),
                "AIza" | "sk-" | "github_pat_" | "glpat-" => {
                    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')
                }
                _ => b.is_ascii_alphanumeric(),
            }) {
                return true;
            }
        }
    }
    false
}
