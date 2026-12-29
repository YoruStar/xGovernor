//! Each checkpoint owns a complete delta against the run baseline. Restored
//! branches and later checkpoints never depend on an earlier delta.

use super::baseline::{create_file, descend, duplicate, reflink, Entry, Kind};
use super::{
    check_path, check_repository_boundary, content::Scanner, directory, locate_root, open_file,
    Baseline, Budget, CapturePolicy, EnvironmentLimits, EnvironmentRoots, ProtectedFiles,
    RootLocation,
};
use crate::worktree::{
    ensure_directory, invalid, io, is_directory, remove_directory, repository, Id, Result,
};
use rustix::fs::{mkdirat, readlinkat, statat, symlinkat, AtFlags, Dir, FileType, Mode, CWD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, Permissions};
use std::io::{BufReader, BufWriter, Read, Seek, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize)]
enum Change {
    Mode(u32),
    Directory(u32),
    File {
        mode: u32,
        bytes: u64,
        sha256: String,
    },
    Symlink(String),
}

#[derive(Default, Serialize, Deserialize)]
struct Delta {
    removed: BTreeSet<PathBuf>,
    changed: BTreeMap<PathBuf, Change>,
}

impl Baseline {
    pub fn capture_delta(
        self,
        state: &Path,
        workspace: &Path,
        id: Id,
        commit: &str,
        limits: EnvironmentLimits,
        policy: CapturePolicy<'_>,
    ) -> Result<Option<Id>> {
        let CapturePolicy { protected, secrets } = policy;
        let protected = self.roots.protected_files(workspace, protected)?;
        let mut remaining: BTreeMap<PathBuf, Entry> =
            serde_json::from_reader(self.manifest).map_err(io)?;
        let mut delta = Delta::default();
        let mut links = Vec::new();
        let mut budget = Budget {
            limits,
            ..Default::default()
        };
        let mut visit = |parent: &File, path: &Path| {
            delta.visit(
                parent,
                path,
                remaining.remove(path),
                &protected,
                &mut budget,
                &mut links,
            )
        };
        let anchor = directory(CWD, workspace)?;
        let mut parents = BTreeSet::new();
        for root in &self.roots.0 {
            let RootLocation::Present(parent) = locate_root(workspace, root)? else {
                continue;
            };
            parents.extend(root.ancestors().skip(1));
            let mut pending = Vec::new();
            if visit(&parent, root)? {
                pending.push(root.clone());
            }
            while let Some(path) = pending.pop() {
                let dir = descend(&anchor, &path, false)?;
                check_repository_boundary(&dir)?;
                for entry in Dir::read_from(&dir).map_err(io)? {
                    let entry = entry.map_err(io)?;
                    let name = entry
                        .file_name()
                        .to_str()
                        .map_err(|_| invalid("invalid environment path encoding"))?;
                    if matches!(name, "." | "..") {
                        continue;
                    }
                    let child = path.join(name);
                    if visit(&dir, &child)? {
                        pending.push(child);
                    }
                }
            }
        }
        // Restoring a present environment root also recreates its ancestors.
        // Every other path traversed outside the roots must come from Git.
        let mut checkout_paths = BTreeSet::new();
        validate_links(&anchor, &links, |path| {
            if !parents.contains(path) && !path.ancestors().any(|p| self.roots.contains(p)) {
                checkout_paths.insert(path.to_owned());
            }
        })?;
        repository(state).verify_link_paths(commit, checkout_paths)?;
        delta.removed.extend(remaining.into_keys());
        if delta.changed.is_empty() && delta.removed.is_empty() {
            return Ok(None);
        }
        delta.validate_paths(&self.roots)?;
        if self.requires_secrets
            && secrets.is_empty()
            && delta
                .changed
                .values()
                .any(|c| matches!(c, Change::File { .. } | Change::Symlink(_)))
        {
            return Err(invalid("missing environment admission secrets"));
        }
        let mut scanner = Scanner::new(secrets);
        let env = state.join("environment");
        let staging = env.join("staging");
        let deltas = env.join("deltas");
        ensure_directory(&staging)?;
        ensure_directory(&deltas)?;
        let path = staging.join(id.to_string());
        fs::create_dir(&path).map_err(io)?;
        let stage = directory(CWD, &path)?;
        for (path, change) in &delta.changed {
            if let Change::File { bytes, sha256, .. } = change {
                let parent = descend(&anchor, path.parent().unwrap(), false)?;
                let source = open_file(parent, Path::new(path.file_name().unwrap()))?;
                protected.check(&rustix::fs::fstat(&source).map_err(io)?)?;
                copy_verified(
                    &source,
                    &stage,
                    &payload(path),
                    *bytes,
                    sha256,
                    Some(&mut scanner),
                )?;
            }
        }
        let mut writer = BufWriter::new(create_file(&stage, Path::new("manifest"))?);
        serde_json::to_writer(&mut writer, &(id, self.id, delta)).map_err(io)?;
        writer.flush().map_err(io)?;
        fs::rename(path, deltas.join(id.to_string())).map_err(io)?;
        Ok(Some(id))
    }

    pub fn restore(self, state: &Path, workspace: &Path, delta: Option<Id>) -> Result<()> {
        let destination = directory(CWD, workspace)?;
        let Some(id) = delta else {
            let links = self.materialize_with(workspace, &BTreeSet::new(), reflink)?;
            return validate_links(&destination, &links, |_| {});
        };
        let env = directory(CWD, &state.join("environment"))?;
        let source = descend(&env, &Path::new("deltas").join(id.to_string()), false)?;
        let file = open_file(&source, Path::new("manifest"))?;
        if !file.metadata().map_err(io)?.is_file() {
            return Err(invalid("expected regular environment delta manifest"));
        }
        let (snapshot, base, delta): (Id, String, Delta) =
            serde_json::from_reader(BufReader::new(file)).map_err(io)?;
        if snapshot != id || base != self.id {
            return Err(invalid("environment delta does not match its snapshot"));
        }
        let roots = self.roots.clone();
        delta.validate_paths(&roots)?;
        // Omit deleted and replaced entries from the independent copy. No
        // removal ever needs to descend through the new checkout structure.
        let links = self.materialize_with(workspace, &delta.removed, reflink)?;
        delta.apply(&source, &destination, &roots, links)
    }
}

impl Delta {
    // Return whether enumeration should descend into this entry.
    fn visit(
        &mut self,
        parent: &File,
        path: &Path,
        old: Option<Entry>,
        protected: &ProtectedFiles,
        budget: &mut Budget,
        links: &mut Vec<PathBuf>,
    ) -> Result<bool> {
        let name = Path::new(path.file_name().unwrap());
        let stat = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW).map_err(io)?;
        protected.check(&stat)?;
        let mode = stat.st_mode as u32 & 0o777;
        let kind = FileType::from_raw_mode(stat.st_mode);
        check_path(path, kind.is_dir())?;
        let previous = old.as_ref().map(|e| &e.kind);
        let change = match kind {
            FileType::Directory if matches!(previous, Some(Kind::Directory)) => Change::Mode(mode),
            FileType::Directory => Change::Directory(mode),
            FileType::RegularFile => {
                let bytes = stat.st_size as u64;
                let comparable = match previous {
                    Some(Kind::File {
                        bytes: size,
                        sha256,
                    }) if *size == bytes => Some(sha256),
                    _ => None,
                };
                if comparable.is_none() {
                    budget.charge(bytes)?;
                }
                let sha256 = digest(&mut open_file(parent, name)?, bytes)?;
                if comparable == Some(&sha256) {
                    Change::Mode(mode)
                } else {
                    if comparable.is_some() {
                        budget.charge(bytes)?;
                    }
                    Change::File {
                        mode,
                        bytes,
                        sha256,
                    }
                }
            }
            FileType::Symlink => {
                links.push(path.to_owned());
                let target = readlinkat(parent, name, Vec::new())
                    .map_err(io)?
                    .into_string()
                    .map_err(|_| invalid("invalid environment symlink encoding"))?;
                if matches!(previous, Some(Kind::Symlink { target: old, .. }) if *old == target) {
                    return Ok(false);
                }
                budget.charge(target.len() as u64)?;
                Change::Symlink(target)
            }
            _ => return Err(invalid("unsupported special file in environment")),
        };
        if matches!(change, Change::Mode(_)) {
            if old.as_ref().is_some_and(|e| e.branch_mode() == mode) {
                return Ok(kind.is_dir());
            }
        } else if old.is_some() {
            self.removed.insert(path.to_owned());
        }
        self.changed.insert(path.to_owned(), change);
        Ok(kind.is_dir())
    }

    fn validate_paths(&self, roots: &EnvironmentRoots) -> Result<()> {
        for path in self.removed.iter().chain(self.changed.keys()) {
            roots.validate_entry(path)?;
        }
        Ok(())
    }

    fn apply(
        self,
        source: &File,
        workspace: &File,
        roots: &EnvironmentRoots,
        mut links: Vec<PathBuf>,
    ) -> Result<()> {
        for (path, change) in &self.changed {
            let parent = descend(workspace, path.parent().unwrap(), roots.contains(path))?;
            let name = Path::new(path.file_name().unwrap());
            match change {
                Change::Mode(_) => (),
                Change::Directory(_) => mkdirat(&parent, name, Mode::RWXU).map_err(io)?,
                Change::File {
                    bytes,
                    sha256,
                    mode,
                } => {
                    let input = open_file(source, &payload(path))?;
                    let file = copy_verified(&input, &parent, name, *bytes, sha256, None)?;
                    set_mode(file, *mode)?;
                }
                Change::Symlink(target) => {
                    symlinkat(target.as_str(), parent, name).map_err(io)?;
                    links.push(path.clone());
                }
            }
        }
        validate_links(workspace, &links, |_| {})?;
        // Restrictive directory modes must not prevent creating their children.
        for (path, change) in self.changed.into_iter().rev() {
            if let Change::Mode(mode) | Change::Directory(mode) = change {
                let parent = descend(workspace, path.parent().unwrap(), false)?;
                set_mode(
                    open_file(parent, Path::new(path.file_name().unwrap()))?,
                    mode,
                )?;
            }
        }
        Ok(())
    }
}

// A link with unchanged text can resolve differently after a directory
// replacement. Check all surviving links against the complete tree.
fn validate_links(workspace: &File, links: &[PathBuf], mut visit: impl FnMut(&Path)) -> Result<()> {
    for path in links {
        let mut dirs = vec![Some(workspace.try_clone().map_err(io)?)];
        let path = path
            .to_str()
            .ok_or_else(|| invalid("invalid environment path encoding"))?;
        check_target(&mut dirs, &mut PathBuf::new(), path, &mut 40, &mut visit)?;
    }
    Ok(())
}

fn check_target(
    dirs: &mut Vec<Option<File>>,
    resolved: &mut PathBuf,
    target: &str,
    remaining: &mut usize,
    visit: &mut impl FnMut(&Path),
) -> Result<()> {
    if target.starts_with('/') {
        return Err(invalid("absolute environment symlink"));
    }
    for part in target.split('/') {
        let Some(parent) = dirs.last().unwrap() else {
            return Err(invalid("invalid environment symlink ancestor"));
        };
        match part {
            "" | "." => continue,
            ".." => {
                if dirs.len() == 1 {
                    return Err(invalid("environment symlink leaves workspace"));
                }
                dirs.pop();
                resolved.pop();
                continue;
            }
            _ => {}
        }
        let stat = statat(parent, part, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|_| invalid("cannot resolve environment symlink"))?;
        resolved.push(part);
        visit(resolved);
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => dirs.push(Some(directory(parent, Path::new(part))?)),
            FileType::Symlink => {
                *remaining = remaining
                    .checked_sub(1)
                    .ok_or_else(|| invalid("cyclic or too deep environment symlink"))?;
                let next = readlinkat(parent, part, Vec::new()).map_err(io)?;
                resolved.pop();
                check_target(dirs, resolved, next.to_str().map_err(io)?, remaining, visit)?;
            }
            _ => dirs.push(None),
        }
    }
    Ok(())
}

fn set_mode(file: File, mode: u32) -> Result<()> {
    file.set_permissions(Permissions::from_mode(mode & 0o777))
        .map_err(io)
}

// Flat storage keeps untrusted candidate paths out of the private directory.
fn payload(path: &Path) -> PathBuf {
    use std::os::unix::ffi::OsStrExt;
    format!("{:x}", Sha256::digest(path.as_os_str().as_bytes())).into()
}

fn digest(file: &mut File, bytes: u64) -> Result<String> {
    let mut hash = Sha256::new();
    if !file.metadata().map_err(io)?.is_file()
        || std::io::copy(&mut file.take(bytes.saturating_add(1)), &mut hash).map_err(io)? != bytes
    {
        return Err(invalid("environment file size changed"));
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn copy_verified(
    input: &File,
    dest: &File,
    name: &Path,
    bytes: u64,
    sha256: &str,
    scanner: Option<&mut Scanner>,
) -> Result<File> {
    let mut file = create_file(dest, name)?;
    duplicate(input, &file, bytes, reflink)?;
    file.rewind().map_err(io)?;
    let actual = match scanner {
        Some(scanner) => {
            let meta = file.metadata().map_err(io)?;
            scanner.scan(&mut file, &meta)?
        }
        None => digest(&mut file, bytes)?,
    };
    if actual != sha256 {
        return Err(invalid("environment delta content mismatch"));
    }
    Ok(file)
}

pub(in crate::worktree) fn remove_delta(state: &Path, id: Id) -> Result<()> {
    let env = state.join("environment");
    if is_directory(&env)? {
        for part in ["staging", "deltas"] {
            let parent = env.join(part);
            if is_directory(&parent)? {
                remove_directory(&parent.join(id.to_string()))?;
            }
        }
    }
    Ok(())
}
