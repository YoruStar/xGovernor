//! Admission of explicitly selected, ignored directories in a source checkout.

use super::{git::source_command, invalid, Result};
use platform_workspace_paths::sensitive_environment;
use rustix::fs::{openat, readlinkat, statat, AtFlags, Dir, FileType, Mode, OFlags};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::os::fd::AsFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

mod content;

/// Limits count regular files and link targets, across all declared roots.
#[derive(Default, Clone, Copy)]
pub struct EnvironmentLimits {
    pub total_bytes: Option<u64>,
    pub files: Option<u64>,
    pub file_bytes: Option<u64>,
}

#[derive(Debug, Default, Clone, serde::Serialize)]
#[serde(transparent)]
pub struct EnvironmentRoots(BTreeSet<PathBuf>);

impl EnvironmentRoots {
    pub(super) fn contains(&self, path: &Path) -> bool {
        self.0.contains(path)
    }
}

#[derive(Debug)]
pub enum EnvironmentEntry {
    Directory,
    File { bytes: u64 },
    Symlink(String),
}

#[derive(Debug)]
pub struct AdmittedEnvironment {
    pub roots: EnvironmentRoots,
    pub entries: BTreeMap<PathBuf, EnvironmentEntry>,
}

fn check_path(path: &Path, directory: bool) -> Result<()> {
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    let scratch = name
        .strip_prefix("mcts-solver.")
        .or_else(|| name.strip_prefix("mcts-verify."));
    if name.eq_ignore_ascii_case(".git")
        || matches!(name, ".xgovernor" | ".mcts")
        || scratch.is_some_and(|s| s.len() == 6 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
    {
        return Err(invalid("private path in environment"));
    }
    if sensitive_environment(
        path.to_str()
            .ok_or_else(|| invalid("invalid environment path encoding"))?,
        directory,
    ) {
        return Err(invalid("sensitive path in environment"));
    }
    Ok(())
}

fn validate_roots(paths: &[String]) -> Result<EnvironmentRoots> {
    let mut roots = BTreeSet::new();
    for path in paths {
        let path = path.strip_suffix('/').unwrap_or(path);
        if path.contains(['*', '?', '[', ']', '\\', '\0'])
            || path.as_bytes().get(1) == Some(&b':')
            || path.split('/').any(|p| matches!(p, "" | "." | ".."))
        {
            return Err(invalid(
                "expected normalized repository-relative environment directory",
            ));
        }
        let path = Path::new(path);
        // Git may read control files without an explicit pathspec, including
        // when a candidate replaces a declared directory with a regular file.
        if path.file_name().is_some_and(|name| {
            let name = name.to_string_lossy();
            name.eq_ignore_ascii_case(".gitignore") || name.eq_ignore_ascii_case(".gitattributes")
        }) {
            return Err(invalid("environment root conflicts with Git control file"));
        }
        for prefix in path.ancestors().take_while(|p| p.parent().is_some()) {
            check_path(prefix, true)?;
        }
        if !roots.insert(path.to_owned()) {
            return Err(invalid("duplicate environment root"));
        }
    }
    if roots
        .iter()
        .any(|root| root.ancestors().skip(1).any(|p| roots.contains(p)))
    {
        return Err(invalid("overlapping environment roots"));
    }
    Ok(EnvironmentRoots(roots))
}

fn check_git(workspace: &Path, root: &Path) -> Result<()> {
    let failed = || invalid("cannot verify environment Git identity");
    let index = source_command(workspace)
        .args(["--literal-pathspecs", "ls-files", "--cached", "-z", "--"])
        .arg(root)
        .output()
        .map_err(|_| failed())?;
    if !index.status.success() {
        return Err(failed());
    }
    if !index.stdout.is_empty() {
        return Err(invalid("environment root conflicts with tracked files"));
    }
    // Git cannot re-include descendants of an excluded directory.
    let ignored = source_command(workspace)
        .args(["check-ignore", "--no-index", "-q", "--"])
        .arg(Path::new(".").join(root))
        .output()
        .map_err(|_| failed())?;
    match ignored.status.code() {
        Some(0) => Ok(()),
        Some(1) => Err(invalid("environment directory is not ignored")),
        _ => Err(failed()),
    }
}

fn directory(parent: impl AsFd, name: &Path) -> Result<File> {
    openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|_| invalid("expected accessible environment directory without symlink ancestors"))
}

fn check_repository_boundary(dir: &File) -> Result<()> {
    let exists = |name: &str| match statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Ok(_) => Ok(true),
        Err(_) => Err(invalid("cannot verify environment repository boundary")),
    };
    if exists(".git")? || (exists("HEAD")? && exists("objects")? && exists("refs")?) {
        return Err(invalid("nested repository in environment path"));
    }
    Ok(())
}

fn source_directory(workspace: &File, root: &Path) -> Result<File> {
    let mut dir = workspace
        .try_clone()
        .map_err(|_| invalid("cannot open environment workspace"))?;
    for part in root {
        dir = directory(&dir, Path::new(part))?;
        check_repository_boundary(&dir)?;
    }
    Ok(dir)
}

#[derive(Default)]
struct Budget {
    limits: EnvironmentLimits,
    files: u64,
    bytes: u64,
}

impl Budget {
    fn charge(&mut self, size: u64) -> Result<()> {
        if self.limits.file_bytes.is_some_and(|max| size > max) {
            return Err(invalid("environment file size limit exceeded"));
        }
        self.files += 1;
        if self.limits.files.is_some_and(|max| self.files > max) {
            return Err(invalid("environment file count limit exceeded"));
        }
        self.bytes = self
            .bytes
            .checked_add(size)
            .ok_or_else(|| invalid("environment size overflow"))?;
        if self.limits.total_bytes.is_some_and(|max| self.bytes > max) {
            return Err(invalid("environment total byte limit exceeded"));
        }
        Ok(())
    }
}

/// Enumerate without following links. Validate the link graph against exactly
/// the entries admitted, without consulting any target outside the checkout.
pub fn admit_environment(
    workspace: &Path,
    paths: &[String],
    limits: EnvironmentLimits,
    known_secrets: &[String],
) -> Result<AdmittedEnvironment> {
    let roots = validate_roots(paths)?;
    let mut entries = BTreeMap::new();
    let mut budget = Budget {
        limits,
        ..Default::default()
    };
    let mut scanner = content::Scanner::new(known_secrets);
    let anchor = File::open(workspace).map_err(|_| invalid("cannot open environment workspace"))?;
    for root in &roots.0 {
        let dir = source_directory(&anchor, root)?;
        check_git(workspace, root)?;
        entries.insert(root.clone(), EnvironmentEntry::Directory);
        let unreadable = |_| invalid("cannot enumerate environment directory");
        let mut pending = vec![(root.clone(), Dir::new(dir).map_err(unreadable)?)];
        while let Some((parent, stream)) = pending.last_mut() {
            let Some(entry) = stream.next() else {
                pending.pop();
                continue;
            };
            let dir = stream.fd().map_err(unreadable)?;
            let entry = entry.map_err(unreadable)?;
            let name = entry
                .file_name()
                .to_str()
                .map_err(|_| invalid("invalid environment path encoding"))?;
            if matches!(name, "." | "..") {
                continue;
            }
            let path = parent.join(name);
            let stat = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(unreadable)?;
            let file_type = FileType::from_raw_mode(stat.st_mode);
            check_path(&path, file_type.is_dir())?;
            let kind = match file_type {
                FileType::Directory => {
                    let child = directory(dir, Path::new(name))?;
                    check_repository_boundary(&child)?;
                    pending.push((path.clone(), Dir::new(child).map_err(unreadable)?));
                    EnvironmentEntry::Directory
                }
                FileType::RegularFile => {
                    let fd = openat(
                        dir,
                        name,
                        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                        Mode::empty(),
                    )
                    .map_err(|_| invalid("cannot open environment file"))?;
                    let mut file = File::from(fd);
                    let meta = file
                        .metadata()
                        .map_err(|_| invalid("cannot inspect environment file"))?;
                    if !meta.is_file()
                        || meta.ino() != stat.st_ino
                        || meta.dev() != stat.st_dev as u64
                    {
                        return Err(invalid("environment file changed during admission"));
                    }
                    budget.charge(meta.len())?;
                    scanner.scan(&mut file, &meta)?;
                    EnvironmentEntry::File { bytes: meta.len() }
                }
                FileType::Symlink => {
                    let target = readlinkat(dir, name, Vec::new())
                        .map_err(|_| invalid("cannot read environment symlink"))?
                        .into_string()
                        .map_err(|_| invalid("invalid environment symlink encoding"))?;
                    budget.charge(target.len() as u64)?;
                    EnvironmentEntry::Symlink(target)
                }
                _ => return Err(invalid("unsupported special file in environment")),
            };
            entries.insert(path, kind);
        }
        for (path, entry) in entries
            .range(root.clone()..)
            .take_while(|(p, _)| p.starts_with(root))
        {
            if let EnvironmentEntry::Symlink(target) = entry {
                let resolved = resolve(&entries, root, path, target, &mut 40)?;
                if path.starts_with(resolved) {
                    return Err(invalid("cyclic environment symlink"));
                }
            }
        }
    }
    Ok(AdmittedEnvironment { roots, entries })
}

fn resolve(
    entries: &BTreeMap<PathBuf, EnvironmentEntry>,
    root: &Path,
    link: &Path,
    target: &str,
    remaining: &mut usize,
) -> Result<PathBuf> {
    if target.starts_with('/') {
        return Err(invalid("absolute environment symlink"));
    }
    *remaining = remaining
        .checked_sub(1)
        .ok_or_else(|| invalid("cyclic or too deep environment symlink"))?;
    let mut path = link.parent().unwrap().to_owned();
    for part in target.split('/') {
        if !matches!(entries.get(&path), Some(EnvironmentEntry::Directory)) {
            return Err(invalid("invalid environment symlink ancestor"));
        }
        match part {
            "" | "." => continue,
            ".." if path == root => return Err(invalid("environment symlink leaves its root")),
            ".." => {
                path.pop();
            }
            name => {
                path.push(name);
                match entries.get(&path) {
                    None => return Err(invalid("dangling environment symlink")),
                    Some(EnvironmentEntry::Symlink(next)) => {
                        path = resolve(entries, root, &path, next, remaining)?;
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(path)
}
