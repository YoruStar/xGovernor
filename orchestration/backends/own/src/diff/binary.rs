use super::*;
use std::{fs, os::unix::fs::PermissionsExt, process::Stdio};
use tokio::{
    io::AsyncReadExt,
    process::{Child, Command},
    sync::oneshot,
};

pub(super) struct Control {
    deadline: Option<Instant>,
    request: oneshot::Sender<()>,
}

impl Control {
    pub(super) fn new(deadline: Option<Instant>) -> (Self, oneshot::Receiver<()>) {
        let (request, guard) = oneshot::channel();
        (Self { deadline, request }, guard)
    }

    pub(super) fn check(&self) -> BackendResult<()> {
        if self.request.is_closed() || self.deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(diff_deadline());
        }
        Ok(())
    }
}

struct Repository {
    dir: tempfile::TempDir,
    control: Control,
}

impl Repository {
    fn new(control: Control) -> BackendResult<Self> {
        control.check()?;
        let dir = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .map_err(internal)?;
        Ok(Self { dir, control })
    }

    async fn wait(&mut self, mut child: Child) -> BackendResult<String> {
        // Keep ownership of the child across cancellation so the object store
        // outlives the process, including while draining a large patch.
        let mut output = Vec::new();
        let read = async {
            child
                .stdout
                .take()
                .unwrap()
                .read_to_end(&mut output)
                .await?;
            child.wait().await
        };
        let result = tokio::select! {
            _ = self.control.request.closed() => Err(diff_deadline()),
            result = execution::with_deadline(self.control.deadline, read) =>
                result.map_err(|_| diff_deadline()).and_then(|status| status.map_err(internal)),
        };
        match result {
            Err(error) => {
                let _ = child.start_kill();
                child.wait().await.map_err(internal)?;
                Err(error)
            }
            Ok(status) if !status.success() => Err(internal("binary diff: git failed")),
            Ok(_) => String::from_utf8(output).map_err(|_| internal("invalid Git binary diff")),
        }
    }

    fn git(&mut self, args: &[&str]) -> BackendResult<String> {
        self.control.check()?;
        let child = Command::new("git")
            .current_dir(self.dir.path())
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_ATTR_NOSYSTEM", "1")
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(internal)?;
        tokio::runtime::Handle::current().block_on(self.wait(child))
    }
}

pub(super) struct Section<'a> {
    pub offset: usize,
    pub files: [Option<&'a [u8]>; 2],
    pub index_mode: Option<&'static str>,
}

/// Stage only numbered blobs. Candidate paths, attributes, links and Git
/// metadata never become filesystem entries in the temporary repository.
fn encode(sections: &[Section<'_>], sha256: bool, control: Control) -> BackendResult<String> {
    let mut repo = Repository::new(control)?;
    let format = if sha256 { "sha256" } else { "sha1" };
    repo.git(&[
        "init",
        "-q",
        "--template=",
        &format!("--object-format={format}"),
    ])?;
    fs::create_dir_all(repo.dir.path().join(".git/info")).map_err(internal)?;
    fs::write(repo.dir.path().join(".git/info/attributes"), "* -diff\n").map_err(internal)?;

    // Git ignores -diff on symlinks. Stage targets as regular blobs too,
    // preserving the original modes in the workspace patch headers.
    let mut tree = |side: usize| {
        repo.git(&["read-tree", "--empty"])?;
        for (i, section) in sections.iter().enumerate() {
            repo.control.check()?;
            if let Some(bytes) = section.files[side] {
                fs::write(repo.dir.path().join(format!("{i:016x}")), bytes).map_err(internal)?;
            }
        }
        repo.git(&["add", "--force", "--all", "--", "."])?;
        let tree = repo.git(&["write-tree"])?;
        for (i, section) in sections.iter().enumerate() {
            repo.control.check()?;
            if section.files[side].is_some() {
                fs::remove_file(repo.dir.path().join(format!("{i:016x}"))).map_err(internal)?;
            }
        }
        Ok::<_, BackendError>(tree)
    };
    let base = tree(0)?;
    let candidate = tree(1)?;
    let patch = repo.git(&[
        "diff-tree",
        "-p",
        "--binary",
        "--full-index",
        "--no-renames",
        "--no-ext-diff",
        "--no-textconv",
        "--no-commit-id",
        base.trim(),
        candidate.trim(),
    ])?;
    repo.dir.close().map_err(internal)?;
    Ok(patch)
}

pub(super) fn insert(
    patch: String,
    sections: &[Section<'_>],
    sha256: bool,
    control: Control,
) -> BackendResult<String> {
    if sections.is_empty() {
        return Ok(patch);
    }
    let encoded = encode(sections, sha256, control)?;
    let invalid = || internal("incomplete Git binary diff");
    let mut parts = encoded.split("diff --git ");
    if parts.next() != Some("") {
        return Err(invalid());
    }
    let mut result = String::with_capacity(patch.len() + encoded.len());
    let mut cursor = 0;
    for (i, section) in sections.iter().enumerate() {
        let part = parts.next().ok_or_else(invalid)?;
        let body = part
            .strip_prefix(&format!("a/{i:016x} b/{i:016x}\n"))
            .ok_or_else(invalid)?;
        let (_, index) = body.split_once("index ").ok_or_else(invalid)?;
        let (ids, payload) = index.split_once('\n').ok_or_else(invalid)?;
        if !payload.starts_with("GIT binary patch\n") {
            return Err(invalid());
        }
        result.push_str(&patch[cursor..section.offset]);
        cursor = section.offset;
        result.push_str("index ");
        result.push_str(ids.split_once(' ').map_or(ids, |(hashes, _)| hashes));
        if let Some(mode) = section.index_mode {
            result.push(' ');
            result.push_str(mode);
        }
        result.push('\n');
        result.push_str(payload);
    }
    if parts.next().is_some() {
        return Err(invalid());
    }
    result.push_str(&patch[cursor..]);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn timeout_and_cancellation_reap_blocked_git_and_remove_repository() {
        for cancel in [false, true] {
            let (control, request) = Control::new(None);
            let (started, running) = oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                let mut repo = Repository::new(control).unwrap();
                repo.git(&["init", "-q", "--template="]).unwrap();
                // An open pipe keeps Git blocked regardless of machine speed.
                let mut child = Command::new("git")
                    .current_dir(repo.dir.path())
                    .args(["hash-object", "--stdin"])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .unwrap();
                let input = child.stdin.take().unwrap();
                let pid = child.id().unwrap() as libc::pid_t;
                if !cancel {
                    repo.control.deadline = Some(Instant::now() + Duration::from_millis(100));
                }
                started
                    .send((pid, repo.dir.path().to_owned(), input))
                    .unwrap();
                tokio::runtime::Handle::current().block_on(repo.wait(child))
            });
            let (pid, path, _input) = running.await.unwrap();
            if cancel {
                drop(request);
            }
            let result = tokio::time::timeout(Duration::from_secs(5), worker)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result, Err(diff_deadline()));
            assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::ESRCH)
            );
            assert!(!path.exists());
        }
    }
}
