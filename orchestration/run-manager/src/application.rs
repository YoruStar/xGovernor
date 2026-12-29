use crate::Result;
use orchestration_contract::run::{FileStat, PatchApplication};
use std::{io::Write, path::Path, process::Command};
use tempfile::NamedTempFile;

pub(crate) const INCOMPLETE_PATCH: &str = "incomplete_patch";

#[derive(Debug)]
pub(crate) enum IncompletePatch {
    BinarySummary,
    Unparseable,
}

impl IncompletePatch {
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            Self::BinarySummary => "binary summary without file contents",
            Self::Unparseable => "missing or invalid patch data",
        }
    }
}

fn full_index(line: &str) -> bool {
    let Some((old, new)) = line
        .strip_prefix("index ")
        .and_then(|index| index.split_whitespace().next())
        .and_then(|ids| ids.split_once(".."))
    else {
        return false;
    };
    matches!(old.len(), 40 | 64)
        && old.len() == new.len()
        && old
            .bytes()
            .chain(new.bytes())
            .all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn inspect(
    text: &str,
) -> std::result::Result<(NamedTempFile, Vec<FileStat>), IncompletePatch> {
    use IncompletePatch::Unparseable;
    // Git can skip a corrupt binary section while successfully parsing text.
    // Each binary header must account for one binary numstat row.
    let mut binaries = 0;
    let mut header = false;
    let mut indexed = false;
    for line in text.lines() {
        if line.starts_with("Binary files ")
            || line.starts_with("Files ") && line.ends_with(" differ")
        {
            return Err(IncompletePatch::BinarySummary);
        }
        if line.starts_with("diff --git ") {
            header = true;
            indexed = false;
        } else if line.starts_with("--- ") || line.starts_with("@@ ") {
            header = false;
        } else if header && line.starts_with("index ") {
            indexed = full_index(line);
        } else if line == "GIT binary patch" {
            if !header || !indexed {
                return Err(Unparseable);
            }
            binaries += 1;
            header = false;
        }
    }
    let mut file = NamedTempFile::new().map_err(|_| Unparseable)?;
    file.write_all(text.as_bytes()).map_err(|_| Unparseable)?;
    if text.is_empty() {
        return Ok((file, vec![]));
    }
    let files = statistics(file.path()).ok_or(Unparseable)?;
    let parsed = files.iter().filter(|f| f.added.is_none()).count();
    if files.is_empty() || parsed != binaries {
        return Err(Unparseable);
    }
    Ok((file, files))
}

pub(crate) fn apply(
    root: &Path,
    patch: &Path,
    text: &str,
    secrets: &[String],
) -> Option<PatchApplication> {
    let redact = |path: &Path| crate::redaction::text(path.display().to_string(), secrets);
    match apply_patch(root, text) {
        Ok(true) => Some(PatchApplication::Applied {
            repository: redact(root),
        }),
        Ok(false) => None,
        Err(error) => Some(PatchApplication::Failed {
            reason: crate::redaction::text(error.to_string(), secrets),
            patch: redact(patch),
        }),
    }
}

fn git() -> Command {
    let mut git = Command::new("git");
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            git.env_remove(key);
        }
    }
    git
}

fn statistics(patch: &Path) -> Option<Vec<FileStat>> {
    let output = git()
        .current_dir(patch.parent()?)
        .env("GIT_CEILING_DIRECTORIES", patch.parent()?.parent()?)
        .args(["apply", "--numstat", "-z", "--"])
        .arg(patch.file_name()?)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    std::str::from_utf8(&output.stdout)
        .ok()?
        .split_terminator('\0')
        .map(|row| {
            let mut fields = row.splitn(3, '\t');
            let (added, deleted) = match (fields.next()?, fields.next()?) {
                ("-", "-") => (None, None),
                (a, d) => (Some(a.parse().ok()?), Some(d.parse().ok()?)),
            };
            Some(FileStat {
                path: fields.next()?.into(),
                added,
                deleted,
            })
        })
        .collect()
}

pub(crate) fn check_checkout_root(root: &Path) -> Result<()> {
    let (checkout, _) = platform_sandbox::worktree::WorktreeProvider::source_checkout(root)?;
    if checkout != root {
        return Err("the original Git checkout is unavailable".into());
    }
    Ok(())
}

fn apply_patch(root: &Path, text: &str) -> Result<bool> {
    if text.is_empty() {
        return Ok(false);
    }
    // Preflight and apply the same verified bytes, never reopen selected.patch.
    let (snapshot, _) = inspect(text)
        .map_err(|error| format!("selected.patch is incomplete: {}", error.reason()))?;
    check_checkout_root(root)?;
    for options in [&["--check"][..], &[]] {
        let output = git()
            .current_dir(root)
            .env("LC_ALL", "C")
            .arg("apply")
            .args(options)
            .arg("--")
            .arg(snapshot.path())
            .output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr)
                .trim()
                .to_owned()
                .into());
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_patch_requires_contents_before_any_file_is_applied() -> Result<()> {
        let fixture = checkout()?;
        let root = fixture.path();
        let patch = root.join("selected.patch");
        let text = "--- /dev/null\n+++ b/created\n@@ -0,0 +1 @@\n+applied\n";
        let binary = "Binary files /dev/null and b/image.bin differ\n";
        let image = root.join("image.bin");
        let created = root.join("created");
        for prefix in ["", text] {
            let diff = format!("{prefix}{binary}");
            assert!(matches!(
                apply(root, &patch, &diff, &[]),
                Some(PatchApplication::Failed { reason, .. }) if !reason.is_empty()
            ));
            assert!(!created.exists() && !image.exists());
        }
        Ok(())
    }

    #[test]
    fn applies_root_and_submodule_changes_without_committing() -> Result<()> {
        let fixture = tempfile::tempdir()?;
        let root = fixture.path().join("root");
        let child = fixture.path().join("child");
        let git = |directory: &Path, args: &[&str]| -> Result<String> {
            let output = Command::new("git")
                .current_dir(directory)
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "-c",
                    "protocol.file.allow=always",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .args(args)
                .output()?;
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            Ok(String::from_utf8(output.stdout)?)
        };
        for repo in [&root, &child] {
            std::fs::create_dir(repo)?;
            git(repo, &["init", "-q"])?;
            std::fs::write(repo.join("file.txt"), "original\n")?;
            git(repo, &["add", "file.txt"])?;
            git(repo, &["commit", "-qm", "base"])?;
        }
        git(
            &root,
            &["submodule", "add", "-q", child.to_str().unwrap(), "module"],
        )?;
        git(&root, &["commit", "-qm", "register submodule"])?;
        let module = root.join("module");
        let root_head = git(&root, &["rev-parse", "HEAD"])?;
        let module_head = git(&module, &["rev-parse", "HEAD"])?;
        let gitlink = git(&root, &["ls-files", "--stage", "module"])?;
        for (edit_root, edit_module) in [(true, false), (false, true), (true, true)] {
            std::fs::write(root.join("file.txt"), "original\n")?;
            std::fs::write(module.join("file.txt"), "user edit\n")?;
            let mut content = String::new();
            for (include, path, before) in [
                (edit_root, "file.txt", "original"),
                (edit_module, "module/file.txt", "user edit"),
            ] {
                if include {
                    content.push_str(&format!(
                        "diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-{before}\n+updated\n"
                    ));
                }
            }
            assert!(apply_patch(&root, &content)?);
            assert_eq!(
                std::fs::read_to_string(root.join("file.txt"))?,
                if edit_root { "updated\n" } else { "original\n" }
            );
            assert_eq!(
                std::fs::read_to_string(module.join("file.txt"))?,
                if edit_module {
                    "updated\n"
                } else {
                    "user edit\n"
                }
            );
            assert_eq!(git(&root, &["rev-parse", "HEAD"])?, root_head);
            assert_eq!(git(&module, &["rev-parse", "HEAD"])?, module_head);
            assert_eq!(git(&root, &["ls-files", "--stage", "module"])?, gitlink);
        }
        Ok(())
    }

    fn checkout() -> Result<tempfile::TempDir> {
        let root = tempfile::tempdir()?;
        let git = |args: &[&str]| -> Result<()> {
            let status = Command::new("git")
                .current_dir(root.path())
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .status()?;
            assert!(status.success());
            Ok(())
        };
        git(&["init", "--quiet"])?;
        git(&["commit", "--quiet", "--allow-empty", "-m", "baseline"])?;
        Ok(root)
    }

    #[test]
    fn records_conflict_without_partial_changes_then_applies_after_resolution() -> Result<()> {
        let root = checkout()?;
        std::fs::write(root.path().join("a"), "before\n")?;
        std::fs::write(root.path().join("b"), "conflict\n")?;
        let patch = root.path().join("selected.patch");
        std::fs::write(
            &patch,
            "\
diff --git a/a b/a
--- a/a
+++ b/a
@@ -1 +1 @@
-before
+after
diff --git a/b b/b
--- a/b
+++ b/b
@@ -1 +1 @@
-before
+after
",
        )?;
        use PatchApplication::{Applied, Failed};
        let text = std::fs::read_to_string(&patch)?;
        let attempt = || apply(root.path(), &patch, &text, &[]);
        assert!(
            matches!(attempt(), Some(Failed { reason, patch: saved }) if !reason.is_empty() && Path::new(&saved) == patch)
        );
        assert_eq!(std::fs::read_to_string(root.path().join("a"))?, "before\n");
        assert_eq!(
            std::fs::read_to_string(root.path().join("b"))?,
            "conflict\n"
        );
        std::fs::write(root.path().join("b"), "before\n")?;
        assert!(
            matches!(attempt(), Some(Applied { repository }) if Path::new(&repository) == root.path())
        );
        let files = statistics(&patch).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(
            (&*files[0].path, files[0].added, files[0].deleted),
            ("a", Some(1), Some(1))
        );
        Ok(())
    }
}
