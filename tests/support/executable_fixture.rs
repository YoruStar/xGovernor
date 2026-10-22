use std::{
    io::{self, Write},
    path::Path,
    process::{Command, Stdio},
};

/// Write in a leaf process so concurrent forks of the test runner cannot retain
/// a writable descriptor to an executable that another test is about to start.
pub fn write_executable(path: &Path, contents: impl AsRef<[u8]>) -> io::Result<()> {
    let mut writer = Command::new("/usr/bin/python3")
        .arg("-c")
        .arg("import os,sys\nwith open(sys.argv[1], 'wb') as out: out.write(sys.stdin.buffer.read())\nos.chmod(sys.argv[1], 0o700)")
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()?;
    let written = writer
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("fixture writer stdin missing"))?
        .write_all(contents.as_ref());
    let status = writer.wait()?;
    written?;
    if !status.success() {
        return Err(io::Error::other("fixture writer failed"));
    }
    Ok(())
}
