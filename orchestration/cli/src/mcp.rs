//! Local stdio lifetime. Neither the dispatcher nor a blocked stdout owns shutdown.
use crate::start::McpEntry;
use orchestration_mcp::{transport, McpServer};
use orchestration_run_manager::Result;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::net::UnixStream,
    },
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};

struct Stdin {
    input: File,
    wake: UnixStream,
}

impl Read for Stdin {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let mut fds = [self.input.as_raw_fd(), self.wake.as_raw_fd()].map(|fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        });
        // Both descriptors stay open during poll. Closing the peer wakes even a partial line.
        if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } < 0 {
            return Err(io::Error::last_os_error());
        }
        if fds[1].revents != 0 {
            return Ok(0);
        }
        self.input.read(bytes)
    }
}

pub fn serve(mut entry: McpEntry) -> Result<()> {
    let closed = Arc::new(AtomicBool::new(false));
    entry.service.manager = entry.service.manager.with_stdio_owner(closed.clone())?;
    let manager = entry.service.manager.clone();
    let (wake, peer) = UnixStream::pair()?;
    let mut stdin = BufReader::new(Stdin {
        input: io::stdin().as_fd().try_clone_to_owned()?.into(),
        wake: peer,
    });
    let mut stdout = File::from(io::stdout().as_fd().try_clone_to_owned()?);
    let (mut input, requests, mut messages) = transport::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (done, exits) = mpsc::channel();
    let launch = |task: Box<dyn FnOnce() -> Result<()> + Send>| {
        let done = done.clone();
        let closed = closed.clone();
        thread::spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(task))
                .unwrap_or_else(|_| Err("MCP thread panicked".into()));
            closed.store(true, Ordering::Release);
            let _ = done.send(result);
        });
    };
    launch(Box::new(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let server = McpServer::new(entry);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = stopped => (),
                    _ = server.dispatch_requests(requests) => (),
                }
            })
        }));
        runtime.shutdown_background();
        result.map_err(|_| "MCP dispatcher panicked".into())
    }));
    let writing = closed.clone();
    launch(Box::new(move || {
        while let Some(message) = messages.blocking_recv() {
            if writing.load(Ordering::Acquire) {
                break;
            }
            let mut frame = serde_json::to_vec(&message)?;
            frame.push(b'\n');
            if let Err(error) = stdout.write_all(&frame) {
                writing.store(true, Ordering::Release);
                return Err(error.into());
            }
        }
        Ok(())
    }));
    let reading = closed.clone();
    launch(Box::new(move || {
        let mut line = Vec::new();
        let result = loop {
            match stdin.read_until(b'\n', &mut line) {
                Err(error) => break Err(error.into()),
                Ok(_) if !line.ends_with(b"\n") || reading.load(Ordering::Acquire) => break Ok(()),
                Ok(_) => input.receive(&line),
            }
            line.clear();
        };
        reading.store(true, Ordering::Release);
        result
    }));

    let transport = exits.recv()?;
    drop(wake);
    let _ = stop.send(());
    let deadline = Instant::now() + Duration::from_secs(2);
    let (cancelled, cancellation) = mpsc::channel();
    thread::spawn(move || {
        let _ = cancelled.send(manager.cancel_stdio_runs());
    });
    let mut outcome =
        match cancellation.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(result) => result.and(transport),
            Err(_) => Err("stdio run cancellation did not complete".into()),
        };
    for _ in 0..2 {
        match exits.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(result) => outcome = outcome.and(result),
            Err(_) => {
                // A synchronous request or pipe write can outlive the dispatcher.
                if let Err(error) = outcome {
                    eprintln!("{error}");
                    std::process::exit(1);
                }
                std::process::exit(0);
            }
        }
    }
    outcome
}
