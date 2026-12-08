//! Process execution primitives owned by Local Provider; no domain or business state.

use std::path::Path;
use tokio::process::Command;

const NATIVE_SHUTDOWN_SECS: u64 = 3 * 60 * 60;

pub(crate) fn write_marker(dir: &Path, name: &str) -> std::io::Result<()> {
    let path = dir.join(name);
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => file.sync_all(),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
}

pub(crate) fn prepare_spawn_witness(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(&dir)?;
    write_marker(dir, "lock")
}

pub(crate) fn witness_exists(dir: &Path, name: &str) -> bool {
    dir.join(name).metadata().is_ok_and(|meta| meta.is_file())
}

pub(crate) fn spawn_was_fenced(dir: &Path) -> bool {
    witness_exists(dir, "never_started")
}

/// Recovery may fence only a launch that has not reached the native spawn
/// boundary. The original supervisor can no longer spawn after this.
pub(crate) fn fence_unstarted_launch(dir: &Path) -> bool {
    let Ok(lock) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("lock"))
    else {
        return false;
    };
    if lock.try_lock().is_err() {
        return false;
    }
    match dir.join("entered").try_exists() {
        Ok(false) => write_marker(dir, "never_started").is_ok(),
        Ok(true) => spawn_was_fenced(dir),
        Err(_) => false,
    }
}

#[cfg(windows)]
mod native_signal {
    use std::io;
    use tokio::process::Command;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn AllocConsole() -> i32;
        fn FreeConsole() -> i32;
        fn GetConsoleWindow() -> isize;
        fn GetStdHandle(which: u32) -> isize;
        fn SetStdHandle(which: u32, handle: isize) -> i32;
        fn GenerateConsoleCtrlEvent(event: u32, process_group: u32) -> i32;
    }
    #[link(name = "user32")]
    unsafe extern "system" {
        fn ShowWindow(window: isize, cmd: i32) -> i32;
    }

    pub(super) fn prepare(child: &mut Command) -> io::Result<()> {
        // Supervisor is created without an inherited console. Allocate one
        // private to it and restore redirected log handles before spawning.
        unsafe {
            let out = GetStdHandle(-11i32 as u32);
            let err = GetStdHandle(-12i32 as u32);
            FreeConsole();
            if AllocConsole() == 0 {
                return Err(io::Error::last_os_error());
            }
            let window = GetConsoleWindow();
            if window != 0 {
                ShowWindow(window, 0);
            }
            SetStdHandle(-11i32 as u32, out);
            SetStdHandle(-12i32 as u32, err);
        }
        child.creation_flags(0x00000200); // CREATE_NEW_PROCESS_GROUP
        Ok(())
    }

    pub(super) fn send(child_pid: u32) -> io::Result<()> {
        // Never use group 0 (broadcast). The known child is the group leader.
        if child_pid != 0 && unsafe { GenerateConsoleCtrlEvent(1, child_pid) } != 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

#[cfg(unix)]
mod native_signal {
    use std::io;
    use tokio::process::Command;
    unsafe extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    pub(super) fn prepare(_: &mut Command) -> io::Result<()> {
        Ok(())
    }
    pub(super) fn send(pid: u32) -> io::Result<()> {
        let positive = i32::try_from(pid)
            .ok()
            .filter(|id| *id > 0)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid child PID"))?;
        if unsafe { kill(positive, 15) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

pub(crate) fn local_exit_observed(dir: &Path) -> bool {
    witness_exists(dir, "exited")
}

pub(crate) fn graceful_stop_supported(dir: &Path) -> bool {
    witness_exists(dir, "graceful_capable") || witness_exists(dir, "exited")
}

/// A live supervisor holding the launch lock wrote its signal-capable marker.
/// A stale marker alone (e.g. supervisor abruptly died) is not liveness.
#[allow(dead_code)] // The temporary legacy bridge does not consume this.
pub(crate) fn supervises_live_child(dir: &Path) -> bool {
    if !witness_exists(dir, "graceful_capable") {
        return false;
    }
    let Ok(lock) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("lock"))
    else {
        return false;
    };
    matches!(lock.try_lock(), Err(std::fs::TryLockError::WouldBlock))
}

pub(crate) fn graceful_exit_issue(dir: &Path) -> &'static str {
    if witness_exists(dir, "graceful_signal_failed") {
        "runner_graceful_signal_unverified"
    } else if dir
        .join("graceful_signaled")
        .metadata()
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|t| t.as_secs() > NATIVE_SHUTDOWN_SECS)
    {
        "runner_graceful_exit_deadline_exceeded"
    } else {
        "runner_graceful_exit_pending"
    }
}

pub(crate) async fn supervise_local_runner(
    dir: &Path,
    executable: std::ffi::OsString,
    config: std::ffi::OsString,
) -> std::io::Result<()> {
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("lock"))?;
    lock.lock()?;
    if dir.join("entered").try_exists()? || dir.join("never_started").try_exists()? {
        return Ok(());
    }
    if witness_exists(dir, "stop_requested") || witness_exists(dir, "graceful_requested") {
        return write_marker(dir, "never_started");
    }
    write_marker(dir, "entered")?;
    let args = ["daemon".into(), "-c".into(), config];
    let mut command = Command::new(&executable);
    command.args(&args).kill_on_drop(false);
    let signal_capable = native_signal::prepare(&mut command)
        .map_err(|err| {
            eprintln!("runner graceful signal adapter unavailable: {err}");
            err
        })
        .is_ok();
    let mut child = match spawn_runner(&executable, &args, &mut command) {
        Ok(child) => child,
        Err(err) => {
            write_marker(dir, "never_started")?;
            return Err(err);
        }
    };
    if signal_capable {
        let _ = write_marker(dir, "graceful_capable");
    }
    let mut sent_graceful = false;
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(200));
    loop {
        tick.tick().await;
        if child.exited()? {
            // Preserve native process exit proof across supervisor restart.
            return write_marker(dir, "exited");
        }
        if witness_exists(dir, "stop_requested") {
            let _ = child.stop();
        } else if !sent_graceful && witness_exists(dir, "graceful_requested") {
            sent_graceful = true;
            let sent = signal_capable && child.pid().is_some_and(|pid| native_signal::send(pid).is_ok());
            let _ = write_marker(dir, if sent { "graceful_signaled" } else { "graceful_signal_failed" });
        }
    }
}

enum RunnerChild {
    Native(tokio::process::Child),
    #[cfg(windows)]
    AlternateUser(crate::windows_child::Child),
}

impl RunnerChild {
    fn exited(&mut self) -> std::io::Result<bool> {
        match self {
            Self::Native(child) => Ok(child.try_wait()?.is_some()),
            #[cfg(windows)]
            Self::AlternateUser(child) => Ok(child.wait(0)?.is_some()),
        }
    }
    fn pid(&self) -> Option<u32> {
        match self {
            Self::Native(child) => child.id(),
            #[cfg(windows)]
            Self::AlternateUser(child) => Some(child.pid),
        }
    }
    fn stop(&mut self) -> std::io::Result<()> {
        match self {
            Self::Native(child) => child.start_kill(),
            #[cfg(windows)]
            Self::AlternateUser(child) => child.stop(),
        }
    }
}

fn spawn_runner(_executable: &std::ffi::OsStr, _args: &[std::ffi::OsString],
                command: &mut Command) -> std::io::Result<RunnerChild> {
    #[cfg(windows)]
    if std::env::var_os(crate::windows_child::CREDENTIAL_ENV).is_some() {
        return crate::windows_child::Child::spawn(_executable, _args, true)
            .map(RunnerChild::AlternateUser);
    }
    command.spawn().map(RunnerChild::Native)
}
