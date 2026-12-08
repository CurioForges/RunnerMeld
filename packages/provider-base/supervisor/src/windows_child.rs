//! Windows alternate-identity process primitive. No provider lifecycle state.
use std::{
    env, fs, io,
    ffi::{OsStr, OsString},
    os::windows::{ffi::OsStrExt, io::{AsRawHandle, FromRawHandle, OwnedHandle}},
    path::{Path, PathBuf},
};
use windows_sys::Win32::{
    Foundation::{HANDLE, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT},
    System::Threading::{
        CreateProcessWithLogonW, GetExitCodeProcess, TerminateProcess, WaitForSingleObject,
        CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CREATE_UNICODE_ENVIRONMENT, LOGON_WITH_PROFILE,
        PROCESS_INFORMATION, STARTF_USESHOWWINDOW, STARTUPINFOW,
    },
};

pub(crate) const CREDENTIAL_ENV: &str = "RM_WINDOWS_EXEC_CREDENTIAL_FILE";

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidInput, message) }

fn z(value: &OsStr) -> io::Result<Vec<u16>> {
    let mut out: Vec<_> = value.encode_wide().collect();
    if out.contains(&0) { return Err(invalid("invalid Windows process text")); }
    out.push(0);
    Ok(out)
}

// quote one argv element using the Windows C runtime backslash rules.
fn append_arg(line: &mut Vec<u16>, arg: &OsStr) -> io::Result<()> {
    if !line.is_empty() { line.push(32); }
    line.push(34);
    let mut backslashes = 0;
    for c in arg.encode_wide() {
        match c {
            0 => return Err(invalid("invalid Windows argument")),
            92 => backslashes += 1,
            34 => {
                line.extend(std::iter::repeat_n(92, backslashes * 2 + 1));
                line.push(34);
                backslashes = 0;
            }
            _ => {
                line.extend(std::iter::repeat_n(92, backslashes));
                backslashes = 0;
                line.push(c);
            }
        }
    }
    line.extend(std::iter::repeat_n(92, backslashes * 2));
    line.push(34);
    Ok(())
}

fn workload_environment() -> io::Result<Vec<u16>> {
    // Never inherit the launcher credential, CI token, or host HMAC material.
    let mut out = Vec::new();
    for key in [
        "APPDATA", "COMSPEC", "HOME", "LOCALAPPDATA", "PATH", "PATHEXT", "PROGRAMDATA",
        "PROGRAMFILES", "PYTHONPATH", "RUNNERMELD_ENVIRONMENT", "SYSTEMDRIVE", "SYSTEMROOT",
        "TEMP", "TMP", "USERPROFILE", "WINDIR",
    ] {
        if let Some(value) = env::var_os(key) {
            let mut entry = OsString::from(format!("{key}="));
            entry.push(value);
            out.extend(z(&entry)?);
        }
    }
    if out.is_empty() { out.push(0); }
    out.push(0);
    Ok(out)
}

pub(crate) struct Child {
    handle: OwnedHandle,
    pub(crate) pid: u32,
}

impl Child {
    pub(crate) fn spawn(executable: &OsStr, args: &[OsString], grouped: bool) -> io::Result<Self> {
        Self::spawn_with_logon(executable, args, grouped, LOGON_WITH_PROFILE)
    }

    fn spawn_with_logon(executable: &OsStr, args: &[OsString], grouped: bool, logon_flags: u32) -> io::Result<Self> {
        let credentials = PathBuf::from(env::var_os(CREDENTIAL_ENV).ok_or(invalid("missing private Windows user configuration"))?);
        if !credentials.is_absolute() || !Path::new(executable).is_absolute() {
            return Err(invalid("Windows workload paths must be absolute"));
        }
        let data = fs::read_to_string(credentials)?;
        let mut lines = data.lines();
        let user = lines.next().filter(|s| s.starts_with("rm-") && s.len() <= 20
            && s.bytes().all(|ch| ch.is_ascii_alphanumeric() || ch == b'-'))
            .ok_or(invalid("invalid Windows workload user configuration"))?;
        let password = lines.next().filter(|s| !s.is_empty() && s.len() <= 128)
            .ok_or(invalid("invalid Windows workload user configuration"))?;
        if lines.next().is_some() { return Err(invalid("invalid Windows workload user configuration")); }

        let mut command = Vec::new();
        append_arg(&mut command, executable)?;
        for arg in args { append_arg(&mut command, arg)?; }
        if command.len() >= 1024 { return Err(invalid("Windows workload command too long")); }
        command.push(0);
        let exe = z(executable)?;
        let user = z(OsStr::new(user))?;
        let domain = z(OsStr::new("."))?;
        let mut password = z(OsStr::new(password))?;
        let work = z(env::current_dir()?.as_os_str())?;
        let vars = workload_environment()?;
        let mut startup: STARTUPINFOW = unsafe { std::mem::zeroed() };
        startup.cb = std::mem::size_of::<STARTUPINFOW>() as u32;
        startup.dwFlags = STARTF_USESHOWWINDOW;
        let mut information: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
        let flags = CREATE_UNICODE_ENVIRONMENT | if grouped { CREATE_NEW_PROCESS_GROUP } else { CREATE_NO_WINDOW };
        let success = unsafe { CreateProcessWithLogonW(
            user.as_ptr(), domain.as_ptr(), password.as_ptr(), logon_flags,
            exe.as_ptr(), command.as_mut_ptr(), flags, vars.as_ptr().cast(),
            work.as_ptr(), &startup, &mut information,
        ) };
        let error = (success == 0).then(io::Error::last_os_error);
        password.fill(0);
        command.fill(0);
        if let Some(error) = error { return Err(error); }
        let handle = unsafe { OwnedHandle::from_raw_handle(information.hProcess) };
        let _thread = unsafe { OwnedHandle::from_raw_handle(information.hThread) };
        Ok(Self { handle, pid: information.dwProcessId })
    }

    fn raw(&self) -> HANDLE { self.handle.as_raw_handle() }

    pub(crate) fn wait(&self, timeout_ms: u32) -> io::Result<Option<u32>> {
        let wait = unsafe { WaitForSingleObject(self.raw(), timeout_ms) };
        match wait {
            WAIT_TIMEOUT => Ok(None),
            WAIT_OBJECT_0 => {
                let mut code = 0;
                if unsafe { GetExitCodeProcess(self.raw(), &mut code) } == 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(Some(code))
            }
            WAIT_FAILED => Err(io::Error::last_os_error()),
            _ => Err(io::Error::other("unexpected Windows process wait result")),
        }
    }

    pub(crate) fn stop(&self) -> io::Result<()> {
        if unsafe { TerminateProcess(self.raw(), 1) } == 0 { return Err(io::Error::last_os_error()); }
        Ok(())
    }
}

pub(crate) fn register(executable: &OsStr, without_profile: bool) -> io::Result<()> {
    use std::time::Instant;
    use std::io::Read;
    let mut input = Vec::new();
    io::stdin().lock().take(8193).read_to_end(&mut input)?;
    if input.len() > 8192 { return Err(invalid("Windows registration argument limit exceeded")); }
    let args: Vec<String> = serde_json::from_slice(&input).map_err(|_| invalid("invalid Windows registration invocation"))?;
    input.fill(0);
    if args.first().map(String::as_str) != Some("register") {
        return Err(invalid("Windows helper accepts registration only"));
    }
    let args: Vec<OsString> = args.into_iter().map(OsString::from).collect();
    // A new Azure job account has no user settings to load for this one-shot
    // command. Keep the same account, inherited-variable whitelist and ACLs.
    let started = Instant::now();
    let child = Child::spawn_with_logon(executable, &args, false,
        if without_profile { 0 } else { LOGON_WITH_PROFILE })?;
    let spawn_ms = started.elapsed().as_millis();
    let wait_started = Instant::now();
    let result = child.wait(50_000)?;
    println!("RunnerMeld startup phase=register_spawn elapsed_ms={spawn_ms}");
    println!("RunnerMeld startup phase=register_child_wait elapsed_ms={}", wait_started.elapsed().as_millis());
    match result {
        Some(0) => Ok(()),
        Some(_) => Err(io::Error::other("Windows Runner registration failed")),
        None => {
            child.stop()?;
            let _ = child.wait(3000);
            Err(io::Error::new(io::ErrorKind::TimedOut, "Windows Runner registration timed out"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_arguments_preserve_spaces_quotes_and_trailing_backslashes() {
        let mut line = Vec::new();
        append_arg(&mut line, OsStr::new(r#"C:\some dir\app.exe"#)).unwrap();
        append_arg(&mut line, OsStr::new(r#"quoted"test\"#)).unwrap();
        assert_eq!(String::from_utf16(&line).unwrap(), r#""C:\some dir\app.exe" "quoted\"test\\""#);
    }
}

