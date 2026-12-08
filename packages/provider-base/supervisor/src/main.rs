//! Controls exactly one child, with its own private launch evidence.
mod process;
#[cfg(windows)]
mod windows_child;
use std::path::PathBuf;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let action = args.next().ok_or("missing action")?;
    let dir = PathBuf::from(args.next().ok_or("missing launch directory")?);
    if !dir.is_absolute() {
        return Err("launch directory must be absolute".into());
    }
    match action.to_str() {
        #[cfg(windows)]
        Some("register" | "register-no-profile") if args.next().is_none() => {
            windows_child::register(dir.as_os_str(), action == "register-no-profile")?;
        }
        Some("run") => {
            let executable = args.next().ok_or("missing native executable")?;
            let config = args.next().ok_or("missing native configuration")?;
            if args.next().is_some()
                || !PathBuf::from(&executable).is_absolute()
                || !PathBuf::from(&config).is_absolute()
            {
                return Err("run requires an absolute executable and config".into());
            }
            process::supervise_local_runner(&dir, executable, config).await?;
        }
        Some("prepare" | "fence" | "inspect" | "graceful" | "force") if args.next().is_none() => {
            match action.to_str().unwrap() {
                "prepare" => process::prepare_spawn_witness(&dir)?,
                "fence" => println!("{}", process::fence_unstarted_launch(&dir)),
                "inspect" => {
                    let status = if process::local_exit_observed(&dir) {
                        "exited"
                    } else if process::spawn_was_fenced(&dir) {
                        "never_started"
                    } else if process::witness_exists(&dir, "graceful_requested") {
                        process::graceful_exit_issue(&dir)
                    } else if process::supervises_live_child(&dir) {
                        "running"
                    } else {
                        "unverified"
                    };
                    println!("{status}");
                }
                "graceful" => {
                    if !process::graceful_stop_supported(&dir) {
                        return Err("native graceful signal unavailable".into());
                    }
                    process::write_marker(&dir, "graceful_requested")?;
                }
                "force" => process::write_marker(&dir, "stop_requested")?,
                _ => unreachable!(),
            }
        }
        _ => return Err("invalid supervisor action".into()),
    }
    Ok(())
}
