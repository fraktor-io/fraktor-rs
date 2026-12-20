// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-lock`: machine-wide Lean lock, process-group isolation, and signal forwarding
//! (#2079, #1697, #632).

use std::{
  env,
  ffi::{OsStr, OsString},
  process::ExitCode,
  time::Duration,
};

mod policy;
#[cfg(unix)]
mod unix;

use policy::{holds_lock, parse_cancel_seconds, resolve_lock_file};

fn run_subcommand(args: &[OsString]) -> u8 {
  let command = match args {
    | [sep, rest @ ..] if sep.as_os_str() == OsStr::new("--") && !rest.is_empty() => rest,
    | rest if !rest.is_empty() && rest[0].as_os_str() != OsStr::new("--") => rest,
    | _ => {
      eprintln!("usage: xtask lean-lock <holds-lock | run -- <command> [args...]>");
      return 2;
    },
  };

  let cancel_raw = env::var_os("FRAKTOR_LEAN_CANCEL_SECONDS");
  let grace_secs = match parse_cancel_seconds(cancel_raw.as_deref()) {
    | Ok(secs) => secs,
    | Err(msg) => {
      eprintln!("{msg}");
      return 2;
    },
  };

  let explicit_lock = env::var_os("FRAKTOR_LEAN_LOCK_FILE");
  let home = env::var_os("HOME");
  let lock_path = match resolve_lock_file(explicit_lock.as_deref(), home.as_deref()) {
    | Ok(path) => path,
    | Err(msg) => {
      eprintln!("{msg}");
      return 2;
    },
  };

  let github_actions = env::var_os("GITHUB_ACTIONS");
  let lock_held = env::var_os("FRAKTOR_LEAN_LOCK_HELD");
  let (program, prog_args) = (command[0].as_os_str(), &command[1..]);

  #[cfg(unix)]
  {
    if holds_lock(github_actions.as_deref(), lock_held.as_deref(), lock_path.as_os_str()) {
      return unix::exec_bypass(program, prog_args);
    }
    unix::run_locked(&lock_path, Duration::from_secs(grace_secs), program, prog_args)
  }

  #[cfg(not(unix))]
  {
    let _unused = (grace_secs, github_actions, lock_held, program, prog_args);
    eprintln!("build.sh: lean-lock is only supported on Unix platforms");
    2
  }
}

fn holds_lock_subcommand() -> u8 {
  let explicit_lock = env::var_os("FRAKTOR_LEAN_LOCK_FILE");
  let home = env::var_os("HOME");
  let Ok(lock_path) = resolve_lock_file(explicit_lock.as_deref(), home.as_deref()) else {
    return 1;
  };
  let github_actions = env::var_os("GITHUB_ACTIONS");
  let lock_held = env::var_os("FRAKTOR_LEAN_LOCK_HELD");
  if holds_lock(github_actions.as_deref(), lock_held.as_deref(), lock_path.as_os_str()) {
    0
  } else {
    1
  }
}

pub(crate) fn execute(args: &[OsString]) -> ExitCode {
  let code = match args {
    | [cmd] if cmd.as_os_str() == OsStr::new("holds-lock") => holds_lock_subcommand(),
    | [cmd, rest @ ..] if cmd.as_os_str() == OsStr::new("run") => run_subcommand(rest),
    | _ => {
      eprintln!("usage: xtask lean-lock <holds-lock | run -- <command> [args...]>");
      2
    },
  };
  ExitCode::from(code)
}
