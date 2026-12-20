// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-lock`: machine-wide Lean lock, process-group isolation, and signal forwarding
//! (#2079, #1697, #632).

use std::{env, process::ExitCode, time::Duration};

mod policy;
#[cfg(unix)]
mod unix;

use policy::{holds_lock, parse_cancel_seconds, resolve_lock_file};

fn env_opt(name: &str) -> Option<String> {
  env::var(name).ok()
}

fn run_subcommand(args: &[String]) -> u8 {
  let command = match args {
    | [sep, rest @ ..] if sep == "--" && !rest.is_empty() => rest,
    | rest if !rest.is_empty() && rest[0] != "--" => rest,
    | _ => {
      eprintln!("usage: xtask lean-lock <holds-lock | run -- <command> [args...]>");
      return 2;
    },
  };

  let cancel_raw = env_opt("FRAKTOR_LEAN_CANCEL_SECONDS");
  let grace_secs = match parse_cancel_seconds(cancel_raw.as_deref()) {
    | Ok(secs) => secs,
    | Err(msg) => {
      eprintln!("{msg}");
      return 2;
    },
  };

  let explicit_lock = env_opt("FRAKTOR_LEAN_LOCK_FILE");
  let home = env_opt("HOME");
  let lock_path = match resolve_lock_file(explicit_lock.as_deref(), home.as_deref()) {
    | Ok(path) => path,
    | Err(msg) => {
      eprintln!("{msg}");
      return 2;
    },
  };

  let github_actions = env_opt("GITHUB_ACTIONS");
  let lock_held = env_opt("FRAKTOR_LEAN_LOCK_HELD");
  let lock_str = lock_path.to_string_lossy();
  let (program, prog_args) = (&command[0], &command[1..]);

  #[cfg(unix)]
  {
    if holds_lock(github_actions.as_deref(), lock_held.as_deref(), &lock_str) {
      return unix::exec_bypass(program, prog_args);
    }
    unix::run_locked(&lock_path, Duration::from_secs(grace_secs), program, prog_args)
  }

  #[cfg(not(unix))]
  {
    let _unused = (grace_secs, github_actions, lock_held, lock_str, program, prog_args);
    eprintln!("build.sh: lean-lock is only supported on Unix platforms");
    2
  }
}

fn holds_lock_subcommand() -> u8 {
  let explicit_lock = env_opt("FRAKTOR_LEAN_LOCK_FILE");
  let home = env_opt("HOME");
  let Ok(lock_path) = resolve_lock_file(explicit_lock.as_deref(), home.as_deref()) else {
    return 1;
  };
  let github_actions = env_opt("GITHUB_ACTIONS");
  let lock_held = env_opt("FRAKTOR_LEAN_LOCK_HELD");
  if holds_lock(github_actions.as_deref(), lock_held.as_deref(), &lock_path.to_string_lossy()) {
    0
  } else {
    1
  }
}

pub(crate) fn execute(args: &[String]) -> ExitCode {
  let code = match args {
    | [cmd] if cmd == "holds-lock" => holds_lock_subcommand(),
    | [cmd, rest @ ..] if cmd == "run" => run_subcommand(rest),
    | _ => {
      eprintln!("usage: xtask lean-lock <holds-lock | run -- <command> [args...]>");
      2
    },
  };
  ExitCode::from(code)
}
