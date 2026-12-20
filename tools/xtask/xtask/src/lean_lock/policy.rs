// SPDX-License-Identifier: Apache-2.0
//! Pure locking, cancellation, exit-code, and bounded exponential backoff policy for `lean-lock`.

use std::{
  ffi::{OsStr, OsString},
  path::PathBuf,
  time::Duration,
};

use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};

pub(crate) const DEFAULT_CANCEL_SECONDS: u64 = 30;
pub(crate) const POST_KILL_SECONDS: u64 = 10;
pub(crate) const POLL_MIN: Duration = Duration::from_millis(10);
pub(crate) const POLL_MAX: Duration = Duration::from_millis(250);

const fn duration_to_ms(duration: Duration) -> u64 {
  let ms = duration.as_millis();
  if ms > u64::MAX as u128 {
    u64::MAX
  } else {
    ms as u64
  }
}

/// Bounded exponential backoff timer that caps each delay to an optional remaining deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Backoff {
  schedule: BackoffSchedule,
  max_ms: u64,
}

impl Backoff {
  pub(crate) const fn new(min: Duration, max: Duration) -> Self {
    let min_ms = duration_to_ms(min);
    let max_ms = duration_to_ms(max);
    Self { schedule: BackoffSchedule::new(BackoffPolicy::unbounded(min_ms, max_ms, 2)), max_ms }
  }

  pub(crate) fn reset(&mut self) {
    self.schedule.reset();
  }

  /// Returns the next sleep duration (capped to `remaining` when given) and doubles the step up to
  /// `max`.
  pub(crate) fn next_delay(&mut self, remaining: Option<Duration>) -> Duration {
    let raw = Duration::from_millis(self.schedule.next_delay_ms(None).unwrap_or(self.max_ms));
    match remaining {
      | Some(rem) => raw.min(rem),
      | None => raw,
    }
  }
}

/// Decision for a cancelled child process group given the elapsed time since the first signal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CancelAction {
  /// Still inside the grace period; value is the remaining time before `SIGKILL`.
  Wait(Duration),
  /// Grace period expired; send `SIGKILL` and wait at most the returned remaining time before force
  /// release.
  SendSigkill(Duration),
  /// Post-`SIGKILL` timeout expired; warn and release the lock.
  ForceRelease,
}

pub(crate) fn cancel_action(elapsed: Duration, grace: Duration, since_sigkill: Option<Duration>) -> CancelAction {
  let post_kill = Duration::from_secs(POST_KILL_SECONDS);
  if let Some(after_kill) = since_sigkill {
    if after_kill >= post_kill {
      return CancelAction::ForceRelease;
    }
    return CancelAction::SendSigkill(post_kill.saturating_sub(after_kill));
  }
  if elapsed >= grace {
    return CancelAction::SendSigkill(post_kill);
  }
  CancelAction::Wait(grace.saturating_sub(elapsed))
}

pub(crate) fn parse_cancel_seconds(raw: Option<&OsStr>) -> Result<u64, String> {
  let Some(value) = raw else {
    return Ok(DEFAULT_CANCEL_SECONDS);
  };
  let Some(text) = value.to_str() else {
    return Err(format!(
      "build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '{}'",
      value.to_string_lossy()
    ));
  };
  if text.is_empty() {
    return Ok(DEFAULT_CANCEL_SECONDS);
  }
  if !text.bytes().all(|b| b.is_ascii_digit()) {
    return Err(format!("build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '{text}'"));
  }
  text
    .parse::<u64>()
    .map_err(|_| format!("build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '{text}'"))
}

#[cfg(unix)]
fn trim_trailing_slashes(home: &OsStr) -> OsString {
  use std::os::unix::ffi::OsStrExt;
  let mut bytes = home.as_bytes();
  while let Some(stripped) = bytes.strip_suffix(b"/") {
    bytes = stripped;
  }
  OsStr::from_bytes(bytes).to_os_string()
}

#[cfg(not(unix))]
fn trim_trailing_slashes(home: &OsStr) -> OsString {
  match home.to_str() {
    | Some(s) => OsString::from(s.trim_end_matches('/')),
    | None => home.to_os_string(),
  }
}

/// Resolves the lock file path, normalizing trailing slashes on `$HOME` to match `build.sh`.
pub(crate) fn resolve_lock_file(explicit: Option<&OsStr>, home: Option<&OsStr>) -> Result<PathBuf, String> {
  if let Some(path) = explicit.filter(|s| !s.is_empty()) {
    return Ok(PathBuf::from(path));
  }
  if let Some(dir) = home.filter(|s| !s.is_empty()) {
    let mut joined = trim_trailing_slashes(dir);
    joined.push("/.cache/lean/lean.lock");
    return Ok(PathBuf::from(joined));
  }
  Err("build.sh: neither FRAKTOR_LEAN_LOCK_FILE nor HOME is set".to_owned())
}

pub(crate) fn holds_lock(github_actions: Option<&OsStr>, lock_held: Option<&OsStr>, lock_file: &OsStr) -> bool {
  github_actions == Some(OsStr::new("true")) || lock_held == Some(lock_file)
}

/// Returns `true` when `ps -A -o pgid=,stat=` output lists a non-zombie process in `pgid`.
pub(crate) fn ps_group_running(stdout: &str, pgid: i32) -> bool {
  let target = pgid.to_string();
  stdout.lines().any(|line| {
    let mut cols = line.split_whitespace();
    match (cols.next(), cols.next(), cols.next()) {
      | (Some(col_pgid), Some(stat), None) => col_pgid == target && !stat.starts_with('Z'),
      | _ => false,
    }
  })
}

pub(crate) fn signal_exit_code(signal: i32) -> u8 {
  let sig = u8::try_from(signal).unwrap_or(0);
  128u8.saturating_add(sig)
}

pub(crate) fn exit_code_from_wait(code: Option<i32>, signal: Option<i32>) -> u8 {
  if let Some(exit) = code {
    return u8::try_from(exit.rem_euclid(256)).unwrap_or(1);
  }
  if let Some(sig) = signal {
    return signal_exit_code(sig);
  }
  1
}

#[cfg(test)]
#[path = "policy_test.rs"]
mod tests;
