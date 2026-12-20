// SPDX-License-Identifier: Apache-2.0
//! Pure locking, cancellation, exit-code, and bounded exponential backoff policy for `lean-lock`.

use std::{path::PathBuf, time::Duration};

pub(crate) const DEFAULT_CANCEL_SECONDS: u64 = 30;
pub(crate) const POST_KILL_SECONDS: u64 = 10;
pub(crate) const POLL_MIN: Duration = Duration::from_millis(10);
pub(crate) const POLL_MAX: Duration = Duration::from_millis(250);

/// Bounded exponential backoff timer that caps each delay to an optional remaining deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Backoff {
  current: Duration,
  min:     Duration,
  max:     Duration,
}

impl Backoff {
  pub(crate) const fn new(min: Duration, max: Duration) -> Self {
    Self { current: min, min, max }
  }

  pub(crate) fn reset(&mut self) {
    self.current = self.min;
  }

  /// Returns the next sleep duration (capped to `remaining` when given) and doubles the step up to
  /// `max`.
  pub(crate) fn next_delay(&mut self, remaining: Option<Duration>) -> Duration {
    let raw = self.current.min(self.max);
    let delay = match remaining {
      | Some(rem) => raw.min(rem),
      | None => raw,
    };
    self.current = raw.saturating_mul(2).min(self.max);
    delay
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

pub(crate) fn cancel_action(elapsed: Duration, grace: Duration) -> CancelAction {
  let post_kill = grace.saturating_add(Duration::from_secs(POST_KILL_SECONDS));
  if elapsed >= post_kill {
    return CancelAction::ForceRelease;
  }
  if elapsed >= grace {
    return CancelAction::SendSigkill(post_kill.saturating_sub(elapsed));
  }
  CancelAction::Wait(grace.saturating_sub(elapsed))
}

pub(crate) fn parse_cancel_seconds(raw: Option<&str>) -> Result<u64, String> {
  match raw {
    | None | Some("") => Ok(DEFAULT_CANCEL_SECONDS),
    | Some(text) => {
      if !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '{text}'"));
      }
      text
        .parse::<u64>()
        .map_err(|_| format!("build.sh: FRAKTOR_LEAN_CANCEL_SECONDS must be a whole number of seconds, not '{text}'"))
    },
  }
}

pub(crate) fn resolve_lock_file(explicit: Option<&str>, home: Option<&str>) -> Result<PathBuf, String> {
  if let Some(path) = explicit.filter(|s| !s.is_empty()) {
    return Ok(PathBuf::from(path));
  }
  if let Some(dir) = home.filter(|s| !s.is_empty()) {
    return Ok(PathBuf::from(dir).join(".cache").join("lean").join("lean.lock"));
  }
  Err("build.sh: neither FRAKTOR_LEAN_LOCK_FILE nor HOME is set".to_owned())
}

pub(crate) fn holds_lock(github_actions: Option<&str>, lock_held: Option<&str>, lock_file: &str) -> bool {
  github_actions == Some("true") || lock_held == Some(lock_file)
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
