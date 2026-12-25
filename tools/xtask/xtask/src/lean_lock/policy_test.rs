// SPDX-License-Identifier: Apache-2.0
use std::{ffi::OsStr, path::PathBuf, time::Duration};

use super::{
  cancel_action, exit_code_from_wait, holds_lock, parse_cancel_seconds, ps_group_running, resolve_lock_file,
  signal_exit_code, Backoff, CancelAction, DEFAULT_CANCEL_SECONDS, POLL_MAX, POLL_MIN,
};

#[test]
fn backoff_doubles_from_min_to_max_and_resets() {
  let mut backoff = Backoff::new(POLL_MIN, POLL_MAX);
  let steps: Vec<Duration> = (0..7).map(|_| backoff.next_delay(None)).collect();
  assert_eq!(steps, vec![
    Duration::from_millis(10),
    Duration::from_millis(20),
    Duration::from_millis(40),
    Duration::from_millis(80),
    Duration::from_millis(160),
    Duration::from_millis(250),
    Duration::from_millis(250),
  ]);
  backoff.reset();
  assert_eq!(backoff.next_delay(None), Duration::from_millis(10));
}

fn is_bounded_exponential_backoff(steps: &[Duration], min: Duration, max: Duration) -> bool {
  if steps.len() < 2 || steps[0] != min {
    return false;
  }
  let mut saw_growth = false;
  for pair in steps.windows(2) {
    let (prev, next) = (pair[0], pair[1]);
    if prev > max || next > max {
      return false;
    }
    if prev < max {
      if next <= prev {
        return false;
      }
      saw_growth = true;
    } else if next != max {
      return false;
    }
  }
  saw_growth && steps.last() == Some(&max)
}

#[test]
fn backoff_sequence_rejects_constant_non_growing_and_unbounded_delays() {
  let mut backoff = Backoff::new(POLL_MIN, POLL_MAX);
  let actual: Vec<Duration> = (0..7).map(|_| backoff.next_delay(None)).collect();
  assert!(is_bounded_exponential_backoff(&actual, POLL_MIN, POLL_MAX));

  let ms = |values: &[u64]| values.iter().copied().map(Duration::from_millis).collect::<Vec<_>>();
  assert!(!is_bounded_exponential_backoff(&ms(&[10, 10, 10, 10, 10, 10, 10]), POLL_MIN, POLL_MAX));
  assert!(!is_bounded_exponential_backoff(&ms(&[250, 250, 250, 250, 250, 250, 250]), POLL_MIN, POLL_MAX));
  assert!(!is_bounded_exponential_backoff(&ms(&[10, 20, 20, 40, 80, 160, 250]), POLL_MIN, POLL_MAX));
  assert!(!is_bounded_exponential_backoff(&ms(&[10, 20, 40, 80, 160, 320, 640]), POLL_MIN, POLL_MAX));
}

#[test]
fn backoff_caps_delay_to_remaining_deadline() {
  let mut backoff = Backoff::new(POLL_MIN, POLL_MAX);
  assert_eq!(backoff.next_delay(Some(Duration::from_millis(5))), Duration::from_millis(5));
  assert_eq!(backoff.next_delay(Some(Duration::from_millis(15))), Duration::from_millis(15));
  assert_eq!(backoff.next_delay(Some(Duration::ZERO)), Duration::ZERO);
}

#[test]
fn cancel_action_transitions_from_wait_to_sigkill_to_force_release() {
  let grace = Duration::from_secs(2);
  assert_eq!(cancel_action(Duration::from_millis(500), grace, None), CancelAction::Wait(Duration::from_millis(1500)));
  assert_eq!(cancel_action(Duration::from_secs(2), grace, None), CancelAction::SendSigkill(Duration::from_secs(10)));
  // Even if elapsed far exceeds grace + 10s, SIGKILL must be sent before ForceRelease can trigger.
  assert_eq!(cancel_action(Duration::from_secs(60), grace, None), CancelAction::SendSigkill(Duration::from_secs(10)));
  assert_eq!(
    cancel_action(Duration::from_secs(5), grace, Some(Duration::from_secs(3))),
    CancelAction::SendSigkill(Duration::from_secs(7))
  );
  assert_eq!(cancel_action(Duration::from_secs(12), grace, Some(Duration::from_secs(10))), CancelAction::ForceRelease);
  assert_eq!(cancel_action(Duration::from_secs(20), grace, Some(Duration::from_secs(15))), CancelAction::ForceRelease);
}

#[test]
fn parse_cancel_seconds_validates_whole_numbers() {
  assert_eq!(parse_cancel_seconds(None), Ok(DEFAULT_CANCEL_SECONDS));
  assert_eq!(parse_cancel_seconds(Some(OsStr::new(""))), Ok(DEFAULT_CANCEL_SECONDS));
  assert_eq!(parse_cancel_seconds(Some(OsStr::new("0"))), Ok(0));
  assert_eq!(parse_cancel_seconds(Some(OsStr::new("45"))), Ok(45));
  for invalid in ["30s", "-1", " 5", "1.5", "abc"] {
    let err = parse_cancel_seconds(Some(OsStr::new(invalid))).unwrap_err();
    assert!(err.contains("FRAKTOR_LEAN_CANCEL_SECONDS"), "{invalid}: {err}");
  }
}

#[test]
fn resolve_lock_file_prefers_explicit_env_and_normalizes_home_slashes() {
  let custom = OsStr::new("/tmp/custom.lock");
  let fixture_home = OsStr::new("/var/tmp/fixture-home");
  let fixture_home_slash = OsStr::new("/var/tmp/fixture-home/");
  let fixture_home_multi = OsStr::new("/var/tmp/fixture-home///");
  let expected = PathBuf::from("/var/tmp/fixture-home/.cache/lean/lean.lock");

  assert_eq!(resolve_lock_file(Some(custom), Some(fixture_home)), Ok(PathBuf::from("/tmp/custom.lock")));
  assert_eq!(resolve_lock_file(None, Some(fixture_home)), Ok(expected.clone()));
  assert_eq!(resolve_lock_file(Some(OsStr::new("")), Some(fixture_home)), Ok(expected.clone()));
  assert_eq!(resolve_lock_file(None, Some(fixture_home_slash)), Ok(expected.clone()));
  assert_eq!(resolve_lock_file(None, Some(fixture_home_multi)), Ok(expected));
  assert_eq!(resolve_lock_file(None, Some(OsStr::new("/"))), Ok(PathBuf::from("/.cache/lean/lean.lock")));
  assert!(resolve_lock_file(None, None).is_err());
}

#[test]
fn holds_lock_checks_github_actions_and_exact_lock_path() {
  let lock = OsStr::new("/tmp/lean.lock");
  assert!(holds_lock(Some(OsStr::new("true")), None, lock));
  assert!(!holds_lock(Some(OsStr::new("false")), None, lock));
  assert!(holds_lock(None, Some(lock), lock));
  assert!(!holds_lock(None, Some(OsStr::new("/tmp/other.lock")), lock));
  assert!(!holds_lock(None, None, lock));
}

#[test]
fn ps_group_running_ignores_zombies_and_other_groups() {
  let ps_out = "  1234 S+\n  1234 Z\n  5678 Z+\n  9999 R\n";
  assert!(ps_group_running(ps_out, 1234));
  assert!(!ps_group_running(ps_out, 5678));
  assert!(ps_group_running(ps_out, 9999));
  assert!(!ps_group_running(ps_out, 4242));
}

#[test]
fn exit_code_mapping_matches_shell_signal_convention() {
  assert_eq!(exit_code_from_wait(Some(0), None), 0);
  assert_eq!(exit_code_from_wait(Some(3), None), 3);
  assert_eq!(exit_code_from_wait(None, Some(15)), 143);
  assert_eq!(exit_code_from_wait(None, Some(9)), 137);
  assert_eq!(signal_exit_code(2), 130);
}
