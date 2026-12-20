// SPDX-License-Identifier: Apache-2.0
use std::{path::PathBuf, time::Duration};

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
  assert_eq!(cancel_action(Duration::from_millis(500), grace), CancelAction::Wait(Duration::from_millis(1500)));
  assert_eq!(cancel_action(Duration::from_secs(2), grace), CancelAction::SendSigkill(Duration::from_secs(10)));
  assert_eq!(cancel_action(Duration::from_secs(5), grace), CancelAction::SendSigkill(Duration::from_secs(7)));
  assert_eq!(cancel_action(Duration::from_secs(12), grace), CancelAction::ForceRelease);
  assert_eq!(cancel_action(Duration::from_secs(20), grace), CancelAction::ForceRelease);
}

#[test]
fn parse_cancel_seconds_validates_whole_numbers() {
  assert_eq!(parse_cancel_seconds(None), Ok(DEFAULT_CANCEL_SECONDS));
  assert_eq!(parse_cancel_seconds(Some("")), Ok(DEFAULT_CANCEL_SECONDS));
  assert_eq!(parse_cancel_seconds(Some("0")), Ok(0));
  assert_eq!(parse_cancel_seconds(Some("45")), Ok(45));
  for invalid in ["30s", "-1", " 5", "1.5", "abc"] {
    let err = parse_cancel_seconds(Some(invalid)).unwrap_err();
    assert!(err.contains("FRAKTOR_LEAN_CANCEL_SECONDS"), "{invalid}: {err}");
  }
}

#[test]
fn resolve_lock_file_prefers_explicit_env_then_home_cache() {
  assert_eq!(resolve_lock_file(Some("/tmp/custom.lock"), Some("/home/u")), Ok(PathBuf::from("/tmp/custom.lock")));
  assert_eq!(resolve_lock_file(None, Some("/home/u")), Ok(PathBuf::from("/home/u/.cache/lean/lean.lock")));
  assert_eq!(resolve_lock_file(Some(""), Some("/home/u")), Ok(PathBuf::from("/home/u/.cache/lean/lean.lock")));
  assert!(resolve_lock_file(None, None).is_err());
}

#[test]
fn holds_lock_checks_github_actions_and_exact_lock_path() {
  assert!(holds_lock(Some("true"), None, "/tmp/lean.lock"));
  assert!(!holds_lock(Some("false"), None, "/tmp/lean.lock"));
  assert!(holds_lock(None, Some("/tmp/lean.lock"), "/tmp/lean.lock"));
  assert!(!holds_lock(None, Some("/tmp/other.lock"), "/tmp/lean.lock"));
  assert!(!holds_lock(None, None, "/tmp/lean.lock"));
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
