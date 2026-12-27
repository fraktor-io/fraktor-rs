// SPDX-License-Identifier: Apache-2.0

//! Deterministic behavioral tests for the `classic_mini_rate_limiter` example.

use std::{path::PathBuf, process::Command};

use fraktor_examples::verify_output;

fn run_rate_limiter_example() -> String {
  let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
  let workspace_root = manifest_dir.parent().expect("examples crate sits under workspace root").to_path_buf();
  let output = Command::new(env!("CARGO"))
    .current_dir(&workspace_root)
    .args(["run", "--quiet", "--locked", "-p", "fraktor-examples", "--example", "classic_mini_rate_limiter"])
    .output()
    .unwrap_or_else(|err| panic!("failed to execute classic_mini_rate_limiter: {err}"));

  assert!(
    output.status.success(),
    "classic_mini_rate_limiter exited with {}\nstderr:\n{}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );
  String::from_utf8(output.stdout).expect("classic_mini_rate_limiter emitted non-utf8 stdout")
}

#[test]
fn example_run_is_deterministic_across_repeated_executions() {
  let first = run_rate_limiter_example();
  let second = run_rate_limiter_example();
  assert_eq!(first, second, "example stdout must be identical across repeated runs");

  let expected = include_str!("../expected/actor/classic/classic_mini_rate_limiter.out");
  verify_output("classic_mini_rate_limiter", &first, expected).unwrap_or_else(|err| panic!("{err}"));
}

#[test]
fn example_covers_burst_queue_replenish_cap_and_stop_rejection() {
  let output = run_rate_limiter_example();
  let lines: Vec<&str> = output.lines().collect();

  assert!(lines.contains(&"req-1: granted (MayPass)"), "burst req-1 should pass: {output}");
  assert!(lines.contains(&"req-2: granted (MayPass)"), "burst req-2 should pass: {output}");
  assert!(lines.contains(&"req-3: waiting"), "closed req-3 should queue: {output}");
  assert!(lines.contains(&"req-4: waiting"), "closed req-4 should queue: {output}");
  assert!(
    lines.contains(&"req-5: rejected (rate limit wait queue is full)"),
    "overflow req-5 should be rejected: {output}"
  );
  assert!(
    lines.contains(&"after +100ms -> req-3: granted (MayPass), req-4: waiting"),
    "first replenish tick should release req-3 in FIFO order: {output}"
  );
  assert!(
    lines.contains(&"after +200ms -> req-4: granted (MayPass)"),
    "second replenish tick should release req-4: {output}"
  );
  assert!(
    lines.contains(&"after +500ms (capped at 2 tokens) -> req-6: granted (MayPass), req-7: granted (MayPass)"),
    "replenishment should cap at max_available_tokens and re-open: {output}"
  );
  assert!(
    lines.contains(&"req-8 after stop: rejected (limiter stopped)"),
    "stopping limiter should reject queued req-8: {output}"
  );
}
