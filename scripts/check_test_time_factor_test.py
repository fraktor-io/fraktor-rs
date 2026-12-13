#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the test time factor gate with Rust source fixtures."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECKER = Path(__file__).with_name("check_test_time_factor.py")


class TestTimeFactorGateTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.baseline = self.root / "scripts/test-time-factor-baseline.json"
        self.baseline.parent.mkdir()
        self.baseline.write_text("{}\n", encoding="utf-8")

    def write(self, path: str, source: str) -> None:
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(source, encoding="utf-8")

    def check(self) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("GITHUB_EVENT_NAME", None)
        env.pop("MBT_BASE_SHA", None)
        return subprocess.run(
            [sys.executable, str(CHECKER), "--root", str(self.root)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-C", str(self.root), "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            check=True,
            capture_output=True,
        )

    def test_raw_wall_clock_waits_fail_in_integration_and_unit_tests(self) -> None:
        self.write(
            "crates/actor/tests/nested/waits.rs", "fn waits() {\n  thread::sleep(Duration::from_millis(50));\n}\n"
        )
        self.write(
            "crates/actor/src/probe_test.rs", "fn probe() {\n  probe.expect_no_message(Duration::from_millis(50));\n}\n"
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, f"checker accepted raw waits: {result.stdout} {result.stderr}")
        self.assertIn("crates/actor/tests/nested/waits.rs:2:", result.stderr)
        self.assertIn("sleep", result.stderr)
        self.assertIn("crates/actor/src/probe_test.rs:2:", result.stderr)
        self.assertIn("expect_no_message", result.stderr)
        self.assertIn("TestKitSettings::dilated", result.stderr)

    def test_scaled_waits_zero_virtual_time_and_non_wait_values_pass(self) -> None:
        self.write(
            "crates/actor/tests/waits.rs",
            """
fn waits() {
  thread::sleep(settings.dilated(Duration::from_millis(50)));
  probe.expect_no_message(dilated(settings, Duration::from_millis(50)));
  probe.expect_no_message_within(Duration::ZERO);
  tokio::time::advance(Duration::from_millis(50)).await;
  clock.advance(Duration::from_secs(3));
  timeout(Duration::from_millis(50), |delay| clock.after(delay), pending::<u32>);
  probe.expect_msg_within(Duration::from_secs(1), &expected);
  spec.within(Duration::from_secs(1), |_| (),);
  assert_eq!(configured_value, Timeout::new(Duration::from_secs(1)));
  // thread::sleep(Duration::from_millis(1));
  let example = r#"thread::sleep(Duration::from_millis(1));"#;
}
""",
        )
        self.write("crates/actor/src/production.rs", "fn delay() { thread::sleep(Duration::from_millis(50)); }\n")
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_one_scaled_argument_cannot_hide_an_unscaled_interval(self) -> None:
        self.write(
            "crates/actor/tests/waits.rs",
            """
fn waits() {
  thread::sleep(
    settings.dilated(Duration::from_secs(1)));  // scaled
  probe.await_assert(settings.dilated(Duration::from_secs(1)), /* interval */
    Duration::from_millis(10), || ());
  let outcome = reply.try_await_result(Duration::from_secs(1));
  let deadline = Instant::now() + Duration::from_secs(1);
  let timed = tokio::time::timeout(Duration::from_millis(25), ready::<Result<u8, ()>>(Ok(1))).await;
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr.count("unscaled"), 4, result.stderr)
        self.assertIn("await_assert(Duration::from_millis(10))", result.stderr)
        self.assertIn("try_await_result(Duration::from_secs(1))", result.stderr)
        self.assertIn("deadline(Duration::from_secs(1))", result.stderr)
        self.assertIn("timeout(Duration::from_millis(25))", result.stderr)

    def test_only_an_environment_factor_can_scale_a_duration_via_multiplication(self) -> None:
        self.write(
            "crates/actor/tests/waits.rs",
            """
fn scaled() {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").unwrap().parse().unwrap();
  thread::sleep(Duration::from_millis(50).mul_f64(factor));
}
fn raw() {
  let factor = 1.0;
  thread::sleep(Duration::from_millis(50).mul_f64(factor));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr.count("unscaled"), 1, result.stderr)
        self.assertIn("raw: sleep(Duration::from_millis(50))", result.stderr)

    def test_baseline_does_not_hide_new_waits_in_an_existing_file(self) -> None:
        path = "crates/actor/tests/waits.rs"
        self.baseline.write_text(json.dumps({path: {"waits: sleep(Duration::from_millis(50))": 1}}), encoding="utf-8")
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(50)); }\n")
        self.assertEqual(self.check().returncode, 0)
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(60)); }\n")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn("Duration::from_millis(60)", result.stderr)
        self.assertIn("shrink", result.stderr)

    def test_a_new_baseline_entry_fails_even_when_the_wait_matches(self) -> None:
        self.git("init", "-q", "-b", "main")
        self.git("add", ".")
        self.git("commit", "-qm", "empty baseline")
        path = "crates/actor/tests/waits.rs"
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(50)); }\n")
        self.baseline.write_text(json.dumps({path: {"waits: sleep(Duration::from_millis(50))": 1}}), encoding="utf-8")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"added allowance for {path}", result.stderr)

    def test_migration_prompts_baseline_shrink_and_reintroduction_fails(self) -> None:
        path = "crates/actor/tests/waits.rs"
        raw = "fn waits() { thread::sleep(Duration::from_millis(50)); }\n"
        scaled = "fn waits() { thread::sleep(settings.dilated(Duration::from_millis(50))); }\n"
        self.baseline.write_text(json.dumps({path: {"waits: sleep(Duration::from_millis(50))": 1}}), encoding="utf-8")
        self.write(path, raw)
        self.git("init", "-q", "-b", "main")
        self.git("add", ".")
        self.git("commit", "-qm", "existing wait accounted for")

        self.write(path, scaled)
        migrated = self.check()
        self.assertEqual(migrated.returncode, 0, migrated.stderr)
        self.assertIn("shrink", migrated.stderr)
        self.git("commit", "-qam", "scale the existing wait")

        self.write(path, raw)
        reintroduced = self.check()
        self.assertEqual(reintroduced.returncode, 1, reintroduced.stderr)
        self.assertIn("unscaled waits: sleep(Duration::from_millis(50))", reintroduced.stderr)

    def test_virtual_clock_helper_method_is_not_flagged(self) -> None:
        self.write(
            "crates/actor/tests/circuit_breaker_spec.rs",
            """
struct Breaker {
  scheduler: SteppedScheduler,
}

impl Breaker {
  fn sleep(&self, amount: Duration) {
    self.scheduler.advance_until(self.scheduler.monotonic() + amount);
  }

  fn tick(&self) {
    self.sleep(Duration::from_millis(10));
  }
}

fn short_call_timeout_cb() -> Breaker {
  Breaker { scheduler: SteppedScheduler::new() }
}

fn advance(breaker: &Breaker) {
  breaker.sleep(Duration::from_millis(30));
}

fn advance_arc(breaker: &Arc<Breaker>) {
  breaker.sleep(Duration::from_millis(35));
}
fn breaker() -> Breaker { Breaker { scheduler: SteppedScheduler::new() } }
#[test]
fn sync_closed_throws_timeout_exception_on_call_timeout() {
  let breaker = breaker();
  let _ = breaker.cb().call_with_sync_circuit_breaker(|| {
    breaker.sleep(Duration::from_millis(200));
    Ok::<_, ()>(())
  });
  Breaker::sleep(&breaker, Duration::from_millis(40));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_real_waits_still_fail_alongside_virtual_clock_helper(self) -> None:
        self.write(
            "crates/actor/tests/mixed_waits.rs",
            """
struct Breaker {
  scheduler: SteppedScheduler,
}

impl Breaker {
  fn sleep(&self, amount: Duration) {
    self.scheduler.advance_until(self.scheduler.monotonic() + amount);
  }
}

#[test]
fn mixed() {
  let breaker = Breaker { scheduler: SteppedScheduler::new() };
  breaker.sleep(Duration::from_millis(200));
  std::thread::sleep(Duration::from_millis(50));
  tokio::time::sleep(Duration::from_millis(25));
  rx.recv_timeout(Duration::from_millis(30));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 3, result.stderr)
        self.assertNotIn("Duration::from_millis(200)", result.stderr)
        self.assertIn("sleep(Duration::from_millis(50))", result.stderr)
        self.assertIn("sleep(Duration::from_millis(25))", result.stderr)
        self.assertIn("recv_timeout(Duration::from_millis(30))", result.stderr)

    def test_local_helper_wrapping_wall_clock_or_unknown_receiver_still_fails(self) -> None:
        self.write(
            "crates/actor/tests/wall_clock_wrappers.rs",
            """
struct RealWaiter;
impl RealWaiter {
  fn sleep(&self, amount: Duration) {
    std::thread::sleep(amount);
  }
}

struct TransitiveWaiter;
impl TransitiveWaiter {
  fn pause(&self, amount: Duration) {
    thread::sleep(amount);
  }
  fn sleep(&self, amount: Duration) {
    self.pause(amount);
  }
}

struct BusyWaiter;
impl BusyWaiter {
  fn wait(&self, amount: Duration) {
    let end = Instant::now() + amount;
    while Instant::now() < end {}
  }
}

struct FakeClock;
impl FakeClock {
  fn sleep(&self, _amount: Duration) {}
}

#[test]
fn wrappers() {
  let real = RealWaiter;
  real.sleep(Duration::from_millis(50));
  let transitive = TransitiveWaiter;
  transitive.sleep(Duration::from_millis(60));
  let busy = BusyWaiter;
  busy.wait(Duration::from_millis(70));
  unknown.sleep(Duration::from_millis(80));
  let x = RealWaiter;
  {
    let x = FakeClock;
    x.sleep(Duration::from_millis(10));
  }
  x.sleep(Duration::from_millis(90));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 5, result.stderr)
        self.assertNotIn("Duration::from_millis(10)", result.stderr)
        self.assertIn("sleep(Duration::from_millis(50))", result.stderr)
        self.assertIn("sleep(Duration::from_millis(60))", result.stderr)
        self.assertIn("wait(Duration::from_millis(70))", result.stderr)
        self.assertIn("sleep(Duration::from_millis(80))", result.stderr)
        self.assertIn("sleep(Duration::from_millis(90))", result.stderr)

    def test_local_free_function_virtual_clock_helper_vs_wall_clock_calls(self) -> None:
        self.write(
            "crates/actor/tests/free_virtual.rs",
            """
fn wait(amount: Duration) {
  advance_virtual_clock(amount);
}

#[test]
fn free_and_method() {
  wait(Duration::from_millis(10));
  signal.wait(Duration::from_millis(20));
}
""",
        )
        self.write(
            "crates/actor/tests/free_real.rs",
            """
fn sleep(amount: Duration) {
  std::thread::sleep(amount);
}

#[test]
fn free_wrapper() {
  sleep(Duration::from_millis(30));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 2, result.stderr)
        self.assertNotIn("Duration::from_millis(10)", result.stderr)
        self.assertIn("wait(Duration::from_millis(20))", result.stderr)
        self.assertIn("sleep(Duration::from_millis(30))", result.stderr)

    def test_shadowing_patterns_and_aliased_waits_still_fail(self) -> None:
        self.write(
            "crates/actor/tests/shadowing.rs",
            """
use std::thread::sleep as real_pause;
struct FakeClock;
impl FakeClock { fn sleep(&self, _d: Duration) {} }
struct AliasedWaiter;
impl AliasedWaiter { fn sleep(&self, d: Duration) { real_pause(d); } }
fn wait(_d: Duration) { advance_clock(); }
#[test]
fn cases(items: Vec<RealWaiter>, opt: Option<RealWaiter>) {
  let x = FakeClock;
  let x = unknown_waiter();
  x.sleep(Duration::from_millis(11));
  let y = FakeClock;
  for y in items { y.sleep(Duration::from_millis(12)); }
  if let Some(y) = opt { y.sleep(Duration::from_millis(13)); }
  let _ = |y| { y.sleep(Duration::from_millis(14)); };
  match opt { Some(y) => y.sleep(Duration::from_millis(15)), None => {} }
  let wait = |d| std::thread::sleep(d);
  wait(Duration::from_millis(16));
  let a = AliasedWaiter;
  a.sleep(Duration::from_millis(17));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 7, result.stderr)
        for ms in (11, 12, 13, 14, 15, 16, 17):
            self.assertIn(f"Duration::from_millis({ms})", result.stderr)

    def test_module_boundaries_and_qualified_types_do_not_leak_helpers(self) -> None:
        self.write(
            "crates/actor/tests/modules.rs",
            """
struct Clock;
impl Clock { fn sleep(&self, _d: Duration) {} }
fn wait(_d: Duration) { advance_clock(); }
#[test]
fn qualified_external_type(ext: external::Clock) {
  let c = Clock;
  c.sleep(Duration::from_millis(10));
  ext.sleep(Duration::from_millis(21));
  let e = external::Clock::new();
  e.sleep(Duration::from_millis(22));
}
mod child {
  use other::wait;
  #[test]
  fn child_wait(c: Clock) {
    wait(Duration::from_millis(23));
    c.sleep(Duration::from_millis(24));
  }
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 4, result.stderr)
        self.assertNotIn("Duration::from_millis(10)", result.stderr)
        for ms in (21, 22, 23, 24):
            self.assertIn(f"Duration::from_millis({ms})", result.stderr)

    def test_in_scope_use_and_function_value_aliases_still_fail(self) -> None:
        self.write(
            "crates/actor/tests/use_and_fn_val.rs",
            """
fn sleep(_d: Duration) {}
fn indirect_sleep(amount: Duration) {
  let delay = std::thread::sleep;
  delay(amount);
}
#[test]
fn in_scope_use() {
  use std::thread::sleep;
  sleep(Duration::from_millis(31));
}
#[test]
fn fn_value_wrapper() {
  indirect_sleep(Duration::from_millis(32));
}
""",
        )
        self.write(
            "crates/actor/tests/fn_val_named.rs",
            """
fn sleep(amount: Duration) {
  let delay = std::thread::sleep;
  delay(amount);
}
#[test]
fn fn_value_same_name() {
  sleep(Duration::from_millis(33));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 2, result.stderr)
        self.assertIn("Duration::from_millis(31)", result.stderr)
        self.assertIn("Duration::from_millis(33)", result.stderr)

    def test_inherent_clone_inner_factory_and_tuple_match_shadowing_still_fail(self) -> None:
        self.write(
            "crates/actor/tests/inner_and_tuple.rs",
            """
struct FakeClock;
impl FakeClock {
  fn clone(&self) -> std::sync::mpsc::Receiver<()> { todo!() }
  fn recv_timeout(&self, _d: Duration) {}
}
fn make() -> FakeClock { FakeClock }
#[test]
fn edge_cases(pair: Option<(std::sync::mpsc::Receiver<()>, u8)>, rx: std::sync::mpsc::Receiver<()>, pick: Option<std::sync::mpsc::Receiver<()>>, ready: bool) {
  fn make() -> std::sync::mpsc::Receiver<()> { todo!() }
  let c = make();
  c.recv_timeout(Duration::from_millis(41));
  let f = FakeClock;
  f.recv_timeout(Duration::from_millis(10));
  f.clone().recv_timeout(Duration::from_millis(42));
  let y = FakeClock;
  match pair { Some((y, _)) => y.recv_timeout(Duration::from_millis(43)), None => {} }
  let make = || rx;
  let d = make();
  d.recv_timeout(Duration::from_millis(44));
  match pick { None => if ready { () } else { () } Some(y) => { y.recv_timeout(Duration::from_millis(45)); } }
  match pick { Some(y) if { ready } && ready => { y.recv_timeout(Duration::from_millis(46)); } _ => {} }
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 6, result.stderr)
        self.assertNotIn("Duration::from_millis(10)", result.stderr)
        for ms in (41, 42, 43, 44, 45, 46):
            self.assertIn(f"Duration::from_millis({ms})", result.stderr)

    def test_unparsable_file_keeps_local_helper_calls_as_violations(self) -> None:
        self.write(
            "crates/actor/tests/broken.rs",
            """
fn sleep(_amount: Duration) {}

#[test]
fn broken() {
  sleep(Duration::from_millis(10));
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("sleep(Duration::from_millis(10))", result.stderr)

    def test_helper_build_failure_fails_the_gate(self) -> None:
        self.write(
            "crates/actor/tests/virtual.rs",
            """
fn sleep(_amount: Duration) {}

#[test]
fn virtual_sleep() {
  sleep(Duration::from_millis(10));
}
""",
        )
        fake_bin = self.root / "fake-bin"
        fake_bin.mkdir()
        cargo = fake_bin / "cargo"
        cargo.write_text("#!/bin/sh\necho broken toolchain >&2\nexit 1\n", encoding="utf-8")
        cargo.chmod(0o755)
        env = os.environ.copy()
        env.pop("GITHUB_EVENT_NAME", None)
        env.pop("MBT_BASE_SHA", None)
        env["PATH"] = f"{fake_bin}{os.pathsep}{env['PATH']}"
        result = subprocess.run(
            [sys.executable, str(CHECKER), "--root", str(self.root)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("time_factor_helpers build failed", result.stderr)


if __name__ == "__main__":
    unittest.main()
