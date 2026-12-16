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

    def test_non_mapping_baseline_reports_a_configuration_error(self) -> None:
        self.baseline.write_text("[]", encoding="utf-8")
        result = self.check()
        self.assertEqual(result.returncode, 2)
        self.assertEqual(
            result.stderr, "scripts/test-time-factor-baseline.json: expected a mapping of test paths to wait counts\n"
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

    def test_manual_time_advance_passes_and_the_probe_wait_still_fails(self) -> None:
        self.write(
            "crates/actor/tests/manual_time.rs",
            """
use fraktor_testkit_typed::ManualTime;
fn manual() {
  let manual_time = ManualTime::from_system(kit.system());
  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);
}
fn expect_no_message_for(duration: Duration, probe: &TestProbe<String>) {
  probe.expect_no_message_within(duration);
}
fn field() {
  let manual_time = ManualTime::from_system(kit.system());
  other.manual_time.expect_no_message_for(Duration::from_millis(9), &probe);
}
fn outside(manual_time: &OtherClock) {
  { let manual_time = ManualTime::from_system(kit.system()); }
  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);
}
fn unknown(manual_time: &OtherClock) {
  manual_time.expect_no_message_for(Duration::from_millis(9), &probe);
}
fn forwarded() {
  expect_no_message_for(Duration::from_millis(9), &probe);
}
fn probe_wait() {
  probe.expect_no_message_for(Duration::from_millis(9));
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr.count("unscaled"), 5, result.stderr)
        self.assertIn("field: expect_no_message_for(Duration::from_millis(9))", result.stderr)
        self.assertIn("outside: expect_no_message_for(Duration::from_millis(9))", result.stderr)
        self.assertIn("unknown: expect_no_message_for(Duration::from_millis(9))", result.stderr)
        self.assertIn("forwarded: expect_no_message_for(Duration::from_millis(9))", result.stderr)
        self.assertIn("probe_wait: expect_no_message_for(Duration::from_millis(9))", result.stderr)

    def test_manual_clock_binding_survives_finished_scopes_without_local_wait_definitions(self) -> None:
        from check_test_time_factor import scan, scan_repository

        for inner in (
            "if let Some(clock) = next { use_it(clock); } work();",
            "let f = |clock: OtherClock| clock.read();",
        ):
            with self.subTest(inner=inner):
                source = f"""
use fraktor_testkit_typed::ManualTime;
fn check() {{
  let clock = ManualTime::from_system(kit.system());
  {inner}
  clock.expect_no_message_for(Duration::from_millis(9), &probe);
}}
"""
                self.write("crates/actor/tests/outer.rs", source)
                self.assertEqual((scan(source), scan_repository(self.root)), ([], {}))

    def test_raw_and_plain_clock_names_share_one_binding(self) -> None:
        from check_test_time_factor import scan, scan_repository

        path = "crates/actor/tests/clock.rs"
        for outer, inner in (("clock", "r#clock"), ("r#clock", "clock")):
            with self.subTest(outer=outer):
                source = f"""
use fraktor_testkit_typed::ManualTime;
fn check() {{
  let {outer} = ManualTime::from_system(kit.system());
  with_probe(|probe| {{ {inner}.expect_no_message_for(Duration::from_millis(9), probe); }});
  {{
    let {inner} = other;
    {outer}.expect_no_message_for(Duration::from_millis(9), &probe);
  }}
  {inner}.expect_no_message_for(Duration::from_millis(9), &probe);
}}
"""
                self.write(path, source)
                direct = scan(source)
                self.assertEqual(scan_repository(self.root).get(path, []), direct)
                self.assertEqual([site.line for site in direct], [8])

    def test_manual_clock_shadowing_and_restoration(self) -> None:
        wait = "clock.expect_no_message_for(Duration::from_millis(9), &probe);"
        for shadow in (
            "let check = |clock: OtherClock| { WAIT };",
            "for clock in clocks { WAIT }",
            "{ let (clock, _) = clocks; WAIT }",
            "{ let Clocks { clock } = clocks; WAIT }",
            "if let Some(clock) = maybe_real_clock { WAIT }",
            "if let Some(Clocks { clock }) = next { WAIT }",
            "for Clocks { clock } in clocks { WAIT }",
            "if let Some(clock) = take({val}) { WAIT }",
            "let check = |Clocks { clock }: Clocks| { WAIT };",
            "match pair { Clocks { clock } => { WAIT } }",
            "{ let clock = probe; WAIT }",
        ):
            with self.subTest(shadow=shadow):
                self.write(
                    "crates/actor/tests/shadow.rs",
                    f"""
use fraktor_testkit_typed::ManualTime;
fn check() {{
  let clock = ManualTime::from_system(kit.system());
  {wait}
  {shadow.replace("WAIT", wait)}
  {wait}
}}
""",
                )
                result = self.check()
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(result.stderr.count("unscaled"), 1, result.stderr)
                self.assertIn("shadow.rs:6:", result.stderr)

    def test_only_a_direct_manual_clock_initializer_exempts_a_captured_receiver(self) -> None:
        self.write(
            "crates/actor/tests/capture.rs",
            """
use fraktor_testkit_typed::ManualTime;
fn capture() {
  let clock = ManualTime::from_system(kit.system());
  with_probe(|probe| { clock.expect_no_message_for(Duration::from_millis(9), probe); });
}
fn converted() {
  let clock = ManualTime::from_system(kit.system()).into_other();
  clock.expect_no_message_for(Duration::from_millis(9), &probe);
}
""",
        )
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stderr.count("unscaled"), 1, result.stderr)
        self.assertIn("converted: expect_no_message_for(Duration::from_millis(9))", result.stderr)

    def test_manual_clock_requires_an_unambiguous_testkit_import(self) -> None:
        from check_test_time_factor import scan, scan_repository

        path = "crates/actor/tests/origin.rs"
        direct = "use fraktor_testkit_typed::ManualTime;"
        for declaration, inner, constructor in (
            ("", "", "ManualTime"),
            ("use other::Clock as ManualTime;", "", "ManualTime"),
            ("use other::ManualTime;", "", "ManualTime"),
            ("use other::Clock as fraktor_testkit_typed; " + direct, "", "ManualTime"),
            ("use fraktor_testkit_typed::{ManualTime as ManualTime};", "", "ManualTime"),
            ("struct ManualTime;", "", "ManualTime"),
            ("use fraktor_testkit_typed::ManualTime as Alias;", "", "Alias"),
            ("use fraktor_testkit_typed::ManualTime as Alias;", "struct ManualTime;", "ManualTime"),
            (direct, "use other::Clock as ManualTime;", "ManualTime"),
            (direct, "type ManualTime = OtherClock;", "ManualTime"),
            (direct, "mod fraktor_testkit_typed {} " + direct, "ManualTime"),
            ("mod fraktor_testkit_typed {} " + direct, "", "ManualTime"),
        ):
            with self.subTest(declaration=declaration, inner=inner, constructor=constructor):
                source = f"""
{declaration}
fn check() {{
  {{
    let clock = {constructor}::from_system(kit.system());
    clock.expect_no_message_for(Duration::from_millis(9), &probe);
    {inner}
  }}
}}
"""
                self.write(path, source)
                sites = scan(source)
                self.assertEqual([site.line for site in sites], [6])
                self.assertEqual(scan_repository(self.root), {path: sites})

    def test_conditional_imports_cannot_prove_a_manual_clock(self) -> None:
        from check_test_time_factor import scan, scan_repository

        path = "crates/actor/tests/conditional_import.rs"
        for attribute in ("#[cfg(any())]", "#[cfg_attr(all(), cfg(any()))]"):
            for outer, inner in (
                ("other", "fraktor_testkit_typed::ManualTime"),
                ("other", "fraktor_testkit_typed::{ActorTestKit, ManualTime}"),
                ("fraktor_testkit_typed", "other::{Clock as ManualTime}"),
                ("fraktor_testkit_typed", "fraktor_testkit_typed::ManualTime"),
            ):
                with self.subTest(attribute=attribute, outer=outer, inner=inner):
                    source = f"""
use {outer}::ManualTime;
fn check() {{
  {attribute} use {inner};
  let clock = ManualTime::from_system(kit.system());
  clock.expect_no_message_for(Duration::from_millis(9), &probe);
}}
"""
                    self.write(path, source)
                    sites = scan(source)
                    batch = scan_repository(self.root)
                    self.assertEqual([site.line for site in sites], [6])
                    self.assertEqual(batch, {path: sites})

    def test_match_guard_binding_is_local_to_its_arm(self) -> None:
        from check_test_time_factor import scan, scan_repository

        path = "crates/actor/tests/guard.rs"
        source = """
use fraktor_testkit_typed::ManualTime;
fn check() {
  let clock = ManualTime::from_system(kit.system());
  match event {
    Some(value) if let Some(clock) = value => {
      clock.expect_no_message_for(Duration::from_millis(9), &probe);
    }
    _ => {
      clock.expect_no_message_for(Duration::from_millis(9), &probe);
    }
  }
  clock.expect_no_message_for(Duration::from_millis(9), &probe);
}
"""
        self.write(path, source)
        sites = scan(source)
        batch = scan_repository(self.root)
        self.assertEqual([site.line for site in sites], [7])
        self.assertEqual(batch, {path: sites})

    def test_conditional_or_macro_patterns_cannot_guarantee_a_manual_clock(self) -> None:
        from check_test_time_factor import scan, scan_repository

        path = "crates/actor/tests/bindings.rs"
        manual = "ManualTime::from_system(kit.system())"
        for bindings in (
            f"let clock = other; #[cfg(any())] let clock = {manual};",
            f"let clock = other; #[cfg_attr(all(), cfg(any()))] let clock = {manual};",
            f"let clock = {manual}; #[cfg(all())] let clock = other;",
            f"let clock = {manual}; let bind!(clock) = other;",
        ):
            with self.subTest(bindings=bindings):
                source = f"""
use fraktor_testkit_typed::ManualTime;
fn check() {{
  {bindings}
  clock.expect_no_message_for(Duration::from_millis(9), &probe);
}}
"""
                self.write(path, source)
                sites = scan(source)
                batch = scan_repository(self.root)
                self.assertEqual([site.line for site in sites], [5])
                self.assertEqual(batch, {path: sites})

    def test_inner_type_shadow_does_not_change_a_captured_clock_or_leak_out(self) -> None:
        from check_test_time_factor import scan, scan_repository

        path = "crates/actor/tests/scope.rs"
        source = """
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};
fn check() {
  let r#clock = ManualTime::from_system(kit.system());
  {
    struct ManualTime;
    with_probe(|probe| { clock.expect_no_message_for(Duration::from_millis(9), probe); });
    let clock = ManualTime::from_system(kit.system());
    r#clock.expect_no_message_for(Duration::from_millis(9), &probe);
  }
  let restored = ManualTime::from_system(kit.system());
  restored.expect_no_message_for(Duration::from_millis(9), &probe);
}
"""
        self.write(path, source)
        sites = scan(source)
        self.assertEqual([site.line for site in sites], [9])
        self.assertEqual(scan_repository(self.root), {path: sites})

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
        self.git("init", "-q", "-b", "main")
        self.git("add", ".")
        self.git("commit", "-qm", "record the existing 50 ms wait")
        self.assertEqual(self.check().returncode, 0)
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(60)); }\n")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn("Duration::from_millis(60)", result.stderr)
        self.assertIn("shrink", result.stderr)
        allowances = json.loads(self.baseline.read_text(encoding="utf-8"))
        allowances[path]["waits: sleep(Duration::from_millis(60))"] = 1
        self.baseline.write_text(json.dumps(allowances), encoding="utf-8")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(f"added allowance for {path}", result.stderr)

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
