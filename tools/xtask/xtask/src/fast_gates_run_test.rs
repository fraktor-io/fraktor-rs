// SPDX-License-Identifier: Apache-2.0
use std::{
  env, io,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Barrier, Mutex,
  },
  thread,
  time::Duration,
};

use super::{
  gate_task::{order_lpt, parse_tasks, task_resource, GateTask},
  run_tasks_stdio_with,
  scheduler::{resolve_jobs, run_tasks_with, DEFAULT_MAX_JOBS},
  split_light,
  task_result::{execute_task, report_result, TaskResult},
};

fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|v| v.parse::<f64>().ok())
    .filter(|v| v.is_finite() && *v > 0.0)
    .map(|v| v.max(1.0))
    .unwrap_or(1.0);
  Duration::try_from_secs_f64(base.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

fn make_task(gate: &str, label: &str, command: Vec<String>, weight: u32, resource: Option<&'static str>) -> GateTask {
  GateTask { gate: gate.to_owned(), label: label.to_owned(), command, weight, resource }
}

#[test]
fn resolve_jobs_caps_default_at_eight_and_allows_override() {
  assert_eq!(DEFAULT_MAX_JOBS, 8);
  assert_eq!(resolve_jobs(None, Some(0)), Ok(1));
  assert_eq!(resolve_jobs(None, Some(1)), Ok(1));
  assert_eq!(resolve_jobs(None, Some(2)), Ok(2));
  assert_eq!(resolve_jobs(None, Some(4)), Ok(4));
  assert_eq!(resolve_jobs(None, Some(8)), Ok(8));
  assert_eq!(resolve_jobs(None, Some(16)), Ok(8));
  assert_eq!(resolve_jobs(Some(""), Some(16)), Ok(8));
  assert_eq!(resolve_jobs(Some("   "), Some(16)), Ok(8));
  assert_eq!(resolve_jobs(Some("1"), Some(16)), Ok(1));
  assert_eq!(resolve_jobs(Some("6"), Some(16)), Ok(6));
  assert_eq!(resolve_jobs(Some(" 12 "), Some(16)), Ok(12));

  for bad in ["0", "-2", "abc", "1.5"] {
    let err = resolve_jobs(Some(bad), Some(8)).unwrap_err();
    assert!(err.contains("FAST_GATES_JOBS"), "unexpected error for {bad:?}: {err}");
  }
}

#[test]
fn parse_tasks_rejects_malformed_lines_and_ignores_blank_lines() {
  let manifest = "\n  \npython\tlabel-a\techo\thello\n\nhygiene\tlabel-b\techo\t\n";
  let parsed = parse_tasks(manifest).unwrap();
  assert_eq!(parsed.len(), 2);
  assert_eq!(parsed[0].gate, "python");
  assert_eq!(parsed[0].label, "label-a");
  assert_eq!(parsed[0].command, vec!["echo", "hello"]);
  assert_eq!(parsed[1].command, vec!["echo", ""]);

  for bad in [
    "python\tonly-two",
    "\tmissing-gate\techo",
    "python\t\techo",
    "python\tmissing-cmd\t",
    "python\tmissing-cmd\t\targ",
  ] {
    let err = parse_tasks(bad).unwrap_err();
    assert!(err.contains("invalid task manifest line 1"), "unexpected error for {bad:?}: {err}");
  }
}

#[test]
fn order_lpt_schedules_heaviest_tasks_first_and_preserves_ties() {
  let manifest = [
    "python\tscripts/fast_a_test.py\techo\ta",
    "mbt\tscripts/check_mbt_gate.py\techo\tmbt-gate",
    "python\tscripts/workflow_triggers_test.py\techo\ttriggers",
    "python\tscripts/select_fast_gates_audit_test.py\techo\taudit",
    "python\tledger/tools/pekko_baseline_test.py\techo\tpekko",
    "public-api\txtask public-api-coverage\techo\tpubapi",
    "python\tscripts/check_workflows_test.py\techo\twf",
    "python\tscripts/check_fast_gates_test.py\techo\tfast",
    "python\tscripts/bug_pr_mbt_test.py\techo\tmbt",
    "ledger\tledger-scala-cases reads pekko/ as the Python scanner did\techo\tscala",
    "python\tledger/tools/verify_green_test.py\techo\tgreen",
    "python\tscripts/fast_b_test.py\techo\tb",
  ]
  .join("\n");

  let ordered: Vec<String> = order_lpt(parse_tasks(&manifest).unwrap()).into_iter().map(|t| t.label).collect();
  assert_eq!(ordered, vec![
    "ledger/tools/verify_green_test.py",
    "scripts/select_fast_gates_audit_test.py",
    "xtask public-api-coverage",
    "scripts/workflow_triggers_test.py",
    "ledger-scala-cases reads pekko/ as the Python scanner did",
    "scripts/bug_pr_mbt_test.py",
    "scripts/check_mbt_gate.py",
    "ledger/tools/pekko_baseline_test.py",
    "scripts/fast_a_test.py",
    "scripts/check_workflows_test.py",
    "scripts/check_fast_gates_test.py",
    "scripts/fast_b_test.py",
  ]);
}

#[test]
fn parse_tasks_assigns_cargo_resource_to_cargo_tasks_only() {
  let cargo_labels = [
    "ledger-scala-cases reads pekko/ as the Python scanner did",
    "xtask tests that read ledger/nodes.yaml",
    "ledger/tools/cargo_test_target_test.py",
    "scripts/actor_internal_hook_test.py",
    ".github/tests/test_release_gate.py",
    ".github/tests/test_release_standalone_locks.py",
    ".github/tests/test_release_workflow_shape.py",
    "scripts/check_crate_packaging.py",
    "scripts/check_crate_packaging_test.py",
  ];
  for label in cargo_labels {
    let tasks = parse_tasks(&format!("gate\t{label}\tcmd\targ")).unwrap();
    assert_eq!(tasks[0].resource, Some("cargo"), "expected cargo resource for {label}");
  }
  let syn_check_labels = [
    "xtask public-api-coverage",
    "ledger/tools/verify_green_test.py",
    "scripts/check_test_time_factor.py",
    "scripts/check_test_time_factor_test.py",
  ];
  for label in syn_check_labels {
    assert_eq!(task_resource(label, "uv", false), Some("syn-check"), "{label} builds tools/syn-check");
    assert_eq!(task_resource(label, "uv", true), Some("cargo"), "{label} starts cargo where xtask is replaced");
  }

  let non_cargo =
    parse_tasks("python\tscripts/mbt_registry_test.py\tuv\trun\tpython3\tscripts/mbt_registry_test.py").unwrap();
  assert_eq!(non_cargo[0].resource, None);
}

#[test]
fn cargo_resource_tasks_never_overlap_while_non_cargo_runs_in_parallel() {
  let active_cargo = Arc::new(AtomicUsize::new(0));
  let max_cargo = Arc::new(AtomicUsize::new(0));
  let overlap_barrier = Arc::new(Barrier::new(2));

  let tasks = vec![
    make_task("cargo-test", "cargo-1", vec!["noop".into()], 20, Some("cargo")),
    make_task("cargo-test", "cargo-2", vec!["noop".into()], 19, Some("cargo")),
    make_task("cargo-test", "cargo-3", vec!["noop".into()], 18, Some("cargo")),
    make_task("python", "non-cargo-1", vec!["noop".into()], 10, None),
  ];

  let active_clone = Arc::clone(&active_cargo);
  let max_clone = Arc::clone(&max_cargo);
  let barrier_clone = Arc::clone(&overlap_barrier);
  let mut out = Vec::new();
  let mut err = Vec::new();
  let code = run_tasks_with(
    tasks,
    4,
    move |task| {
      if task.resource == Some("cargo") {
        let now = active_clone.fetch_add(1, Ordering::SeqCst) + 1;
        max_clone.fetch_max(now, Ordering::SeqCst);
        if task.label == "cargo-1" {
          // Proves non-cargo-1 runs concurrently with cargo-1 while cargo-2/3 stay blocked.
          barrier_clone.wait();
        }
        active_clone.fetch_sub(1, Ordering::SeqCst);
      } else if task.label == "non-cargo-1" {
        barrier_clone.wait();
      }
      TaskResult {
        task:       task.clone(),
        returncode: 0,
        stdout:     String::new(),
        stderr:     String::new(),
        elapsed:    0.01,
      }
    },
    &mut out,
    &mut err,
  )
  .unwrap();

  assert_eq!(code, 0);
  assert_eq!(max_cargo.load(Ordering::SeqCst), 1, "cargo-tagged tasks ran concurrently");
  assert!(err.is_empty(), "{}", String::from_utf8_lossy(&err));
}

#[test]
fn serial_mode_runs_all_tasks_in_order_without_dropping_any() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let tasks: Vec<GateTask> =
    (0..5).map(|i| make_task("python", &format!("task-{i}"), vec!["noop".into()], 1, None)).collect();
  let seen_clone = Arc::clone(&seen);
  let mut out = Vec::new();
  let mut err = Vec::new();
  let code = run_tasks_with(
    tasks,
    1,
    move |task| {
      seen_clone.lock().unwrap().push(task.label.clone());
      TaskResult {
        task:       task.clone(),
        returncode: 0,
        stdout:     String::new(),
        stderr:     String::new(),
        elapsed:    0.0,
      }
    },
    &mut out,
    &mut err,
  )
  .unwrap();

  assert_eq!(code, 0);
  assert_eq!(*seen.lock().unwrap(), vec!["task-0", "task-1", "task-2", "task-3", "task-4"]);
  let stdout = String::from_utf8(out).unwrap();
  assert!(stdout.contains("FAST_GATES_JOBS=1"), "{stdout}");
  assert!(stdout.contains("5/5 passed, 0 failed"), "{stdout}");
}

#[test]
fn negative_control_failing_task_returns_nonzero_and_emits_captured_output() {
  let tasks = vec![
    make_task("python", "ok-task", vec!["noop".into()], 2, None),
    make_task("python", "fail-task", vec!["noop".into()], 1, None),
  ];
  let mut out = Vec::new();
  let mut err = Vec::new();
  let code = run_tasks_with(
    tasks,
    2,
    |task| {
      if task.label == "fail-task" {
        TaskResult {
          task:       task.clone(),
          returncode: 3,
          stdout:     "partial-out".to_owned(),
          stderr:     "boom".to_owned(),
          elapsed:    0.12,
        }
      } else {
        TaskResult {
          task:       task.clone(),
          returncode: 0,
          stdout:     "ok\n".to_owned(),
          stderr:     String::new(),
          elapsed:    0.05,
        }
      }
    },
    &mut out,
    &mut err,
  )
  .unwrap();

  assert_eq!(code, 1);
  let stdout = String::from_utf8(out).unwrap();
  let stderr = String::from_utf8(err).unwrap();
  assert!(stdout.contains("[PASS] (python) ok-task (0.05s)\n"), "{stdout}");
  assert!(stdout.contains("1/2 passed, 1 failed"), "{stdout}");
  assert!(stderr.contains("[FAIL] (python) fail-task (exit=3, 0.12s)\n"), "{stderr}");
  assert!(stderr.contains("--- stdout: fail-task ---\npartial-out\n"), "{stderr}");
  assert!(stderr.contains("--- stderr: fail-task ---\nboom\n"), "{stderr}");
  assert!(stderr.contains("error: fast gates failed (1): fail-task\n"), "{stderr}");
}

#[test]
fn negative_control_worker_panic_fails_closed_without_hanging() {
  let tasks = vec![
    make_task("python", "ok-task", vec!["noop".into()], 2, None),
    make_task("python", "crash-task", vec!["noop".into()], 1, None),
  ];
  let mut out = Vec::new();
  let mut err = Vec::new();
  let code = run_tasks_with(
    tasks,
    2,
    |task| {
      assert!(task.label != "crash-task", "simulated worker crash");
      TaskResult {
        task:       task.clone(),
        returncode: 0,
        stdout:     String::new(),
        stderr:     String::new(),
        elapsed:    0.01,
      }
    },
    &mut out,
    &mut err,
  )
  .unwrap();

  assert_eq!(code, 1);
  let stderr = String::from_utf8(err).unwrap();
  assert!(stderr.contains("worker error (panic): simulated worker crash"), "{stderr}");
  assert!(stderr.contains("error: fast gates failed (1): crash-task"), "{stderr}");
}

#[test]
fn execute_task_handles_non_utf8_subprocess_output() {
  let task = make_task(
    "python",
    "binary-output",
    vec![
      "python3".into(),
      "-c".into(),
      "import sys; sys.stdout.buffer.write(b'ok\\xff\\xfe\\n'); sys.stderr.buffer.write(b'err\\x80\\n')".into(),
    ],
    1,
    None,
  );
  let result = execute_task(&task);
  assert_eq!(result.returncode, 0, "stderr: {}", result.stderr);
  assert!(result.stdout.contains('\u{FFFD}'), "stdout: {:?}", result.stdout);
  assert!(result.stderr.contains('\u{FFFD}'), "stderr: {:?}", result.stderr);
}

#[test]
fn execute_task_missing_executable_returns_127() {
  let task = make_task("python", "missing-bin", vec!["/nonexistent/fraktor-fast-gates-missing-bin".into()], 1, None);
  let result = execute_task(&task);
  assert_eq!(result.returncode, 127);
  assert!(!result.stderr.is_empty());
}

#[test]
fn negative_control_worker_panic_under_real_stdio_does_not_deadlock() {
  let tasks = vec![
    make_task("python", "ok-task", vec!["noop".into()], 2, None),
    make_task("python", "crash-task", vec!["noop".into()], 1, None),
  ];
  let (tx, rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    let outcome = run_tasks_stdio_with(tasks, 2, |task| {
      if task.label == "crash-task" {
        drop(io::stdout().lock());
        drop(io::stderr().lock());
        panic!("simulated stdio worker crash");
      }
      TaskResult {
        task:       task.clone(),
        returncode: 0,
        stdout:     String::new(),
        stderr:     String::new(),
        elapsed:    0.01,
      }
    });
    if let Err(send_err) = tx.send(outcome) {
      drop(send_err);
    }
  });

  let result =
    rx.recv_timeout(dilated(Duration::from_secs(5))).expect("worker panic deadlocked while scheduler held stdio locks");
  handle.join().expect("scheduler thread should exit cleanly");
  assert_eq!(result, Ok(1));
}

#[test]
fn empty_manifest_returns_zero_silently() {
  let mut out = Vec::new();
  let mut err = Vec::new();
  let code = run_tasks_with(Vec::new(), 8, execute_task, &mut out, &mut err).unwrap();
  assert_eq!(code, 0);
  assert!(out.is_empty());
  assert!(err.is_empty());
}
#[test]
fn passing_task_forwards_structured_warnings_without_ordinary_chatter() {
  let tasks = vec![make_task("workflows", "xtask check-workflows", vec!["noop".into()], 1, None)];
  let mut out = Vec::new();
  let mut err = Vec::new();
  let code = run_tasks_with(
    tasks,
    1,
    |task| TaskResult {
      task:       task.clone(),
      returncode: 0,
      stdout:     "ordinary stdout\n::warning title=Workflow Python debt (#2164)::2 Python invocation(s)\n".to_owned(),
      stderr:     concat!(
        "ordinary cargo build chatter\n",
        "warning[workflow-python-debt]: .github/workflows/ci.yml:10: invokes Python (python3 a.py); migrate (#2164)\n",
        "warnings by rule: workflow-python-debt=1\n",
        "1 workflow/makefile file(s), 0 violations, 1 workflow-python-debt warning(s)\n",
      )
      .to_owned(),
      elapsed:    0.02,
    },
    &mut out,
    &mut err,
  )
  .unwrap();

  assert_eq!(code, 0);
  let stdout = String::from_utf8(out).unwrap();
  let stderr = String::from_utf8(err).unwrap();
  assert!(stdout.contains("::warning title=Workflow Python debt (#2164)::2 Python invocation(s)\n"), "{stdout}");
  assert!(!stdout.contains("ordinary stdout"), "{stdout}");
  assert!(stderr.contains("warning[workflow-python-debt]: .github/workflows/ci.yml:10:"), "{stderr}");
  assert!(stderr.contains("warnings by rule: workflow-python-debt=1\n"), "{stderr}");
  assert!(
    stderr.contains("1 workflow/makefile file(s), 0 violations, 1 workflow-python-debt warning(s)\n"),
    "{stderr}"
  );
  assert!(!stderr.contains("ordinary cargo build chatter"), "{stderr}");
}

#[test]
fn a_task_that_starts_xtask_runs_alone_where_cargo_run_replaces_the_binary() {
  for program in ["cargo", "makers"] {
    assert_eq!(task_resource("xtask veil check", program, true), Some("cargo"));
    assert_eq!(task_resource("xtask veil check", program, false), None);
  }
  assert_eq!(task_resource("scripts/check_mbt_gate.py", "uv", true), Some("cargo"));
  assert_eq!(task_resource("scripts/check_mbt_gate.py", "uv", false), None);
  assert_eq!(task_resource("scripts/check_ignored_tests.py", "uv", true), None);
}

#[test]
fn parse_tasks_assigns_cargo_resource_to_mbt_replay_policy() {
  let manifest = "mbt\txtask mbt-replay-policy\tcargo\trun\t--locked\t--manifest-path\ttools/xtask/Cargo.toml\t-p\txtask\t--\tmbt-replay-policy\n";
  let parsed = parse_tasks(manifest).unwrap();
  assert_eq!(parsed.len(), 1);
  assert_eq!(parsed[0].resource, Some("cargo"));
}

#[test]
fn passing_replay_policy_forwards_stderr_warnings_and_gha_annotations() {
  let task = make_task(
    "mbt",
    "xtask mbt-replay-policy",
    vec![
      "python3".into(),
      "-c".into(),
      "import sys; print('::warning file=mbt-replays/frozen-fixtures.lock::debt'); print('ok'); \
       sys.stderr.write('warning[legacy-fixture-compat]: a.json\\n')"
        .into(),
    ],
    1,
    Some("cargo"),
  );
  let result = execute_task(&task);
  assert_eq!(result.returncode, 0, "stderr: {}", result.stderr);
  let mut out = Vec::new();
  let mut err = Vec::new();
  report_result(&result, &mut out, &mut err).unwrap();
  let stdout = String::from_utf8(out).unwrap();
  let stderr = String::from_utf8(err).unwrap();
  assert!(stdout.contains("::warning file=mbt-replays/frozen-fixtures.lock::debt\n"), "{stdout}");
  assert!(!stdout.contains("\nok\n"), "{stdout}");
  assert!(stderr.contains("warning[legacy-fixture-compat]: a.json\n"), "{stderr}");
}

#[test]
fn failing_replay_policy_preserves_violations_warnings_and_gha_annotations() {
  let task = make_task(
    "mbt",
    "xtask mbt-replay-policy",
    vec![
      "python3".into(),
      "-c".into(),
      "import sys; print('::warning file=mbt-replays/frozen-fixtures.lock::debt'); \
       sys.stderr.write('[UNAPPROVED_FIXTURE] mbt-replays/new.json: forbidden\\n'); \
       sys.stderr.write('warning[legacy-fixture-compat]: mbt-replays/a.json: frozen\\n'); sys.exit(1)"
        .into(),
    ],
    1,
    Some("cargo"),
  );
  let result = execute_task(&task);
  assert_eq!(result.returncode, 1, "stderr: {}", result.stderr);
  let mut out = Vec::new();
  let mut err = Vec::new();
  report_result(&result, &mut out, &mut err).unwrap();
  let stdout = String::from_utf8(out).unwrap();
  let stderr = String::from_utf8(err).unwrap();
  assert!(stdout.contains("::warning file=mbt-replays/frozen-fixtures.lock::debt\n"), "{stdout}");
  assert!(!stderr.contains("::warning"), "{stderr}");
  assert!(stderr.contains("[FAIL] (mbt) xtask mbt-replay-policy (exit=1,"), "{stderr}");
  assert!(stderr.contains("[UNAPPROVED_FIXTURE] mbt-replays/new.json: forbidden\n"), "{stderr}");
  assert!(stderr.contains("warning[legacy-fixture-compat]: mbt-replays/a.json: frozen\n"), "{stderr}");
}

#[test]
fn a_light_run_keeps_checks_and_named_python_tests() {
  let tasks = parse_tasks(
    "hygiene\tscripts/check_ignored_tests.py\tx\npython\tscripts/a_test.py\tx\npython\tscripts/b_test.py\tx\n\
     python\t.github/tests/test_c.py\tx\npublic-api\txtask public-api-coverage\tx\nmbt\txtask md-links\tx\n",
  )
  .unwrap();
  let (kept, left) = split_light(tasks, &["scripts/a.py".to_owned()]);
  let labels = |tasks: Vec<GateTask>| tasks.into_iter().map(|task| task.label).collect::<Vec<_>>();
  assert_eq!(labels(kept), ["scripts/check_ignored_tests.py", "scripts/a_test.py", "xtask md-links"]);
  assert_eq!(labels(left), ["scripts/b_test.py", ".github/tests/test_c.py", "xtask public-api-coverage"]);
}

/// The arguments that `check_fast_gates.sh --docs-only` gives the unit tests of xtask.
fn docs_only_test_args() -> Vec<String> {
  let script = include_str!("../../../../scripts/check_fast_gates.sh").replace("\\\n", " ");
  let start = "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask -- ";
  let calls: Vec<_> = script.lines().filter_map(|line| line.split_once(start)).collect();
  let [(_, args)] = calls.as_slice() else { panic!("expected one `{start}` in check_fast_gates.sh: {calls:?}") };
  args.split_whitespace().map(str::to_owned).collect()
}

/// `cargo test` passes when its filters match nothing, so a renamed test would silently leave the
/// documentation-only run. This asks this test binary what the same arguments select.
#[test]
fn each_test_a_docs_only_run_names_exists() {
  let args = docs_only_test_args();
  assert_eq!(args[0], "--exact");
  let output = Command::new(env::current_exe().unwrap()).arg("--list").args(&args).output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let listed = String::from_utf8(output.stdout).unwrap();
  let mut selected: Vec<_> = listed.lines().filter_map(|line| line.strip_suffix(": test")).collect();
  let mut named: Vec<_> = args[1..].iter().map(String::as_str).collect();
  selected.sort_unstable();
  named.sort_unstable();
  assert!(!named.is_empty());
  assert_eq!(selected, named);
}
