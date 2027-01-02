// SPDX-License-Identifier: Apache-2.0
use std::{fs, process::Command};

use super::fixture::*;

#[test]
fn affected_paths() {
  let db = Repo::new();
  for (path, gates) in [
    ("README.md", ""),
    ("docs/notes.md", "ledger"),
    ("crates/a/src/deep/new file.rs", "public-api license hygiene aislop"),
    ("crates/a/specs/model.qnt", "public-api python hygiene"),
    ("tools/license-headers/header_check.py", "python license aislop"),
    ("tools/xtask/check-domain/src/license_origin.rs", "public-api python license hygiene aislop"),
    ("tools/xtask/xtask/src/license_origin.rs", "public-api python license hygiene aislop"),
    ("docs/design/issue-206-known-exceptions.md", "ledger license"),
    ("ledger/nodes.yaml", "ledger license"),
    ("docs/baseline/v2.0.0-port-targets.tsv", "ledger"),
    ("tools/pekko-source/pekko-baseline.env", "python ledger"),
    (".github/crates-io.py", "python aislop"),
    ("scripts/bug_pr_mbt.py", "python ledger hygiene aislop"),
    ("scripts/gha_expr.py", "python ledger aislop"),
    ("Cargo.toml", "public-api python hygiene aislop"),
    ("tools/xtask/Cargo.lock", "public-api python ledger hygiene aislop"),
    ("tools/xtask/Cargo.toml", "public-api python hygiene aislop"),
    ("tools/xtask/xtask/Cargo.toml", "public-api python ledger hygiene aislop"),
    ("scripts/check_ignored_tests.py", "python ledger hygiene aislop"),
    ("scripts/check_ignored_tests_test.py", "python ledger aislop"),
    ("scripts/check_test_time_factor.py", "python ledger hygiene aislop"),
    ("scripts/test-time-factor-baseline.json", "ledger hygiene"),
    ("scripts/ignored_tests_scan.py", "python ledger hygiene aislop"),
    ("scripts/pr_scope_summary.py", "python ledger aislop"),
    ("scripts/check_typed_actor_context_tests.py", "python ledger hygiene aislop"),
    ("scripts/check_typed_actor_context_tests_test.py", "python ledger aislop"),
    ("scripts/check_direct_spin_mutex.py", "public-api python ledger hygiene aislop"),
    ("scripts/check_direct_spin_mutex_test.py", "python ledger aislop"),
    ("scripts/check_domain_lean_coverage.py", "python ledger hygiene aislop"),
    ("scripts/check_domain_lean_coverage_test.py", "python ledger aislop"),
    ("scripts/domain-lean-coverage-baseline.json", "ledger hygiene"),
    ("scripts/check_lean_kernel_targets.py", "python ledger hygiene aislop"),
    ("scripts/check_lean_kernel_targets_test.py", "python ledger aislop"),
    ("scripts/lean-kernel-targets-baseline.json", "ledger hygiene"),
    ("scripts/lean-omega-baseline.json", "ledger hygiene"),
    ("scripts/lean_proof_source.py", "public-api python ledger hygiene aislop"),
    ("tools/lean/targets/PoolDrain.json", "public-api python hygiene"),
    ("tools/lean/product/PoolDrain/Proofs.lean", "public-api python hygiene"),
    ("scripts/direct-spin-mutex-baseline.json", "ledger hygiene"),
    ("scripts/direct-spin-mutex-exclusions.json", "ledger hygiene"),
    ("scripts/quint_lean_inventory.py", "public-api python ledger hygiene aislop"),
    ("docs/design/quint-lean-coverage.md", "python ledger hygiene"),
    ("docs/goals/g0a.md", "ledger"),
    ("tools/kernel-source-tests/src/lib.rs", "public-api hygiene aislop"),
    ("docs/verification/public-api-coverage.tsv", "public-api ledger"),
    ("docs/verification/public-api-evidence.json", "public-api ledger"),
    ("scripts/oversized.py", "ledger aislop"),
    ("scripts/actor_system_close_traces.py", "public-api ledger aislop"),
    ("mbt-replays/actor-system-close.json", "public-api python"),
    ("examples/demo/main.rs", "hygiene aislop"),
    ("scripts/aislop-accepted.json", "ledger aislop"),
  ] {
    db.change(path, |db| {
      db.expect(&[], gates);
    });
  }
}

#[test]
fn reports_and_hygiene() {
  let mut db = Repo::new();
  for path in ["docs/guides/enforcement.md", "README.md"] {
    db.change(path, |db| {
      let log = db.success(&[]);
      require_call(&log, PUBLIC);
      assert!(!log.contains(HYGIENE));
      assert!(!log.contains("scripts/check_test_time_factor.py"));
    });
  }
  let report = db.file("skipped");
  db.command.env("FAST_GATES_SKIPPED_REPORT", &report);
  for path in ["docs/notes.md", "ledger/nodes.yaml"] {
    db.change(path, |db| {
      fs::write(&report, "").unwrap();
      db.success(&["--skip-aislop"]);
      let expected: String =
        db.tests.iter().map(|path| format!("python test {path}: no input of the python gate changed\n")).collect();
      assert_eq!(fs::read_to_string(&report).unwrap(), expected);
    });
  }
}

#[test]
fn registered_replays() {
  let db = Repo::new();
  let source = "crates/a/tests/port_contract/tick_shutdown_replay.rs";
  db.write(source, "fn replay() {}");
  db.base();
  db.write(source, "fn changed() {}");
  db.expect(&[], RUST);
  db.write("mbt-replays/tick.json", &format!(r#"{{"source":"./{source}"}}"#));
  db.base();
  db.write(source, "fn changed_again() {}");
  db.expect(&[], "public-api python license hygiene aislop");
  let generator = "scripts/trace_generator.py";
  db.write(generator, "");
  db.write("mbt-replays/tick.json", &format!(r#"{{"generator":"./{generator}"}}"#));
  db.base();
  db.write(generator, "# changed");
  for removed in [false, true] {
    if removed {
      db.git(&["rm", "-f", generator]);
    }
    let log = db.expect(&[], "python ledger aislop");
    require_call(&log, "uv run python3 scripts/check_mbt_gate.py --io-adaptor");
  }
}

#[test]
fn targeted_python_checks() {
  let db = Repo::new();
  db.change(".github/crates-io.py", |db| {
    let log = db.expect(&[], "python aislop");
    for name in ["check_workflows_test.py", "retry_backoff_test.py"] {
      require_call(&log, &format!("uv run --with pyyaml python3 scripts/{name}"));
    }
  });
  db.change("docs/goals/g0a.md", |db| {
    let log = db.expect(&[], "ledger");
    require_call(
      &log,
      "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- goal-complete-gate --check-docs",
    );
    assert!(!log.contains("ledger/tools/verify_red_test.py"));
  });
  for adaptor in ["std", "tokio"] {
    db.change(&format!("crates/actor/adaptor-{adaptor}/src/lib.rs"), |db| {
      let log = db.expect(&[], "public-api python license hygiene aislop");
      require_call(&log, "uv run python3 scripts/check_mbt_gate.py --io-adaptor");
    });
  }
  for path in ["docs/design/example.md", "docs/notes.md", "scripts/notes.md", "ledger/notes.md"] {
    db.change(path, |db| {
      require_call(
        &db.success(&["--skip-aislop"]),
        "uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check",
      );
    });
  }
}

#[test]
fn diff_inputs() {
  let db = Repo::new();
  db.git(&["switch", "-q", "main"]);
  db.write("ledger/nodes.yaml", "upstream");
  db.base();
  db.git(&["switch", "-q", "topic"]);
  db.write("crates/a/src/lib.rs", "committed");
  db.commit();
  db.expect(&[], RUST);
  let db = Repo::new();
  db.write("crates/a/src/lib.rs", "staged");
  db.git(&["add", "crates/a/src/lib.rs"]);
  db.write("crates/a/src/lib.rs", "initial");
  db.write("docs/pekko-differences/219.yaml", "unstaged");
  db.expect(&[], LEDGER_RUST);
  let db = Repo::new();
  db.git(&["mv", "crates/a/src/lib.rs", "docs/old.rs"]);
  db.expect(&[], LEDGER_RUST);
  let db = Repo::new();
  db.git(&["update-ref", "-d", "refs/remotes/origin/main"]);
  db.expect(&[], "");
  db.git(&["branch", "-D", "main"]);
  db.expect(&[], ALL);
}

#[test]
fn licenses_and_pekko() {
  let mut db = Repo::new();
  for path in ["docs/pekko-differences/1511.yaml", "docs/pekko-differences.md"] {
    db.change(path, |db| {
      db.expect(&[], "ledger");
    });
  }
  db.change("docs/design/issue-206-known-exceptions.md", |db| {
    require_call(&db.expect(&[], "ledger license"), ORIGINS);
  });
  db.write("pekko/.git", "");
  db.change("ledger/nodes.yaml", |db| {
    db.expect(&[], "ledger license");
  });
  fs::remove_file(db.root().join("pekko/.git")).unwrap();
  db.command.env("PEKKO_REPO", db.file("elsewhere"));
  db.change("crates/a/src/lib.rs", |db| {
    let log = db.success(&[]);
    require_call(&log, GATES[3].1);
    assert!(!log.contains("prepare_pekko_source.sh"));
  });
  let db = Repo::new();
  db.git(&["rm", "docs/licensed.md"]);
  db.expect(&[], "ledger license");
  let db = Repo::new();
  db.write("docs/new.md", "<!-- SPDX-License-Identifier: MIT -->\n");
  db.git(&["add", "docs/new.md"]);
  db.expect(&[], "ledger license");
}

#[test]
fn ledger_inputs_with_and_without_site_packages() {
  let mut db = Repo::new();
  db.write(
    "ledger/nodes.yaml",
    r#"nodes:
- id: actor-tests/Spec.scala
  rust:
    test_file: crates/actor/bundle/tests/registered_spec.rs
    cases_outside_test_file:
    - case: foo
      file: crates/actor/kernel/src/kernel/sketch_test.rs
      test: bar
  cases:
    carried:
    - name: baz
      rust_test: crates/actor/bundle/tests/carried_spec.rs
"#,
  );
  db.base();
  for hidden in [false, true] {
    if hidden {
      db.command.env("NO_SITE", "1");
    }
    for path in [
      "crates/actor/bundle/tests/registered_spec.rs",
      "crates/actor/bundle/tests/carried_spec.rs",
      "crates/actor/kernel/src/kernel/sketch_test.rs",
      "crates/actor/kernel/src/lib.rs",
    ] {
      db.change(path, |db| {
        db.expect(&[], LEDGER_RUST);
      });
    }
    for path in [
      "crates/actor/bundle/src/lib.rs",
      "crates/actor/bundle/tests/unregistered_spec.rs",
      "crates/stream/bundle/src/lib.rs",
    ] {
      db.change(path, |db| {
        db.expect(&[], RUST);
      });
    }
  }
}

#[test]
fn modes_and_warmup() {
  let mut db = Repo::new();
  db.expect(&["--all"], ALL);
  db.expect(&["--all", "--skip-aislop"], REGULAR);
  let mut ci = Repo::new();
  ci.command.env("GITHUB_ACTIONS", "true");
  ci.expect(&["--skip-aislop"], REGULAR);
  db.command.env("FAST_GATES_JOBS", "1");
  let (out, log) = db.run(&["--all", "--skip-aislop"]);
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  let stdout = String::from_utf8(out.stdout).unwrap();
  assert!(stdout.contains("FAST_GATES_JOBS=1") && stdout.contains("==> [1/5]"));
  assert_eq!(log.lines().take(3).collect::<Vec<_>>(), [
    PREPARE,
    "uv run python3 -c pass",
    r#"uv run --with pyyaml python3 -c "import yaml""#
  ]);
  for (_, call) in &GATES[..5] {
    require_call(&log, call);
  }
  let mut expected: Vec<_> = db.tests.iter().map(|path| format!("uv run --with pyyaml python3 {path}")).collect();
  let mut actual: Vec<_> = log
    .lines()
    .filter(|line| line.split_ascii_whitespace().any(|arg| db.tests.iter().any(|path| arg == path)))
    .collect();
  expected.sort();
  actual.sort();
  let missing: Vec<_> = expected.iter().filter(|call| !actual.contains(&call.as_str())).collect();
  assert!(missing.is_empty(), "missing {} test commands: {missing:#?}", missing.len());
  assert_eq!(actual, expected);
  db.git(&["rm", "-q", "scripts/check_cargo_deny_licenses_test.py"]);
  let (out, _) = db.run(&["--all", "--skip-aislop"]);
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stderr).contains("RUN_ELSEWHERE"));
  assert!(!String::from_utf8_lossy(&out.stdout).contains("fast gates: ALL PASS"));
}

#[test]
fn docs_without_node_modules() {
  let mut db = Repo::new();
  fs::remove_dir(db.root().join("node_modules")).unwrap();
  db.expect(&[], "");
  db.write(".aislop/config.json", "{}");
  db.expect(&["--skip-aislop"], "");
  db.command.env("GITHUB_ACTIONS", "true");
  let log = db.success(&["--docs-only"]);
  for call in [
    PUBLIC,
    GATES[3].1,
    ORIGINS,
    GATES[2].1,
    "uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 4",
    "uv run python3 ledger/tools/spec_port_gaps_guard.py",
    "uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check",
    "uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check",
    "uv run python3 ledger/tools/pekko_baseline.py check-refs",
    "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- goal-complete-gate --check-docs",
  ] {
    assert!(log.lines().any(|l| l == call), "{call}");
  }
  for call in LEDGER_CALLS {
    require_call(&log, call);
  }
  let calls: Vec<_> = log.lines().collect();
  let at = |call: &str| calls.iter().position(|line| line.starts_with(call)).unwrap_or_else(|| panic!("{call}\n{log}"));
  assert_eq!(at(PREPARE), 0, "pekko/ is prepared first");
  let first_reader = LEDGER_CALLS.iter().map(|call| at(call)).min().unwrap();
  assert!(at("cargo install ") < first_reader, "the ledger tools run the installed xtask\n{log}");
  let python = db.tests.iter().filter(|path| log.contains(&format!("python3 {path}\n"))).count();
  assert_eq!(python, 4, "only the tests that read the ledger run\n{log}");
  for call in [GATES[0].1, GATES[1].1, HYGIENE, GATES[5].1, "--test ledger_scala_cases_corpus"] {
    assert!(!log.contains(call), "{call}");
  }
}

/// Several gates fetch a missing `MBT_BASE_SHA` themselves, and in a shallow clone those parallel
/// fetches race for one lock. The commands are recorded here, so only the script can have fetched it.
#[test]
fn a_missing_base_commit_is_fetched_before_the_gates() {
  let mut db = Repo::new();
  db.command.env("GITHUB_ACTIONS", "true");
  // Without a remote, a fetch would fail the run: none happens for these.
  for base in ["", "0000000000000000000000000000000000000000", "HEAD"] {
    db.command.env("MBT_BASE_SHA", base);
    db.success(&["--docs-only"]);
  }

  let remote = Repo::new();
  remote.write("docs/notes.md", "the base of a dispatched run");
  remote.commit();
  let output = |root, args: &[&str]| Command::new("git").current_dir(root).args(args).output().unwrap();
  let head = output(remote.root(), &["rev-parse", "HEAD"]);
  let base = String::from_utf8(head.stdout).unwrap().trim().to_owned();
  db.command.env("MBT_BASE_SHA", &base);
  let (out, log) = db.run(&["--docs-only"]);
  assert_ne!(out.status.code(), Some(0), "a base that cannot be fetched stops the run");
  assert_eq!(log, "", "no command runs without the base");

  db.git(&["remote", "add", "origin", remote.root().to_str().unwrap()]);
  let commit = format!("{base}^{{commit}}");
  assert!(!output(db.root(), &["cat-file", "-e", &commit]).status.success());
  db.success(&["--docs-only"]);
  assert!(output(db.root(), &["cat-file", "-e", &commit]).status.success());
}

/// What reads `ledger/nodes.yaml` beyond the checks that a documentation-only run always had. Such a
/// change skips the fast-gates and check-tools jobs, so its own run must not lose one of these.
const LEDGER_CALLS: [&str; 6] = [
  "uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml",
  "uv run --with pyyaml python3 ledger/tools/pekko_baseline_test.py",
  "uv run --with pyyaml python3 ledger/tools/conditional_exclusion_test.py",
  "uv run --with pyyaml python3 ledger/tools/report_ledger_1to1_test.py",
  "uv run --with pyyaml python3 scripts/select_fast_gates_audit_test.py",
  "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask -- --exact \
   goal_complete_gate::tests::real_goal_documents_all_match_current_ledger_single_parse \
   crate_status_matrix::tests::every_group_of_this_repository_has_a_row_and_the_rows_add_up",
];

#[test]
fn a_docs_only_run_fails_with_each_ledger_check() {
  let mut db = Repo::new();
  db.command.env("GITHUB_ACTIONS", "true");
  let checks = [
    "uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check",
    "uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check",
    "uv run python3 ledger/tools/pekko_baseline.py check-refs",
    "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- goal-complete-gate --check-docs",
    GATES[2].1,
  ];
  for call in LEDGER_CALLS.into_iter().chain(checks) {
    db.command.env("FAIL_CALL", call);
    let (out, log) = db.run(&["--docs-only"]);
    require_call(&log, call);
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{call}\n{err}");
    assert!(err.contains("[FAIL] (docs) ") && err.contains("gate-stderr-marker"), "{call}\n{err}");
    assert!(!String::from_utf8_lossy(&out.stdout).contains("fast gates: ALL PASS"), "{call}");
  }
}

#[test]
fn a_docs_only_run_stops_before_the_gates_when_a_ledger_test_is_gone() {
  let mut db = Repo::new();
  db.command.env("GITHUB_ACTIONS", "true");
  db.git(&["rm", "-q", "ledger/tools/conditional_exclusion_test.py"]);
  let (out, log) = db.run(&["--docs-only"]);
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stderr).contains("LEDGER_NODES_TESTS names"));
  assert!(!log.contains(GATES[2].1), "{log}");
}
