// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs, path::Path};

use xtask_domain::{
  audit::{audit, Capture, Job, Step, FAST_GATES_AISLOP_JOB_NAME},
  derive::{self, Edges, Kind},
  evidence::{bound, RunBinding, VerifyError},
  graph::{combined, Inventory, Node},
  selection::{select, Change, Plan},
};

/// The shards of a run whose plan has two.
const CHECK_TOOLS_SHARD_JOB_NAMES: [&str; 2] = ["Run CI / check-tools (1)", "Run CI / check-tools (2)"];

fn added(path: &str) -> Change<'_> {
  Change {
    path,
    blob: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    regular: true,
    added: true,
    before: "0000000000000000000000000000000000000000",
  }
}

#[test]
fn shared_selector_core_does_not_depend_on_tool_targets() {
  let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
  let manifest = fs::read_to_string(manifest_dir.join("Cargo.toml")).unwrap();
  assert!(
    !manifest.contains("[dependencies]") && !manifest.contains("[build-dependencies]"),
    "xtask-domain must stay zero-dependency so the Shared selector core cannot depend on Tool crates"
  );

  let core_files = [
    "src/lib.rs",
    "src/selection.rs",
    "src/graph.rs",
    "src/derive.rs",
    "src/evidence.rs",
    "src/evidence_policy.rs",
    "src/audit.rs",
  ];
  let forbidden_imports =
    ["mod release", "mod merge_line", "crate::release", "crate::merge_line", "use release", "use merge_line"];
  for rel in core_files {
    let src = fs::read_to_string(manifest_dir.join(rel)).unwrap();
    for pat in forbidden_imports {
      assert!(!src.contains(pat), "{rel} must not reference Tool-only module `{pat}`");
    }
  }
}

#[test]
fn shared_selector_files_route_to_both_while_tool_targets_route_to_tools() {
  let shared_paths = [
    "tools/xtask/Cargo.toml",
    "tools/xtask/Cargo.lock",
    "tools/xtask/xtask-domain/Cargo.toml",
    "tools/xtask/xtask-domain/src/lib.rs",
    "tools/xtask/xtask-domain/src/selection.rs",
    "tools/xtask/xtask-domain/src/graph.rs",
    "tools/xtask/xtask-domain/src/derive.rs",
    "tools/xtask/xtask-domain/src/evidence.rs",
    "tools/xtask/xtask-domain/src/evidence_policy.rs",
    "tools/xtask/xtask-domain/src/audit.rs",
    "tools/xtask/xtask/Cargo.toml",
    "tools/xtask/xtask/src/main.rs",
    "tools/xtask/xtask/src/envelope.rs",
    "tools/xtask/xtask/src/evidence_audit.rs",
    "tools/xtask/xtask/src/augment.rs",
    "tools/xtask/xtask/src/syntax.rs",
  ];
  for path in shared_paths {
    let plan = select(&[added(path)]).unwrap();
    assert_eq!(plan.route, "both", "Shared path must route to both: {path}");
  }

  let tool_only_paths = [
    "tools/xtask/xtask-domain/src/release.rs",
    "tools/xtask/xtask-domain/src/merge_line.rs",
    "tools/xtask/xtask/src/merge_line.rs",
    "tools/xtask/xtask/src/bin/release.rs",
    "tools/xtask/xtask/tests/release.rs",
  ];
  for path in tool_only_paths {
    let plan = select(&[added(path)]).unwrap();
    assert_eq!(plan.route, "tools", "Isolated Tool target must route to tools: {path}");
  }
}

#[test]
fn combined_graph_widens_on_incomplete_or_cross_owner_consumer() {
  let tool = "tools/xtask/xtask-domain/src/release.rs";
  let product = "crates/fraktor-actor/src/lib.rs";
  let change = added(tool);
  let empty_base = Inventory { revision: "base", nodes: vec![], complete: true };
  let head_isolated = Inventory {
    revision: "head",
    nodes:    vec![
      Node {
        path:          tool,
        blob:          change.blob,
        dependencies:  vec!["tools/xtask/xtask/Cargo.toml"],
        generated:     vec![],
        registrations: vec![],
      },
      Node {
        path:          "tools/xtask/xtask/Cargo.toml",
        blob:          "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        dependencies:  vec![],
        generated:     vec![],
        registrations: vec![],
      },
    ],
    complete: true,
  };
  let (plan, complete) = combined(&[added(tool)], &empty_base, &head_isolated).unwrap();
  assert!(complete);
  assert_eq!(plan.route, "tools");

  let head_cross = Inventory {
    revision: "head",
    nodes:    vec![
      Node {
        path:          tool,
        blob:          change.blob,
        dependencies:  vec![product],
        generated:     vec![],
        registrations: vec![],
      },
      Node {
        path:          product,
        blob:          "cccccccccccccccccccccccccccccccccccccccc",
        dependencies:  vec![],
        generated:     vec![],
        registrations: vec![],
      },
    ],
    complete: true,
  };
  let (plan, complete) = combined(&[added(tool)], &empty_base, &head_cross).unwrap();
  assert!(complete);
  assert_eq!(plan.route, "both");

  let head_incomplete = Inventory { revision: "head", nodes: vec![], complete: false };
  let (plan, complete) = combined(&[added(tool)], &empty_base, &head_incomplete).unwrap();
  assert!(!complete);
  assert_eq!(plan.route, "both");
}

#[test]
fn derive_resolve_and_generated_edges() {
  assert_eq!(
    derive::resolve("tools/xtask/xtask/src/main.rs", "../Cargo.toml").as_deref(),
    Some("tools/xtask/xtask/Cargo.toml")
  );
  assert_eq!(derive::resolve("a.rs", "/abs/path"), None);
  assert_eq!(derive::resolve("a.rs", "../escape"), None);

  let mut files = BTreeMap::new();
  files.insert("src/a.rs".into(), "1".into());
  files.insert("lean/A.lean".into(), "2".into());
  let mut edges = Edges::new();
  derive::generated("tools/lean/targets/demo.json", &["src/*.rs"], &["lean/A.lean"], &files, &mut edges).unwrap();
  assert!(edges.contains(&("src/a.rs".into(), Kind::Generate, "lean/A.lean".into())));
  assert!(edges.contains(&("src/a.rs".into(), Kind::Register, "tools/lean/targets/demo.json".into())));
}

#[test]
fn pinned_model_consumer_preserves_tool_routing() {
  let model = "tools/xtask/xtask/merge_line.qnt";
  let model_blob = "03fb5b489b0e21e7d50ec6ef983913acbcd8b2dc";
  let reg = "quint-verify/merge_line.json";
  let reg_blob = "d349ba6c37ae8ca4b8651cfa9de3931472e17643";

  let addition = Change {
    path:    model,
    blob:    model_blob,
    regular: true,
    added:   true,
    before:  "0000000000000000000000000000000000000000",
  };
  let base = Inventory {
    revision: "base",
    nodes:    vec![Node {
      path:          reg,
      blob:          reg_blob,
      dependencies:  vec![],
      generated:     vec![],
      registrations: vec![],
    }],
    complete: true,
  };
  let head_pinned = Inventory {
    revision: "head",
    nodes:    vec![
      Node {
        path:          model,
        blob:          model_blob,
        dependencies:  vec![],
        generated:     vec![],
        registrations: vec![reg],
      },
      Node {
        path:          reg,
        blob:          reg_blob,
        dependencies:  vec![],
        generated:     vec![],
        registrations: vec![model],
      },
    ],
    complete: true,
  };
  let (plan, complete) = combined(&[addition], &base, &head_pinned).unwrap();
  assert!(complete);
  assert_eq!(plan.route, "tools");

  let head_unpinned_consumer = Inventory {
    revision: "head",
    nodes:    vec![
      Node {
        path:          model,
        blob:          model_blob,
        dependencies:  vec![],
        generated:     vec![],
        registrations: vec![reg],
      },
      Node {
        path:          reg,
        blob:          "ffffffffffffffffffffffffffffffffffffffff",
        dependencies:  vec![],
        generated:     vec![],
        registrations: vec![model],
      },
    ],
    complete: true,
  };
  let (plan, _) = combined(
    &[Change {
      path:    model,
      blob:    model_blob,
      regular: true,
      added:   true,
      before:  "0000000000000000000000000000000000000000",
    }],
    &Inventory { revision: "base", nodes: vec![], complete: true },
    &head_unpinned_consumer,
  )
  .unwrap();
  assert_eq!(plan.route, "both");

  let modified_direct = Change {
    path:    model,
    blob:    model_blob,
    regular: true,
    added:   false,
    before:  "1111111111111111111111111111111111111111",
  };
  assert_eq!(select(&[modified_direct]).unwrap().route, "both");
}

#[test]
fn evidence_run_binding_and_stage_filtering() {
  let binding = RunBinding {
    event:   "pull_request",
    base:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    head:    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    source:  Some("cccccccccccccccccccccccccccccccccccccccc"),
    parts:   3,
    shards:  7,
    run:     1,
    attempt: 1,
    stage:   "draft",
  };
  assert!(bound(binding, binding));
  assert!(!bound(binding, RunBinding { run: 0, ..binding }));
  assert!(!bound(binding, RunBinding { stage: "group", ..binding }));

  let mut plan = select(&[added("tools/xtask/xtask-domain/src/release.rs")]).unwrap();
  plan.apply_stage("draft", 1, false, false, false, false);
  assert!(plan.required.contains(&"fast-gates"));
  assert!(!plan.required.contains(&"tools-locked"));
}

#[test]
fn draft_attempt_one_excludes_docs_hygiene_while_retry_and_ready_require_it() {
  use xtask_domain::{
    audit::{audit, Capture, Check, Job},
    evidence::{verified, Row, VerifyError},
  };

  let base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  let source = "cccccccccccccccccccccccccccccccccccccccc";
  let binding = |stage: &'static str, attempt: u32| RunBinding {
    event: "pull_request",
    base,
    head,
    source: Some(source),
    parts: 0,
    shards: 0,
    run: 77,
    attempt,
    stage,
  };
  let mk_job =
    |name: &'static str, attempt: u32| Job { name, conclusion: "success", head, run: 77, attempt, steps: vec![] };

  // Draft PR attempt 1 with Markdown changes omits docs-ci/hygiene (skipped by docs-ci.yml).
  let mut draft_a1_plan = select(&[added("docs/guide.md")]).unwrap();
  draft_a1_plan.apply_stage("draft", 1, false, false, false, false);
  assert!(!draft_a1_plan.independent.contains(&"docs-ci/hygiene"));
  let draft_a1_capture = Capture {
    binding: binding("draft", 1),
    jobs:    vec![
      mk_job("Run CI / trusted-base", 1),
      mk_job("Run CI / candidate", 1),
      mk_job("Run CI / docs-check", 1),
    ],
    checks:  vec![Check { name: "Docs public hygiene", conclusion: "skipped", head, run: None, attempt: None }],
  };
  let rows = audit(&draft_a1_plan, &draft_a1_capture).unwrap();
  let borrowed: Vec<Row<'_>> = rows.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&draft_a1_plan, binding("draft", 1), &borrowed), Ok(()));

  // Mixed product + Markdown draft PR attempt 1 also omits docs-ci/hygiene.
  let mut mixed_a1_plan = select(&[added("crates/fraktor-actor-kernel/src/lib.rs"), added("README.md")]).unwrap();
  mixed_a1_plan.apply_stage("draft", 1, false, false, true, false);
  assert!(!mixed_a1_plan.independent.contains(&"docs-ci/hygiene"));

  // Draft PR attempt 2 retains docs-ci/hygiene and rejects skipped check.
  let mut draft_a2_plan = select(&[added("docs/guide.md")]).unwrap();
  draft_a2_plan.apply_stage("draft", 2, false, false, false, false);
  assert!(draft_a2_plan.independent.contains(&"docs-ci/hygiene"));
  let draft_a2_skipped = Capture {
    binding: binding("draft", 2),
    jobs:    vec![
      mk_job("Run CI / trusted-base", 2),
      mk_job("Run CI / candidate", 2),
      mk_job("Run CI / docs-check", 2),
    ],
    checks:  vec![Check { name: "Docs public hygiene", conclusion: "skipped", head, run: None, attempt: None }],
  };
  assert_eq!(audit(&draft_a2_plan, &draft_a2_skipped), Err(VerifyError::MissingObligation("docs-ci/hygiene".into())));
  let mut draft_a2_ok = draft_a2_skipped;
  draft_a2_ok.checks[0].conclusion = "success";
  assert!(audit(&draft_a2_plan, &draft_a2_ok).is_ok());

  // Ready PR attempt 1 retains docs-ci/hygiene and rejects skipped check.
  let mut ready_a1_plan = select(&[added("docs/guide.md")]).unwrap();
  ready_a1_plan.apply_stage("ready", 1, false, false, false, false);
  assert!(ready_a1_plan.independent.contains(&"docs-ci/hygiene"));
  let ready_a1_skipped = Capture {
    binding: binding("ready", 1),
    jobs:    vec![
      mk_job("Run CI / trusted-base", 1),
      mk_job("Run CI / candidate", 1),
      mk_job("Run CI / docs-check", 1),
    ],
    checks:  vec![Check { name: "Docs public hygiene", conclusion: "skipped", head, run: None, attempt: None }],
  };
  assert_eq!(audit(&ready_a1_plan, &ready_a1_skipped), Err(VerifyError::MissingObligation("docs-ci/hygiene".into())));
}

#[test]
fn independent_crates_selection_skips_heavy_jobs_and_unknown_prefix_fails_closed() {
  for path in [
    "crates/fraktor-stream-testkit/src/lib.rs",
    "crates/fraktor-stream-typed-kernel/src/lib.rs",
    "crates/fraktor-testkit/src/lib.rs",
    "crates/fraktor-testkit-typed/src/lib.rs",
  ] {
    let plan = select(&[added(path)]).unwrap();
    assert_eq!(plan.route, "product", "{path}");
    assert!(!plan.required.iter().any(|job| job.starts_with("heavy/")), "{path}: {:?}", plan.required);
  }
  let unknown = select(&[added("crates/fraktor-testkitfoo/src/lib.rs")]).unwrap();
  assert_eq!(unknown.route, "both");
  assert_eq!(unknown.required.iter().filter(|job| job.starts_with("heavy/")).count(), 5);
}

#[test]
fn audit_and_verified_enforce_steps_platforms_shards_and_binding() {
  use xtask_domain::{
    audit::{
      audit, normalize, Capture, Check, Job, Step, CHECK_JOB_NAME, CHECK_LINTS_JOB_NAME, CHECK_TESTS_JOB_NAME,
      MERGE_GROUP_PREFLIGHT_JOB_NAME, QUINT_SHARDS_STEP, SYN_CHECKER_STEP,
    },
    evidence::{verified, Row, VerifyError},
  };

  let base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  let source = "cccccccccccccccccccccccccccccccccccccccc";
  let binding = RunBinding {
    event: "pull_request",
    base,
    head,
    source: Some(source),
    parts: 2,
    shards: 3,
    run: 42,
    attempt: 1,
    stage: "ready",
  };
  let plan = select(&[added("crates/fraktor-actor-kernel/src/lib.rs")]).unwrap();
  let job = |name: &'static str, steps: Vec<Step<'static>>| Job {
    name,
    conclusion: "success",
    head,
    run: 42,
    attempt: 1,
    steps,
  };
  let skipped_job = |name: &'static str| Job { name, conclusion: "skipped", head, run: 42, attempt: 1, steps: vec![] };
  let full_capture = || Capture {
    binding,
    jobs: vec![
      job("Run CI / trusted-base", vec![]),
      job("Run CI / candidate", vec![]),
      job("Run CI / fast-gates", vec![]),
      job(FAST_GATES_AISLOP_JOB_NAME, vec![]),
      job(CHECK_JOB_NAME, vec![]),
      job(CHECK_LINTS_JOB_NAME, vec![Step { name: SYN_CHECKER_STEP, conclusion: "success" }]),
      job(CHECK_TESTS_JOB_NAME, vec![]),
      job(CHECK_TOOLS_SHARD_JOB_NAMES[0], vec![Step { name: QUINT_SHARDS_STEP, conclusion: "skipped" }]),
      job(CHECK_TOOLS_SHARD_JOB_NAMES[1], vec![Step { name: QUINT_SHARDS_STEP, conclusion: "success" }]),
      skipped_job(MERGE_GROUP_PREFLIGHT_JOB_NAME),
      skipped_job("Run CI / docs-check"),
      job("Run CI / windows", vec![]),
      job("Run CI / id-allocator", vec![]),
      job("Run CI / no-std-reentry", vec![]),
      job("Run CI / kernel-no-std", vec![
        Step { name: "kernel unit tests with the blocking waits (#950)", conclusion: "success" },
        Step { name: "execution host link check (#946)", conclusion: "success" },
        Step { name: "embedded link check (#1013)", conclusion: "success" },
        Step { name: "Count the clones per message with coverage", conclusion: "success" },
      ]),
      job("Run CI / execution-host-link-check", vec![]),
      job("Run CI / itf-cache-verify", vec![]),
      job("Run CI / itf-mbt (1)", vec![]),
      job("Run CI / itf-mbt (2)", vec![]),
      job("Run CI / itf-mbt (3)", vec![]),
      job("Run CI / itf-mbt (4)", vec![]),
      job("Run CI / itf-mbt-gate", vec![]),
      job("Run CI / quint-pr-checks", vec![]),
      job("Run CI / quint (mbt 1/2)", vec![]),
      job("Run CI / quint (mbt 2/2)", vec![]),
      job("Run CI / quint (mutants)", vec![]),
    ],
    checks: vec![],
  };

  let rows = audit(&plan, &full_capture()).unwrap();
  let borrowed: Vec<Row<'_>> = rows.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&plan, binding, &borrowed), Ok(()));

  // Legacy layout with quint shards domain (#2620) on check-tests also passes.
  let mut legacy_tests = full_capture();
  legacy_tests.jobs.retain(|j| !CHECK_TOOLS_SHARD_JOB_NAMES.contains(&j.name));
  legacy_tests
    .jobs
    .iter_mut()
    .find(|j| j.name == CHECK_TESTS_JOB_NAME)
    .unwrap()
    .steps
    .push(Step { name: QUINT_SHARDS_STEP, conclusion: "success" });
  assert!(audit(&plan, &legacy_tests).is_ok());

  // Steps placed only on Run CI / check do not satisfy check-lints / check-tools obligations.
  let mut wrong_job_steps = full_capture();
  wrong_job_steps.jobs.retain(|j| j.name != CHECK_LINTS_JOB_NAME && !CHECK_TOOLS_SHARD_JOB_NAMES.contains(&j.name));
  wrong_job_steps.jobs.iter_mut().find(|j| j.name == CHECK_JOB_NAME).unwrap().steps =
    vec![Step { name: SYN_CHECKER_STEP, conclusion: "success" }, Step {
      name:       QUINT_SHARDS_STEP,
      conclusion: "success",
    }];
  assert_eq!(audit(&plan, &wrong_job_steps), Err(VerifyError::MissingObligation("syn_checker".into())));

  // Missing syn checker step on check-lints fails.
  let mut no_syn = full_capture();
  no_syn.jobs.iter_mut().find(|j| j.name == CHECK_LINTS_JOB_NAME).unwrap().steps.clear();
  assert_eq!(audit(&plan, &no_syn), Err(VerifyError::MissingObligation("syn_checker".into())));

  // The shard that skips the quint step does not satisfy its obligation for the other shard.
  let mut only_skipped = full_capture();
  only_skipped.jobs.retain(|j| j.name != CHECK_TOOLS_SHARD_JOB_NAMES[1]);
  assert_eq!(audit(&plan, &only_skipped), Err(VerifyError::MissingObligation("quint-shards".into())));

  // Nor does a job name outside the shards that a matrix can have.
  let mut unknown_shard = full_capture();
  unknown_shard.jobs.iter_mut().find(|j| j.name == CHECK_TOOLS_SHARD_JOB_NAMES[1]).unwrap().name =
    "Run CI / check-tools (17)";
  assert_eq!(audit(&plan, &unknown_shard), Err(VerifyError::MissingObligation("quint-shards".into())));

  // A shard that fails without the quint step fails under its own name.
  let mut failed_shard = full_capture();
  failed_shard.jobs.iter_mut().find(|j| j.name == CHECK_TOOLS_SHARD_JOB_NAMES[0]).unwrap().conclusion = "failure";
  assert_eq!(audit(&plan, &failed_shard), Err(VerifyError::FailedObligation(CHECK_TOOLS_SHARD_JOB_NAMES[0].into())));

  // Failed quint shards domain (#2620) step on check-tools fails.
  let mut bad_qsd = full_capture();
  bad_qsd.jobs.iter_mut().find(|j| j.name == CHECK_TOOLS_SHARD_JOB_NAMES[1]).unwrap().steps[0].conclusion = "failure";
  assert_eq!(audit(&plan, &bad_qsd), Err(VerifyError::FailedObligation("quint-shards".into())));

  // Failed check-lints job without steps still fails audit.
  let mut failed_lints = full_capture();
  let lints = failed_lints.jobs.iter_mut().find(|j| j.name == CHECK_LINTS_JOB_NAME).unwrap();
  lints.conclusion = "failure";
  lints.steps.clear();
  assert_eq!(audit(&plan, &failed_lints), Err(VerifyError::FailedObligation(CHECK_LINTS_JOB_NAME.into())));

  // Missing macOS execution-host platform fails.
  let mut no_mac = full_capture();
  no_mac.jobs.retain(|j| j.name != "Run CI / execution-host-link-check");
  assert_eq!(audit(&plan, &no_mac), Err(VerifyError::MissingExecutionHostPlatform("macos-15-intel")));

  // Skipped required macOS execution-host platform still fails.
  let mut skipped_mac = full_capture();
  skipped_mac
    .jobs
    .iter_mut()
    .find(|j| j.name == "Run CI / execution-host-link-check")
    .unwrap()
    .conclusion = "skipped";
  assert_eq!(audit(&plan, &skipped_mac), Err(VerifyError::MissingExecutionHostPlatform("macos-15-intel")));

  // Missing shard fails shard count check.
  let mut missing_shard = full_capture();
  missing_shard.jobs.retain(|j| j.name != "Run CI / quint (mbt 2/2)");
  assert_eq!(audit(&plan, &missing_shard), Err(VerifyError::InvalidShardCount { expected: 3, actual: 2 }));

  // Wrong matrix parts count fails.
  let mut wrong_parts = full_capture();
  wrong_parts.binding.parts = 3;
  assert_eq!(audit(&plan, &wrong_parts), Err(VerifyError::InvalidMatrixParts { expected: 3, actual: 2 }));

  // Wrong run/attempt binding on a job fails as unbound-row.
  let mut wrong_run = full_capture();
  wrong_run.jobs[0].attempt = 2;
  assert_eq!(audit(&plan, &wrong_run), Err(VerifyError::UnboundRow("trusted-base".into())));

  // Independent Docs CI check with mismatched head fails.
  let mut docs_plan = select(&[added("docs/guide.md")]).unwrap();
  docs_plan.apply_stage("ready", 1, false, false, false, false);
  let bad_docs = Capture {
    binding,
    jobs: vec![
      job("Run CI / trusted-base", vec![]),
      job("Run CI / candidate", vec![]),
      job("Run CI / docs-check", vec![]),
    ],
    checks: vec![Check {
      name:       "Docs public hygiene",
      conclusion: "success",
      head:       base,
      run:        None,
      attempt:    None,
    }],
  };
  let normalized = normalize(&bad_docs).unwrap();
  let borrowed: Vec<Row<'_>> = normalized.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&docs_plan, binding, &borrowed), Err(VerifyError::UnboundRow("docs-ci/hygiene".into())));
}

#[test]
fn audit_allows_skipped_unrequired_jobs_and_rejects_skipped_required_or_failed_unrequired() {
  use xtask_domain::{
    audit::{
      audit, Capture, Check, Job, Step, CHECK_JOB_NAME, CHECK_LINTS_JOB_NAME, CHECK_TOOLS_JOB_NAME,
      MERGE_GROUP_PREFLIGHT_JOB_NAME, QUINT_SHARDS_STEP, SYN_CHECKER_STEP,
    },
    evidence::VerifyError,
  };

  let base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  let source = "cccccccccccccccccccccccccccccccccccccccc";
  let mk_job = |name: &'static str, conclusion: &'static str, steps: Vec<Step<'static>>| Job {
    name,
    conclusion,
    head,
    run: 99,
    attempt: 1,
    steps,
  };

  // Draft PR with skipped heavy/check/quint/unmapped jobs passes.
  let draft_binding = RunBinding {
    event: "pull_request",
    base,
    head,
    source: Some(source),
    parts: 0,
    shards: 0,
    run: 99,
    attempt: 1,
    stage: "draft",
  };
  let mut draft_plan = select(&[added("crates/fraktor-actor-kernel/src/lib.rs")]).unwrap();
  draft_plan.apply_stage("draft", 1, false, false, false, false);
  let draft_capture = Capture {
    binding: draft_binding,
    jobs:    vec![
      mk_job("Run CI / trusted-base", "success", vec![]),
      mk_job("Run CI / candidate", "success", vec![]),
      mk_job("Run CI / fast-gates", "success", vec![]),
      mk_job(FAST_GATES_AISLOP_JOB_NAME, "success", vec![]),
      mk_job(CHECK_JOB_NAME, "skipped", vec![]),
      mk_job(CHECK_LINTS_JOB_NAME, "skipped", vec![]),
      mk_job(CHECK_TOOLS_JOB_NAME, "skipped", vec![]),
      mk_job("Run CI / windows", "skipped", vec![]),
      mk_job("Run CI / execution-host-link-check", "skipped", vec![]),
      mk_job("Run CI / quint (mbt 1/2)", "skipped", vec![]),
      mk_job("Run CI / bug-pr-mbt", "skipped", vec![]),
    ],
    checks:  vec![Check { name: "Website check", conclusion: "skipped", head, run: None, attempt: None }],
  };
  assert!(audit(&draft_plan, &draft_capture).is_ok());

  // Skipped required fast-gates on draft PR fails.
  let mut draft_skipped_fg = draft_capture.clone();
  draft_skipped_fg.jobs[2].conclusion = "skipped";
  assert_eq!(audit(&draft_plan, &draft_skipped_fg), Err(VerifyError::MissingObligation("fast-gates".into())));

  // A half of the fast gates that was skipped, missing or run by another attempt fails them.
  let failed = Err(VerifyError::FailedObligation("fast-gates".into()));
  let mut skipped_half = draft_capture.clone();
  skipped_half.jobs[3].conclusion = "skipped";
  assert_eq!(audit(&draft_plan, &skipped_half), failed);
  let mut other_attempt = draft_capture.clone();
  other_attempt.jobs[3].attempt = 2;
  assert_eq!(audit(&draft_plan, &other_attempt), failed);
  let mut missing_half = draft_capture.clone();
  missing_half.jobs.remove(3);
  assert_eq!(audit(&draft_plan, &missing_half), failed);

  // Failed unrequired job on draft PR still fails.
  let mut draft_failed_extra = draft_capture;
  draft_failed_extra.jobs[4].conclusion = "failure";
  assert_eq!(audit(&draft_plan, &draft_failed_extra), Err(VerifyError::FailedObligation("check".into())));

  // Path-filtered stream testkit PR with skipped heavy jobs AND legitimately skipped check-tools
  // passes.
  let ready_binding = RunBinding { stage: "ready", ..draft_binding };
  let mut testkit_plan = select(&[added("crates/fraktor-stream-testkit/src/lib.rs")]).unwrap();
  testkit_plan.apply_stage("ready", 1, false, false, false, false);
  assert!(!testkit_plan.required.contains(&"quint-shards"));
  let testkit_capture = Capture {
    binding: ready_binding,
    jobs:    vec![
      mk_job("Run CI / trusted-base", "success", vec![]),
      mk_job("Run CI / candidate", "success", vec![]),
      mk_job("Run CI / fast-gates", "success", vec![]),
      mk_job(FAST_GATES_AISLOP_JOB_NAME, "success", vec![]),
      mk_job(CHECK_JOB_NAME, "success", vec![]),
      mk_job(CHECK_LINTS_JOB_NAME, "success", vec![Step { name: SYN_CHECKER_STEP, conclusion: "success" }]),
      mk_job(CHECK_TOOLS_JOB_NAME, "skipped", vec![]),
      mk_job("Run CI / windows", "success", vec![]),
      mk_job("Run CI / id-allocator", "success", vec![]),
      mk_job("Run CI / no-std-reentry", "skipped", vec![]),
      mk_job("Run CI / kernel-no-std", "skipped", vec![]),
      mk_job("Run CI / execution-host-link-check", "skipped", vec![]),
      mk_job("Run CI / itf-cache-verify", "success", vec![]),
      mk_job("Run CI / itf-mbt (1)", "success", vec![]),
      mk_job("Run CI / itf-mbt (2)", "success", vec![]),
      mk_job("Run CI / itf-mbt (3)", "success", vec![]),
      mk_job("Run CI / itf-mbt (4)", "success", vec![]),
      mk_job("Run CI / itf-mbt-gate", "success", vec![]),
    ],
    checks:  vec![],
  };
  assert!(audit(&testkit_plan, &testkit_capture).is_ok());

  // When check-tools is selected (e.g. build.rs touched), skipping check-tools fails with missing
  // quint-shards.
  let mut testkit_with_tools_plan =
    select(&[added("crates/fraktor-stream-testkit/src/lib.rs"), added("crates/fraktor-stream-testkit/build.rs")]).unwrap();
  testkit_with_tools_plan.apply_stage("ready", 1, false, false, true, false);
  assert!(testkit_with_tools_plan.required.contains(&"quint-shards"));
  assert_eq!(
    audit(&testkit_with_tools_plan, &testkit_capture),
    Err(VerifyError::MissingObligation("quint-shards".into()))
  );

  // Even when check-tools is optional, a failed check-tools job still fails audit.
  let mut failed_optional_tools = testkit_capture.clone();
  let tools_job = failed_optional_tools.jobs.iter_mut().find(|j| j.name == CHECK_TOOLS_JOB_NAME).unwrap();
  tools_job.name = CHECK_TOOLS_SHARD_JOB_NAMES[1];
  tools_job.conclusion = "failure";
  tools_job.steps = vec![Step { name: QUINT_SHARDS_STEP, conclusion: "failure" }];
  assert_eq!(audit(&testkit_plan, &failed_optional_tools), Err(VerifyError::FailedObligation("quint-shards".into())));

  // On a ready PR, merge-group-preflight cannot substitute for check-lints's syn checker step.
  let mut wrong_event_syn = testkit_capture;
  wrong_event_syn.jobs.iter_mut().find(|j| j.name == CHECK_LINTS_JOB_NAME).unwrap().steps.clear();
  wrong_event_syn.jobs.push(mk_job(MERGE_GROUP_PREFLIGHT_JOB_NAME, "success", vec![Step {
    name:       SYN_CHECKER_STEP,
    conclusion: "success",
  }]));
  assert_eq!(audit(&testkit_plan, &wrong_event_syn), Err(VerifyError::MissingObligation("syn_checker".into())));
}

#[test]
fn audit_enforces_merge_group_pipeline_obligations() {
  use xtask_domain::{
    audit::{
      audit, Capture, Check, Job, Step, CHECK_JOB_NAME, CHECK_LINTS_JOB_NAME, CHECK_TESTS_JOB_NAME,
      CHECK_TOOLS_JOB_NAME, MERGE_GROUP_PREFLIGHT_JOB_NAME, MERGE_GROUP_TESTS_GATE_JOB_NAME,
      MERGE_GROUP_TESTS_JOB_NAME, SYN_CHECKER_STEP,
    },
    evidence::{verified, Row, VerifyError},
  };

  let base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  let group_binding = RunBinding {
    event: "merge_group",
    base,
    head,
    source: None,
    parts: 0,
    shards: 0,
    run: 101,
    attempt: 1,
    stage: "group",
  };
  let mk_job = |name: &'static str, conclusion: &'static str, steps: Vec<Step<'static>>| Job {
    name,
    conclusion,
    head,
    run: 101,
    attempt: 1,
    steps,
  };

  let mut product_plan = select(&[added("crates/fraktor-actor-kernel/src/lib.rs")]).unwrap();
  product_plan.apply_stage("group", 1, false, false, false, false);
  assert_eq!(product_plan.required, vec![
    "trusted-base",
    "candidate",
    "fast-gates",
    "merge-group-preflight",
    "syn_checker",
    "merge-group-tests",
  ]);

  let mut both_plan = select(&[added("tools/xtask/xtask-domain/src/selection.rs")]).unwrap();
  both_plan.apply_stage("group", 1, false, false, true, false);
  assert!(both_plan.required.contains(&"tools-locked"));
  assert!(both_plan.required.contains(&"merge-group-preflight"));
  assert!(both_plan.required.contains(&"merge-group-tests"));
  assert!(!both_plan.required.contains(&"check"));
  assert!(!both_plan.required.contains(&"quint-end"));

  let group_capture = Capture {
    binding: group_binding,
    jobs:    vec![
      mk_job("Run CI / trusted-base", "success", vec![]),
      mk_job("Run CI / candidate", "success", vec![]),
      mk_job("Run CI / fast-gates", "success", vec![]),
      mk_job(FAST_GATES_AISLOP_JOB_NAME, "success", vec![]),
      mk_job(MERGE_GROUP_PREFLIGHT_JOB_NAME, "success", vec![Step {
        name:       SYN_CHECKER_STEP,
        conclusion: "success",
      }]),
      mk_job("Run CI / merge-group-tests (1)", "success", vec![]),
      mk_job("Run CI / merge-group-tests (2)", "success", vec![]),
      mk_job("Run CI / merge-group-tests (3)", "success", vec![]),
      mk_job("Run CI / merge-group-tests (4)", "success", vec![]),
      mk_job(MERGE_GROUP_TESTS_GATE_JOB_NAME, "success", vec![]),
      mk_job(CHECK_JOB_NAME, "skipped", vec![]),
      mk_job(CHECK_TESTS_JOB_NAME, "skipped", vec![]),
      mk_job(CHECK_LINTS_JOB_NAME, "skipped", vec![]),
      mk_job(CHECK_TOOLS_JOB_NAME, "skipped", vec![]),
      mk_job("Run CI / docs-check", "skipped", vec![]),
      mk_job("Run CI / windows", "skipped", vec![]),
      mk_job("Run CI / id-allocator", "skipped", vec![]),
      mk_job("Run CI / execution-host-link-check", "skipped", vec![]),
      mk_job("Run CI / quint-parts", "skipped", vec![]),
      mk_job("Run CI / quint (mbt 1/2)", "skipped", vec![]),
    ],
    checks:  vec![],
  };
  let rows = audit(&product_plan, &group_capture).unwrap();
  let borrowed: Vec<Row<'_>> = rows.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&product_plan, group_binding, &borrowed), Ok(()));

  // Missing merge-group-preflight is rejected.
  let mut no_preflight = group_capture.clone();
  no_preflight.jobs.retain(|j| j.name != MERGE_GROUP_PREFLIGHT_JOB_NAME);
  assert_eq!(audit(&product_plan, &no_preflight), Err(VerifyError::MissingObligation("merge-group-preflight".into())));

  // Failed merge-group-preflight without steps is rejected.
  let mut failed_preflight = group_capture.clone();
  let pf = failed_preflight.jobs.iter_mut().find(|j| j.name == MERGE_GROUP_PREFLIGHT_JOB_NAME).unwrap();
  pf.conclusion = "failure";
  pf.steps.clear();
  assert_eq!(
    audit(&product_plan, &failed_preflight),
    Err(VerifyError::FailedObligation("merge-group-preflight".into()))
  );

  // merge-group-preflight without syn checker step is rejected (check-lints cannot substitute).
  let mut no_syn = group_capture.clone();
  no_syn.jobs.iter_mut().find(|j| j.name == MERGE_GROUP_PREFLIGHT_JOB_NAME).unwrap().steps.clear();
  no_syn.jobs.iter_mut().find(|j| j.name == CHECK_LINTS_JOB_NAME).unwrap().conclusion = "success";
  no_syn.jobs.iter_mut().find(|j| j.name == CHECK_LINTS_JOB_NAME).unwrap().steps =
    vec![Step { name: SYN_CHECKER_STEP, conclusion: "success" }];
  assert_eq!(audit(&product_plan, &no_syn), Err(VerifyError::MissingObligation("syn_checker".into())));

  // Without any one of its shards, merge-group-tests is rejected, and the shard is named.
  for shard in ["1", "2", "3", "4"] {
    let name = format!("Run CI / merge-group-tests ({shard})");
    let row = format!("merge-group-tests:{shard}");
    let mut missing = group_capture.clone();
    missing.jobs.retain(|j| j.name != name);
    assert_eq!(audit(&product_plan, &missing), Err(VerifyError::MissingObligation(row.clone())));
    for conclusion in ["skipped", "failure", "cancelled"] {
      let mut bad = group_capture.clone();
      bad.jobs.iter_mut().find(|j| j.name == name).unwrap().conclusion = conclusion;
      let expected = if conclusion == "skipped" {
        VerifyError::MissingObligation(row.clone())
      } else {
        VerifyError::FailedObligation(row.clone())
      };
      assert_eq!(audit(&product_plan, &bad), Err(expected), "{conclusion}");
    }
  }

  // Both of the last two shards gone look like a run with two shards. Only the gate job, which
  // compares the shards with the plan, tells it apart, so its absence is rejected too.
  let mut half = group_capture.clone();
  half.jobs.retain(|j| !matches!(j.name, "Run CI / merge-group-tests (3)" | "Run CI / merge-group-tests (4)"));
  assert!(audit(&product_plan, &half).is_ok());
  for conclusion in ["skipped", "failure"] {
    let mut stopped = half.clone();
    stopped.jobs.iter_mut().find(|j| j.name == MERGE_GROUP_TESTS_GATE_JOB_NAME).unwrap().conclusion = conclusion;
    let gate = "merge-group-tests-gate".to_owned();
    let expected = if conclusion == "skipped" {
      VerifyError::MissingObligation(gate)
    } else {
      VerifyError::FailedObligation(gate)
    };
    assert_eq!(audit(&product_plan, &stopped), Err(expected));
  }
  let mut no_gate = group_capture.clone();
  no_gate.jobs.retain(|j| j.name != MERGE_GROUP_TESTS_GATE_JOB_NAME);
  assert_eq!(audit(&product_plan, &no_gate), Err(VerifyError::MissingObligation("merge-group-tests-gate".into())));

  // Unexpanded merge-group-tests without shards cannot satisfy merge-group-tests.
  let mut unexpanded = group_capture.clone();
  unexpanded.jobs.retain(|j| !j.name.starts_with("Run CI / merge-group-tests ("));
  unexpanded.jobs.push(mk_job(MERGE_GROUP_TESTS_JOB_NAME, "success", vec![]));
  assert_eq!(audit(&product_plan, &unexpanded), Err(VerifyError::MissingObligation("merge-group-tests".into())));

  // A fifth shard asks for all eight, and there is no seventeenth.
  let mut fifth = group_capture.clone();
  fifth.jobs.push(mk_job("Run CI / merge-group-tests (5)", "success", vec![]));
  assert_eq!(audit(&product_plan, &fifth), Err(VerifyError::MissingObligation("merge-group-tests:6".into())));
  for name in ["Run CI / merge-group-tests (6)", "Run CI / merge-group-tests (7)", "Run CI / merge-group-tests (8)"] {
    fifth.jobs.push(mk_job(name, "success", vec![]));
  }
  assert!(audit(&product_plan, &fifth).is_ok());
  let mut unknown_shard = group_capture.clone();
  unknown_shard.jobs.push(mk_job("Run CI / merge-group-tests (17)", "success", vec![]));
  assert_eq!(audit(&product_plan, &unknown_shard), Err(VerifyError::FailedObligation("merge-group-tests:17".into())));
  let mut forged_rows = borrowed;
  forged_rows.push(Row { obligation: "merge-group-tests:17", binding: group_binding, passed: true });
  assert_eq!(
    verified(&product_plan, group_binding, &forged_rows),
    Err(VerifyError::MalformedShard("merge-group-tests:17".into()))
  );

  // Missing fast-gates on merge_group is rejected.
  let mut no_fg = group_capture;
  no_fg.jobs.retain(|j| j.name != "Run CI / fast-gates");
  assert_eq!(audit(&product_plan, &no_fg), Err(VerifyError::MissingObligation("fast-gates".into())));

  // Docs-only merge_group requires docs-check and omits merge-group pipeline jobs.
  let mut docs_plan = select(&[added("docs/guide.md")]).unwrap();
  docs_plan.apply_stage("group", 1, false, false, false, false);
  assert_eq!(docs_plan.required, vec!["trusted-base", "candidate", "docs-check"]);
  let docs_capture = Capture {
    binding: group_binding,
    jobs:    vec![
      mk_job("Run CI / trusted-base", "success", vec![]),
      mk_job("Run CI / candidate", "success", vec![]),
      mk_job("Run CI / docs-check", "success", vec![]),
      mk_job("Run CI / fast-gates", "skipped", vec![]),
      mk_job(MERGE_GROUP_PREFLIGHT_JOB_NAME, "skipped", vec![]),
      mk_job(MERGE_GROUP_TESTS_JOB_NAME, "skipped", vec![]),
    ],
    checks:  vec![Check { name: "Docs public hygiene", conclusion: "success", head, run: None, attempt: None }],
  };
  assert!(audit(&docs_plan, &docs_capture).is_ok());
}

#[test]
fn normalize_preserves_check_provenance_and_blocks_forged_primary_obligations() {
  use xtask_domain::{
    audit::{audit, normalize, Capture, Check},
    evidence::{verified, Row, VerifyError},
  };

  let base = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
  let source = "cccccccccccccccccccccccccccccccccccccccc";
  let binding = RunBinding {
    event: "pull_request",
    base,
    head,
    source: Some(source),
    parts: 0,
    shards: 0,
    run: 88,
    attempt: 2,
    stage: "ready",
  };
  let mut docs_plan = select(&[added("docs/guide.md")]).unwrap();
  docs_plan.apply_stage("ready", 2, false, false, false, false);

  // Head-only checks (missing run/attempt) must not satisfy run-scoped primary obligations.
  let unverified_primary = Capture {
    binding,
    jobs: vec![],
    checks: vec![
      Check { name: "Run CI / trusted-base", conclusion: "success", head, run: None, attempt: None },
      Check { name: "Run CI / candidate", conclusion: "success", head, run: None, attempt: None },
      Check { name: "Run CI / docs-check", conclusion: "success", head, run: None, attempt: None },
      Check { name: "Docs public hygiene", conclusion: "success", head, run: None, attempt: None },
    ],
  };
  let rows = normalize(&unverified_primary).unwrap();
  assert_eq!(rows[0].obligation, "trusted-base");
  assert_eq!(rows[0].binding.run, 0);
  assert_eq!(rows[0].binding.attempt, 0);
  assert_eq!(rows[3].obligation, "docs-ci/hygiene");
  assert_eq!(rows[3].binding.run, 88);
  assert_eq!(rows[3].binding.attempt, 2);
  let borrowed: Vec<Row<'_>> = rows.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&docs_plan, binding, &borrowed), Err(VerifyError::UnboundRow("trusted-base".into())));
  assert_eq!(audit(&docs_plan, &unverified_primary), Err(VerifyError::UnboundRow("trusted-base".into())));

  // Earlier run on the same head cannot forge primary obligations.
  let stale_run = Capture {
    binding,
    jobs: vec![],
    checks: vec![
      Check { name: "Run CI / trusted-base", conclusion: "success", head, run: Some(87), attempt: Some(2) },
      Check { name: "Run CI / candidate", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / docs-check", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Docs public hygiene", conclusion: "success", head, run: None, attempt: None },
    ],
  };
  assert_eq!(audit(&docs_plan, &stale_run), Err(VerifyError::UnboundRow("trusted-base".into())));

  // Earlier attempt on the same run and head cannot forge primary obligations.
  let stale_attempt = Capture {
    binding,
    jobs: vec![],
    checks: vec![
      Check { name: "Run CI / trusted-base", conclusion: "success", head, run: Some(88), attempt: Some(1) },
      Check { name: "Run CI / candidate", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / docs-check", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Docs public hygiene", conclusion: "success", head, run: None, attempt: None },
    ],
  };
  assert_eq!(audit(&docs_plan, &stale_attempt), Err(VerifyError::UnboundRow("trusted-base".into())));

  // Partial provenance (run without attempt) cannot forge primary obligations.
  let partial_provenance = Capture {
    binding,
    jobs: vec![],
    checks: vec![
      Check { name: "Run CI / trusted-base", conclusion: "success", head, run: Some(88), attempt: None },
      Check { name: "Run CI / candidate", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / docs-check", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Docs public hygiene", conclusion: "success", head, run: None, attempt: None },
    ],
  };
  assert_eq!(audit(&docs_plan, &partial_provenance), Err(VerifyError::UnboundRow("trusted-base".into())));

  // Explicit mismatched provenance on an independent check is also preserved and rejected.
  let stale_independent = Capture {
    binding,
    jobs: vec![],
    checks: vec![
      Check { name: "Run CI / trusted-base", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / candidate", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / docs-check", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Docs public hygiene", conclusion: "success", head, run: Some(87), attempt: Some(2) },
    ],
  };
  assert_eq!(audit(&docs_plan, &stale_independent), Err(VerifyError::UnboundRow("docs-ci/hygiene".into())));

  // Verified matching provenance on primary checks plus head-bound independent check passes.
  let verified_provenance = Capture {
    binding,
    jobs: vec![],
    checks: vec![
      Check { name: "Run CI / trusted-base", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / candidate", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Run CI / docs-check", conclusion: "success", head, run: Some(88), attempt: Some(2) },
      Check { name: "Docs public hygiene", conclusion: "success", head, run: None, attempt: None },
    ],
  };
  assert!(audit(&docs_plan, &verified_provenance).is_ok());
}

#[test]
fn fast_gates_from_checks_needs_the_aislop_check_of_the_same_run() {
  use xtask_domain::audit::Check;

  let mut plan = select(&[added("tools/xtask/xtask-domain/src/release.rs")]).unwrap();
  plan.apply_stage("draft", 1, false, false, false, false);
  let check = |name, conclusion| Check { name, conclusion, head: HEAD, run: Some(3018), attempt: Some(1) };
  let audited = |aislop: Option<Check<'static>>| {
    let mut checks = vec![
      check("Run CI / trusted-base", "success"),
      check("Run CI / candidate", "success"),
      check("Run CI / fast-gates", "success"),
    ];
    checks.extend(aislop);
    audit(&plan, &Capture { binding: cached_mbt_binding("pull_request", "draft"), jobs: vec![], checks }).map(|_| ())
  };
  let aislop = check(FAST_GATES_AISLOP_JOB_NAME, "success");
  assert_eq!(audited(Some(aislop.clone())), Ok(()));

  let gates_failed = Err(VerifyError::FailedObligation("fast-gates".into()));
  assert_eq!(audited(None), gates_failed, "missing");
  for (other, case) in [
    (Check { conclusion: "skipped", ..aislop.clone() }, "skipped"),
    (Check { conclusion: "failure", ..aislop.clone() }, "failure"),
    (Check { head: "dddddddddddddddddddddddddddddddddddddddd", ..aislop.clone() }, "other head"),
    (Check { run: Some(3017), ..aislop.clone() }, "other run"),
    (Check { attempt: Some(2), ..aislop.clone() }, "other attempt"),
    (Check { run: None, attempt: None, ..aislop.clone() }, "no provenance"),
  ] {
    assert_eq!(audited(Some(other)), gates_failed, "{case}");
  }
}

const HEAD: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn cached_mbt_binding(event: &'static str, stage: &'static str) -> RunBinding<'static> {
  RunBinding {
    event,
    base: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    head: HEAD,
    source: (event == "pull_request").then_some("cccccccccccccccccccccccccccccccccccccccc"),
    parts: 0,
    shards: 0,
    run: 3018,
    attempt: 1,
    stage,
  }
}

fn job_of(name: &'static str, conclusion: &'static str) -> Job<'static> {
  Job { name, conclusion, head: HEAD, run: 3018, attempt: 1, steps: vec![] }
}

/// A Ready product pull request as `ci.yml` runs it since #2925: `itf-mbt` runs and every live
/// Quint job is skipped.
fn ready_product_capture() -> Capture<'static> {
  let mut lints = job_of("Run CI / check-lints", "success");
  lints.steps.push(Step { name: "syn checker", conclusion: "success" });
  Capture {
    binding: cached_mbt_binding("pull_request", "ready"),
    jobs:    vec![
      job_of("Run CI / trusted-base", "success"),
      job_of("Run CI / candidate", "success"),
      job_of("Run CI / fast-gates", "success"),
      job_of(FAST_GATES_AISLOP_JOB_NAME, "success"),
      job_of("Run CI / check", "success"),
      lints,
      job_of("Run CI / check-tools", "skipped"),
      job_of("Run CI / windows", "success"),
      job_of("Run CI / id-allocator", "success"),
      job_of("Run CI / itf-cache-verify", "success"),
      job_of("Run CI / itf-mbt (1)", "success"),
      job_of("Run CI / itf-mbt (2)", "success"),
      job_of("Run CI / itf-mbt (3)", "success"),
      job_of("Run CI / itf-mbt (4)", "success"),
      job_of("Run CI / itf-mbt-gate", "success"),
      job_of("Run CI / quint-pr-checks", "skipped"),
      job_of("Run CI / quint-parts", "skipped"),
      job_of("Run CI / quint", "skipped"),
    ],
    checks:  vec![],
  }
}

fn ready_product_plan(quint_pr_checks: bool) -> Plan {
  let mut plan = select(&[added("crates/fraktor-stream-testkit/src/lib.rs")]).unwrap();
  plan.apply_stage("ready", 1, false, false, false, quint_pr_checks);
  plan
}

fn conclude(capture: &mut Capture<'static>, name: &str, conclusion: &'static str) {
  capture.jobs.iter_mut().find(|job| job.name == name).unwrap().conclusion = conclusion;
}

#[test]
fn ready_product_pr_accepts_cached_itf_mbt_and_rejects_it_missing_skipped_or_failed() {
  use xtask_domain::{
    audit::NormalizedRow,
    evidence::{verified, Row},
  };

  let plan = ready_product_plan(false);
  assert!(plan.required.contains(&"itf-mbt"));
  assert!(!plan.required.contains(&"quint-end"));
  let accepted = ready_product_capture();
  let rows = audit(&plan, &accepted).unwrap();
  let shards: Vec<_> = rows.iter().filter(|row| row.obligation.starts_with("itf-mbt:") && row.passed).collect();
  assert_eq!(shards.iter().map(|row| row.obligation.as_str()).collect::<Vec<_>>(), [
    "itf-mbt:1",
    "itf-mbt:2",
    "itf-mbt:3",
    "itf-mbt:4"
  ]);

  // GitHub reports a matrix job that it skips once, without a shard. A success under that name is no
  // evidence of a shard.
  let missing = Err(VerifyError::MissingObligation("itf-mbt".into()));
  let mut absent = accepted.clone();
  absent.jobs.retain(|job| !job.name.starts_with("Run CI / itf-mbt"));
  assert_eq!(audit(&plan, &absent), missing);
  for conclusion in ["skipped", "success"] {
    let mut unexpanded = absent.clone();
    unexpanded.jobs.push(job_of("Run CI / itf-mbt", conclusion));
    assert_eq!(audit(&plan, &unexpanded), missing, "{conclusion}");
  }

  for (name, obligation) in [
    ("Run CI / itf-mbt (1)", "itf-mbt:1"),
    ("Run CI / itf-mbt (2)", "itf-mbt:2"),
    ("Run CI / itf-mbt (3)", "itf-mbt:3"),
    ("Run CI / itf-mbt-gate", "itf-mbt-gate"),
    ("Run CI / itf-cache-verify", "itf-cache-verify"),
  ] {
    let missing_shard = Err(VerifyError::MissingObligation(obligation.into()));
    let mut one_shard = accepted.clone();
    conclude(&mut one_shard, name, "skipped");
    assert_eq!(audit(&plan, &one_shard), missing_shard);
    one_shard.jobs.retain(|job| job.name != name);
    assert_eq!(audit(&plan, &one_shard), missing_shard);
    for conclusion in ["failure", "cancelled", "timed_out"] {
      let mut failed = accepted.clone();
      conclude(&mut failed, name, conclusion);
      assert_eq!(audit(&plan, &failed), Err(VerifyError::FailedObligation(obligation.into())), "{conclusion}");
    }
  }

  // Only the gate knows how many shards there had to be, so a last shard that is absent shows there.
  let mut last_absent = accepted.clone();
  last_absent.jobs.retain(|job| job.name != "Run CI / itf-mbt (4)");
  conclude(&mut last_absent, "Run CI / itf-mbt-gate", "failure");
  assert_eq!(audit(&plan, &last_absent), Err(VerifyError::FailedObligation("itf-mbt-gate".into())));

  // The repository variable may give any of these numbers. A number between them lacks a shard.
  let names: [&'static str; 16] =
    core::array::from_fn(|at| &*Box::leak(format!("Run CI / itf-mbt ({})", at + 1).into_boxed_str()));
  for count in 1..=16 {
    let mut sized = absent.clone();
    sized.jobs.push(job_of("Run CI / itf-mbt-gate", "success"));
    sized.jobs.extend(names[..count].iter().map(|name| job_of(name, "success")));
    if count.is_power_of_two() {
      assert!(audit(&plan, &sized).is_ok(), "{count} shards");
    } else {
      let lacks = VerifyError::MissingObligation(format!("itf-mbt:{}", count + 1));
      assert_eq!(audit(&plan, &sized), Err(lacks), "{count} shards");
    }
  }

  let mut unknown = accepted.clone();
  unknown.jobs.push(job_of("Run CI / itf-mbt (17)", "success"));
  assert_eq!(audit(&plan, &unknown), Err(VerifyError::FailedObligation("itf-mbt:17".into())));
  let mut forged: Vec<_> = rows.iter().map(NormalizedRow::as_row).collect();
  forged.push(Row { obligation: "itf-mbt:17", binding: accepted.binding, passed: true });
  assert_eq!(verified(&plan, accepted.binding, &forged), Err(VerifyError::MalformedShard("itf-mbt:17".into())));

  // The live matrix is no substitute for the cached replay.
  let mut live_only = absent;
  live_only.binding.parts = 1;
  live_only.binding.shards = 1;
  live_only.jobs.push(job_of("Run CI / quint (mbt)", "success"));
  assert_eq!(audit(&plan, &live_only), missing);
}

#[test]
fn ready_product_pr_requires_quint_pr_checks_only_when_the_change_selects_it() {
  let plan = ready_product_plan(true);
  let mut capture = ready_product_capture();
  assert_eq!(audit(&plan, &capture), Err(VerifyError::MissingObligation("quint-pr-checks".into())));
  conclude(&mut capture, "Run CI / quint-pr-checks", "success");
  assert!(audit(&plan, &capture).is_ok());
  conclude(&mut capture, "Run CI / quint-pr-checks", "failure");
  let failed = Err(VerifyError::FailedObligation("quint-pr-checks".into()));
  assert_eq!(audit(&plan, &capture), failed);
  assert_eq!(audit(&ready_product_plan(false), &capture), failed);

  for stage in ["draft", "group"] {
    let mut plan = select(&[added("crates/fraktor-stream-testkit/src/lib.rs")]).unwrap();
    plan.apply_stage(stage, 1, false, false, true, true);
    for obligation in ["itf-mbt", "itf-cache-verify", "quint-pr-checks"] {
      assert!(!plan.required.contains(&obligation), "{stage}: {obligation}");
    }
  }
}

#[test]
fn live_quint_matrix_is_verified_wherever_it_is_declared_or_ran() {
  let plan = ready_product_plan(false);
  let mut ready = ready_product_capture();
  ready.binding.parts = 2;
  ready.binding.shards = 3;
  assert_eq!(audit(&plan, &ready), Err(VerifyError::InvalidMatrixParts { expected: 2, actual: 0 }));

  let mut group_plan = select(&[added("crates/fraktor-stream-testkit/src/lib.rs")]).unwrap();
  group_plan.apply_stage("group", 1, false, false, false, false);
  let mut preflight = job_of("Run CI / merge-group-preflight", "success");
  preflight.steps.push(Step { name: "syn checker", conclusion: "success" });
  let mut binding = cached_mbt_binding("merge_group", "group");
  binding.parts = 2;
  binding.shards = 3;
  let group = Capture {
    binding,
    jobs: vec![
      job_of("Run CI / trusted-base", "success"),
      job_of("Run CI / candidate", "success"),
      job_of("Run CI / fast-gates", "success"),
      job_of(FAST_GATES_AISLOP_JOB_NAME, "success"),
      preflight,
      job_of("Run CI / merge-group-tests (1)", "success"),
      job_of("Run CI / merge-group-tests (2)", "success"),
      job_of("Run CI / merge-group-tests-gate", "success"),
    ],
    checks: vec![],
  };
  for (plan, mut capture) in [(&plan, ready), (&group_plan, group)] {
    capture.jobs.extend([
      job_of("Run CI / quint (mbt 1/2)", "success"),
      job_of("Run CI / quint (mbt 2/2)", "success"),
      job_of("Run CI / quint (mutants)", "success"),
    ]);
    assert!(audit(plan, &capture).is_ok());

    let mut undeclared = capture.clone();
    undeclared.binding.parts = 0;
    undeclared.binding.shards = 0;
    assert_eq!(audit(plan, &undeclared), Err(VerifyError::InvalidMatrixParts { expected: 0, actual: 2 }));

    let mut missing = capture.clone();
    missing.jobs.retain(|job| job.name != "Run CI / quint (mbt 2/2)");
    assert_eq!(audit(plan, &missing), Err(VerifyError::InvalidShardCount { expected: 3, actual: 2 }));

    conclude(&mut capture, "Run CI / quint (mbt 2/2)", "failure");
    assert_eq!(audit(plan, &capture), Err(VerifyError::FailedObligation("quint-shard:mbt:2/2".into())));
  }
}
