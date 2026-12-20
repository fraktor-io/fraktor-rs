// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs, path::Path};

use xtask_domain::{
  derive::{self, Edges, Kind},
  evidence::{bound, RunBinding},
  graph::{combined, Inventory, Node},
  selection::{select, Change},
};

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

  let core_files =
    ["src/lib.rs", "src/selection.rs", "src/graph.rs", "src/derive.rs", "src/evidence.rs", "src/audit.rs"];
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
  plan.apply_stage("draft", false, false);
  assert!(plan.required.contains(&"fast-gates"));
  assert!(!plan.required.contains(&"tools-locked"));
}

#[test]
fn config_crates_selection_skips_heavy_jobs_and_unknown_prefix_fails_closed() {
  for path in [
    "crates/fraktor-config-domain/src/lib.rs",
    "crates/fraktor-config-port/src/lib.rs",
    "crates/fraktor-config-kernel/src/lib.rs",
    "crates/fraktor-config-adaptor-std/src/lib.rs",
    "crates/fraktor-config/src/lib.rs",
  ] {
    let plan = select(&[added(path)]).unwrap();
    assert_eq!(plan.route, "product", "{path}");
    assert!(!plan.required.iter().any(|job| job.starts_with("heavy/")), "{path}: {:?}", plan.required);
  }
  let unknown = select(&[added("crates/fraktor-configfoo/src/lib.rs")]).unwrap();
  assert_eq!(unknown.route, "both");
  assert_eq!(unknown.required.iter().filter(|job| job.starts_with("heavy/")).count(), 6);
}

#[test]
fn audit_and_verified_enforce_steps_platforms_shards_and_binding() {
  use xtask_domain::{
    audit::{audit, normalize, Capture, Check, Job, Step, CHECK_JOB_NAME, QUINT_SHARDS_STEP, SYN_CHECKER_STEP},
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
  let full_capture = || Capture {
    binding,
    jobs: vec![
      job("Run CI / trusted-base", vec![]),
      job("Run CI / candidate", vec![]),
      job("Run CI / fast-gates", vec![]),
      job(CHECK_JOB_NAME, vec![Step { name: SYN_CHECKER_STEP, conclusion: "success" }, Step {
        name:       QUINT_SHARDS_STEP,
        conclusion: "success",
      }]),
      job("Run CI / windows", vec![]),
      job("Run CI / id-allocator", vec![]),
      job("Run CI / no-std-reentry", vec![]),
      job("Run CI / kernel-no-std", vec![]),
      job("Run CI / embedded-link-check", vec![]),
      job("Run CI / execution-host-link-check (ubuntu-latest)", vec![]),
      job("Run CI / execution-host-link-check (macos-15-intel)", vec![]),
      job("Run CI / fsm-timer-scan-coverage", vec![]),
      job("Run CI / condition-one-coverage", vec![]),
      job("Run CI / quint (mbt 1/2)", vec![]),
      job("Run CI / quint (mbt 2/2)", vec![]),
      job("Run CI / quint (mutants)", vec![]),
    ],
    checks: vec![],
  };

  let rows = audit(&plan, &full_capture()).unwrap();
  let borrowed: Vec<Row<'_>> = rows.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&plan, binding, &borrowed), Ok(()));

  // Missing syn checker step fails.
  let mut no_syn = full_capture();
  no_syn.jobs[3].steps.retain(|s| s.name != SYN_CHECKER_STEP);
  assert_eq!(audit(&plan, &no_syn), Err(VerifyError::MissingObligation("syn_checker".into())));

  // Failed quint shards domain (#2620) step fails.
  let mut bad_qsd = full_capture();
  bad_qsd.jobs[3].steps[1].conclusion = "failure";
  assert_eq!(audit(&plan, &bad_qsd), Err(VerifyError::FailedObligation("quint-shards".into())));

  // Missing macOS execution-host platform fails.
  let mut no_mac = full_capture();
  no_mac.jobs.retain(|j| j.name != "Run CI / execution-host-link-check (macos-15-intel)");
  assert_eq!(audit(&plan, &no_mac), Err(VerifyError::MissingExecutionHostPlatform("macos-15-intel")));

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
  docs_plan.apply_stage("ready", false, false);
  let bad_docs = Capture {
    binding,
    jobs: vec![
      job("Run CI / trusted-base", vec![]),
      job("Run CI / candidate", vec![]),
      job("Run CI / docs-check", vec![]),
    ],
    checks: vec![Check { name: "Docs public hygiene", conclusion: "success", head: base }],
  };
  let normalized = normalize(&bad_docs).unwrap();
  let borrowed: Vec<Row<'_>> = normalized.iter().map(|r| r.as_row()).collect();
  assert_eq!(verified(&docs_plan, binding, &borrowed), Err(VerifyError::UnboundRow("docs-ci/hygiene".into())));
}
