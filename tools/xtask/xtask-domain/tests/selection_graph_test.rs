// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs, path::Path};

use xtask_domain::{
  derive::{self, Edges, Kind},
  evidence::{bound, Identity},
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

  let core_files = ["src/lib.rs", "src/selection.rs", "src/graph.rs", "src/derive.rs", "src/evidence.rs"];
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
    "tools/xtask/xtask/Cargo.toml",
    "tools/xtask/xtask/src/main.rs",
    "tools/xtask/xtask/src/envelope.rs",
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
fn evidence_identity_binding_and_stage_filtering() {
  let id = Identity {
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
  assert!(bound(id, id));
  assert!(!bound(id, Identity { run: 0, ..id }));
  assert!(!bound(id, Identity { stage: "group", ..id }));

  let mut plan = select(&[added("tools/xtask/xtask-domain/src/release.rs")]).unwrap();
  plan.apply_stage("draft", false, false);
  assert!(plan.required.contains(&"fast-gates"));
  assert!(!plan.required.contains(&"tools-locked"));
}
