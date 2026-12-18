// SPDX-License-Identifier: Apache-2.0
//! Replays crate_boundary.qnt against the real `xtask crate-boundary`: each
//! trace state becomes a Cargo workspace on disk, read through `cargo metadata`.
use crate_boundary_domain::Verdict;
use serde_json::Value;
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::Path,
  process::id,
  sync::atomic::{AtomicU64, Ordering},
};
use workflow_verify::xtask_cli;

const TRACES: &str = include_str!("crate_boundary_traces.json");
const FACADE_ANY_KIND: &str = include_str!("crate_boundary_facade_any_kind_traces.json");
const EXTERNAL_ALLOWED: &str = include_str!("crate_boundary_external_allowed_traces.json");

type Violation = (String, String, String, String);

/// Tests replay in parallel threads of one process, so each workspace takes its own number.
static WORKSPACES: AtomicU64 = AtomicU64::new(0);

fn members(value: &Value) -> &[Value] {
  value["#set"].as_array().expect("an ITF set")
}

fn field<'a>(value: &'a Value, name: &str) -> &'a str {
  value[name].as_str().expect("a string field")
}

fn table(kind: &str) -> &'static str {
  match kind {
    | "normal" => "dependencies",
    | "build" => "build-dependencies",
    | "dev" => "dev-dependencies",
    | other => panic!("unknown kind {other}"),
  }
}

/// Write the declared edges as a workspace whose members are every package and path dependency.
fn write_workspace(root: &Path, edges: &[Value]) {
  let mut manifests: BTreeMap<String, String> = BTreeMap::new();
  for edge in edges {
    manifests.entry(field(edge, "package").to_owned()).or_default();
    if edge["path"].as_bool() == Some(true) {
      manifests.entry(field(edge, "dependency").to_owned()).or_default();
    }
  }
  for edge in edges {
    let dependency = field(edge, "dependency");
    let source = if edge["path"].as_bool() == Some(true) {
      format!("path = \"../{dependency}\"")
    } else {
      "version = \"1\"".to_owned()
    };
    let optional = edge["optional"].as_bool() == Some(true);
    let manifest = manifests.get_mut(field(edge, "package")).expect("declared package");
    manifest.push_str(&format!("[{}.{dependency}]\n{source}\noptional = {optional}\n", table(field(edge, "kind"))));
  }
  let list: Vec<String> = manifests.keys().map(|name| format!("\"{name}\"")).collect();
  fs::create_dir_all(root).unwrap();
  fs::write(root.join("Cargo.toml"), format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", list.join(", ")))
    .unwrap();
  for (name, dependencies) in &manifests {
    fs::create_dir_all(root.join(name).join("src")).unwrap();
    fs::write(root.join(name).join("src/lib.rs"), "").unwrap();
    fs::write(
      root.join(name).join("Cargo.toml"),
      format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n{dependencies}"),
    )
    .unwrap();
  }
}

/// Run the real command on the workspace: whether it passed and the violations it reported.
fn observe(root: &Path) -> (bool, BTreeSet<Violation>) {
  let output = xtask_cli().args(["crate-boundary", "--manifest-path"]).arg(root.join("Cargo.toml")).output().unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  let reported = stderr
    .lines()
    .filter_map(|line| {
      let (edge, reason) = line.strip_prefix("crate-boundary: ")?.split_once("): ")?;
      let (package, rest) = edge.split_once(" -> ")?;
      let (dependency, kind) = rest.split_once(" (")?;
      Some((package.to_owned(), dependency.to_owned(), kind.to_owned(), reason.to_owned()))
    })
    .collect();
  (output.status.success(), reported)
}

/// The first `run[step]` whose real verdict departs from the trace.
fn replay(traces: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(traces).unwrap();
  for (run, states) in &runs {
    for (step, state) in states.iter().enumerate() {
      let unique = WORKSPACES.fetch_add(1, Ordering::Relaxed);
      let root = env::temp_dir().join(format!("crate-boundary-{}-{unique}-{run}-{step}", id()));
      write_workspace(&root, members(&state["edges"]));
      let observed = observe(&root);
      fs::remove_dir_all(&root).unwrap();
      let expected: BTreeSet<Violation> = members(&state["violations"])
        .iter()
        .map(|v| {
          (
            field(v, "package").to_owned(),
            field(v, "dependency").to_owned(),
            field(v, "kind").to_owned(),
            field(v, "reason").to_owned(),
          )
        })
        .collect();
      if observed != (state["passes"].as_bool().unwrap(), expected) {
        return Err(format!("{run}[{step}] {}: observed {observed:?}", state["action"]));
      }
    }
  }
  Ok(())
}

#[test]
fn crate_boundary_replay() {
  assert_eq!(replay(TRACES), Ok(()));
}

#[test]
fn crate_boundary_replay_rejects_the_facade_any_kind_mutant() {
  let divergence = replay(FACADE_ANY_KIND).unwrap_err();
  assert!(divergence.starts_with("facadeTest[2]"), "{divergence}");
}

#[test]
fn crate_boundary_replay_rejects_the_external_allowed_mutant() {
  let divergence = replay(EXTERNAL_ALLOWED).unwrap_err();
  assert!(divergence.starts_with("externalTest[1]"), "{divergence}");
}

#[test]
fn crate_boundary_accepts_the_repository_workspace() {
  let output = xtask_cli().arg("crate-boundary").output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

fn reason(verdict: Verdict) -> Option<&'static str> {
  match verdict {
    | Verdict::Allowed => None,
    | Verdict::LeavesFamily => Some("leaves-family"),
    | Verdict::ExternalCrate => Some("external-crate"),
    | Verdict::ReachesConfig => Some("reaches-config"),
    | Verdict::FacadeNotOptional => Some("facade-not-optional"),
  }
}

#[test]
fn crate_boundary_traces_cover_every_rejection() {
  let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(TRACES).unwrap();
  let reported: BTreeSet<&str> =
    runs.values().flatten().flat_map(|state| members(&state["violations"])).map(|v| field(v, "reason")).collect();
  for verdict in [
    Verdict::Allowed,
    Verdict::LeavesFamily,
    Verdict::ExternalCrate,
    Verdict::ReachesConfig,
    Verdict::FacadeNotOptional,
  ] {
    assert!(reason(verdict).is_none_or(|label| reported.contains(label)), "{verdict:?} is never replayed");
  }
}
