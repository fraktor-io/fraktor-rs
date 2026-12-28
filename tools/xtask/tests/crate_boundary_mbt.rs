// SPDX-License-Identifier: Apache-2.0
//! Replays crate_boundary.qnt against the real `xtask crate-boundary`: each
//! trace state becomes a Cargo workspace on disk, read through `cargo metadata`.
use crate_boundary_domain::Verdict;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::Path,
  process::id,
  rc::Rc,
  sync::atomic::{AtomicU64, Ordering},
};
use workflow_verify::xtask_cli;

const CLUSTER_KERNEL: &str = "fraktor-cluster-kernel";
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

/// Write `edges` as a workspace of its own and run the real command on it.
fn observe_edges(label: &str, edges: &[Value]) -> (bool, BTreeSet<Violation>) {
  let unique = WORKSPACES.fetch_add(1, Ordering::Relaxed);
  let root = env::temp_dir().join(format!("crate-boundary-{}-{unique}-{label}", id()));
  write_workspace(&root, edges);
  let observed = observe(&root);
  fs::remove_dir_all(&root).unwrap();
  observed
}

/// The first `run[step]` whose real verdict departs from the trace.
fn replay(traces: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(traces).unwrap();
  for (run, states) in &runs {
    for (step, state) in states.iter().enumerate() {
      let observed = observe_edges(&format!("{run}-{step}"), members(&state["edges"]));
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

/// One declared dependency of a kernel: package, dependency, and table.
type KernelEdge = (String, String, String);

#[derive(Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct ViolationView {
  package:    String,
  dependency: String,
  kind:       String,
  reason:     String,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct KernelView {
  passes:     bool,
  violations: BTreeSet<ViolationView>,
}

/// What the real command said about the workspace after `edge` was declared by `action`.
#[derive(Clone, Debug)]
struct Declared {
  action:   String,
  edge:     KernelEdge,
  optional: bool,
  rejected: Option<String>,
}

/// Declares the edges of a walk one by one in a real workspace, each with its `optional` flag.
struct KernelReplay {
  edges:    BTreeMap<KernelEdge, bool>,
  observed: (bool, BTreeSet<Violation>),
  log:      Rc<RefCell<Vec<Declared>>>,
}

fn kernel_edge(package: &str, dependency: &str, kind: &str) -> KernelEdge {
  (package.to_owned(), dependency.to_owned(), kind.to_owned())
}

impl Driver for KernelReplay {
  type State = KernelView;

  fn step(&mut self, step: &Step) -> quint_connect::Result<()> {
    let picked = |name: &str| {
      let value = step.nondet_picks.get(name).unwrap_or_else(|| panic!("{} picks {name}", step.action_taken));
      String::deserialize(value.clone()).unwrap()
    };
    let mut optional = false;
    let edge = match step.action_taken.as_str() {
      | "init" => {
        self.edges.clear();
        self.observed = (true, BTreeSet::new());
        return Ok(());
      },
      | "remoteKernelEdge" => kernel_edge("fraktor-remote-kernel", &picked("dependency"), &picked("kind")),
      | "actorKernelEdge" => kernel_edge("fraktor-actor-kernel", &picked("dependency"), &picked("kind")),
      | "clusterKernelEdge" => kernel_edge(CLUSTER_KERNEL, &picked("dependency"), &picked("kind")),
      | "clusterOtherEdge" => kernel_edge(&picked("package"), &picked("dependency"), &picked("kind")),
      | "clusterFacadeEdge" => {
        let kind = picked("kind");
        let picked_optional = step.nondet_picks.get("optional").expect("clusterFacadeEdge picks optional");
        optional = bool::deserialize(picked_optional.clone()).unwrap() && kind != "dev";
        kernel_edge(&picked("package"), &picked("dependency"), &kind)
      },
      | "mutantClusterDomain" => kernel_edge("fraktor-cluster-kernel-domain", "fraktor-config-kernel", "normal"),
      | "mutantClusterEntry" => kernel_edge(CLUSTER_KERNEL, "fraktor-config", "normal"),
      | "mutantClusterDev" => kernel_edge(CLUSTER_KERNEL, "fraktor-config-kernel", "dev"),
      | "mutantClusterFacade" => kernel_edge("fraktor-cluster", "fraktor-config-kernel", "normal"),
      | "mutantAnyKernel" => kernel_edge("fraktor-actor-kernel", "fraktor-config-kernel", "normal"),
      | "mutantAnyEntry" => kernel_edge("fraktor-remote-kernel", "fraktor-config", "normal"),
      | "mutantAnyKind" => kernel_edge("fraktor-remote-kernel", "fraktor-config-kernel", "build"),
      | other => panic!("unknown action {other}"),
    };
    self.edges.insert(edge.clone(), optional);
    let edges: Vec<Value> = self
      .edges
      .iter()
      .map(|((package, dependency, kind), optional)| {
        json!({ "package": package, "dependency": dependency, "kind": kind, "optional": optional, "path": true })
      })
      .collect();
    self.observed = observe_edges("kernel", &edges);
    let rejected = self
      .observed
      .1
      .iter()
      .find(|(package, dependency, kind, _)| (package, dependency, kind) == (&edge.0, &edge.1, &edge.2))
      .map(|(.., reason)| reason.clone());
    self.log.borrow_mut().push(Declared { action: step.action_taken.clone(), edge, optional, rejected });
    Ok(())
  }
}

impl State<KernelReplay> for KernelView {
  fn from_driver(driver: &KernelReplay) -> quint_connect::Result<Self> {
    let (passes, violations) = driver.observed.clone();
    let violations = violations
      .into_iter()
      .map(|(package, dependency, kind, reason)| ViolationView { package, dependency, kind, reason })
      .collect();
    Ok(Self { passes, violations })
  }
}

fn replay_kernels(step: &str, max_samples: usize, max_steps: usize) -> (quint_connect::Result<()>, Vec<Declared>) {
  let log = Rc::new(RefCell::new(Vec::new()));
  let driver = KernelReplay { edges: BTreeMap::new(), observed: (true, BTreeSet::new()), log: Rc::clone(&log) };
  let result = run_test(driver, Config {
    test_name:  format!("crate boundary {step}"),
    gen_config: RunConfig {
      spec:        "specs/crate_boundary.qnt".into(),
      main:        None,
      init:        None,
      step:        Some(step.into()),
      max_samples: Some(max_samples),
      max_steps:   Some(max_steps),
      seed:        "0x3101".into(),
    },
  });
  let declared = log.borrow().clone();
  (result, declared)
}

/// The approved exception (2026-12-27, #3101) passes, and every other kernel edge into config is rejected.
#[test]
fn crate_boundary_replays_the_remote_kernel_exception() {
  let (result, declared) = replay_kernels("kernelStep", 4, 16);
  result.unwrap();
  let approved = kernel_edge("fraktor-remote-kernel", "fraktor-config-kernel", "normal");
  for entry in &declared {
    let expected = (entry.edge != approved).then_some("reaches-config");
    assert_eq!(entry.rejected.as_deref(), expected, "{entry:?}");
  }
  for edge in [
    approved,
    kernel_edge("fraktor-remote-kernel", "fraktor-config-kernel", "build"),
    kernel_edge("fraktor-remote-kernel", "fraktor-config-kernel", "dev"),
    kernel_edge("fraktor-remote-kernel", "fraktor-config", "normal"),
    kernel_edge("fraktor-remote-kernel", "fraktor-config-domain", "normal"),
    kernel_edge("fraktor-actor-kernel", "fraktor-config-kernel", "normal"),
  ] {
    assert!(declared.iter().any(|entry| entry.edge == edge), "{edge:?} is never replayed");
  }
}

/// The approved exception of the cluster kernel (2026-12-27, #884) passes, a cluster bundle takes config
/// only as an optional normal dependency, and every other cluster edge into config is rejected.
#[test]
fn crate_boundary_replays_the_cluster_family() {
  let (result, declared) = replay_kernels("clusterStep", 10, 16);
  result.unwrap();
  let approved = kernel_edge(CLUSTER_KERNEL, "fraktor-config-kernel", "normal");
  for entry in &declared {
    let expected = match entry.action.as_str() {
      | "clusterFacadeEdge" => (!(entry.edge.2 == "normal" && entry.optional)).then_some("facade-not-optional"),
      | _ => (entry.edge != approved).then_some("reaches-config"),
    };
    assert_eq!(entry.rejected.as_deref(), expected, "{entry:?}");
  }
  for edge in [
    approved,
    kernel_edge(CLUSTER_KERNEL, "fraktor-config-kernel", "build"),
    kernel_edge(CLUSTER_KERNEL, "fraktor-config-kernel", "dev"),
    kernel_edge(CLUSTER_KERNEL, "fraktor-config", "normal"),
  ] {
    assert!(declared.iter().any(|entry| entry.edge == edge), "{edge:?} is never replayed");
  }
  for package in ["fraktor-cluster-kernel-domain", "fraktor-distributed-data-port", "fraktor-cluster-sharding-kernel"] {
    assert!(declared.iter().any(|entry| entry.edge.0 == package), "{package} is never replayed");
  }
  for package in ["fraktor-cluster", "fraktor-distributed-data", "fraktor-cluster-sharding"] {
    for passes in [true, false] {
      let seen = declared.iter().any(|entry| entry.edge.0 == package && entry.rejected.is_none() == passes);
      assert!(seen, "{package} is never replayed with passes = {passes}");
    }
  }
}

/// The walk must stop at `mutant`, where the spec waves an edge through that the real command rejects.
fn assert_kernel_mutant_rejected(step: &str, mutant: &str, edge: KernelEdge, reason: &str) {
  let (result, declared) = replay_kernels(step, 4, 16);
  let error = result.expect_err("the real command must reject the waved edge");
  assert!(error.to_string().contains("State invariant failed"), "{mutant}: {error:#}");
  let last = declared.last().expect("a declared edge");
  assert_eq!(last.action, mutant, "action of the first divergence: {last:?}");
  assert_eq!(last.edge, edge, "edge of the first divergence");
  assert_eq!(last.rejected.as_deref(), Some(reason), "{mutant}: verdict of the real command");
}

#[test]
fn crate_boundary_rejects_an_exception_for_any_kernel() {
  let edge = kernel_edge("fraktor-actor-kernel", "fraktor-config-kernel", "normal");
  assert_kernel_mutant_rejected("kernelStepAnyKernel", "mutantAnyKernel", edge, "reaches-config");
}

#[test]
fn crate_boundary_rejects_an_exception_for_any_entry_crate() {
  let edge = kernel_edge("fraktor-remote-kernel", "fraktor-config", "normal");
  assert_kernel_mutant_rejected("kernelStepAnyEntry", "mutantAnyEntry", edge, "reaches-config");
}

#[test]
fn crate_boundary_rejects_an_exception_for_any_table() {
  let edge = kernel_edge("fraktor-remote-kernel", "fraktor-config-kernel", "build");
  assert_kernel_mutant_rejected("kernelStepAnyKind", "mutantAnyKind", edge, "reaches-config");
}

#[test]
fn crate_boundary_rejects_a_cluster_exception_for_the_domain() {
  let edge = kernel_edge("fraktor-cluster-kernel-domain", "fraktor-config-kernel", "normal");
  assert_kernel_mutant_rejected("clusterStepDomain", "mutantClusterDomain", edge, "reaches-config");
}

#[test]
fn crate_boundary_rejects_a_cluster_exception_for_the_config_bundle() {
  let edge = kernel_edge(CLUSTER_KERNEL, "fraktor-config", "normal");
  assert_kernel_mutant_rejected("clusterStepEntry", "mutantClusterEntry", edge, "reaches-config");
}

#[test]
fn crate_boundary_rejects_a_cluster_exception_for_dev_dependencies() {
  let edge = kernel_edge(CLUSTER_KERNEL, "fraktor-config-kernel", "dev");
  assert_kernel_mutant_rejected("clusterStepDev", "mutantClusterDev", edge, "reaches-config");
}

#[test]
fn crate_boundary_rejects_a_cluster_bundle_with_mandatory_config() {
  let edge = kernel_edge("fraktor-cluster", "fraktor-config-kernel", "normal");
  assert_kernel_mutant_rejected("clusterStepFacade", "mutantClusterFacade", edge, "facade-not-optional");
}
