// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the named runs of `../kernel/specs/interface/coordinated_shutdown_dag_contract.qnt` (#2097)
//! against real `CoordinatedShutdownConfig` and `CoordinatedShutdownSettings`.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

// `CoordinatedShutdownSettingsError` may hold a thrown value, whose drop contains a second panic
// through the execution host this crate defines; the binary links it only when it names the crate.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings, CoordinatedShutdownSettingsError},
  ClusterDowningReason, ShutdownPhaseConfig, UnknownReason,
};
use serde::Deserialize;

const CANONICAL_DEFAULT_PHASES: [&str; 12] = [
  "before-service-unbind",
  "service-unbind",
  "service-requests-done",
  "service-stop",
  "before-cluster-shutdown",
  "cluster-sharding-shutdown-region",
  "cluster-leave",
  "cluster-exiting",
  "cluster-exiting-done",
  "cluster-shutdown",
  "before-actor-system-terminate",
  "actor-system-terminate",
];

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelSortStatus {
  #[serde(rename = "SortNotRun")]
  NotRun,
  #[serde(rename = "SortOk")]
  Ok,
  #[serde(rename = "SortCycleError")]
  CycleError,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelExitReason {
  #[serde(rename = "ReasonNone")]
  None,
  #[serde(rename = "ReasonClusterDowning")]
  ClusterDowning,
  #[serde(rename = "ReasonOther")]
  Other,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelDagState {
  edges: BTreeSet<(i64, i64)>,
  sort_status: ModelSortStatus,
  rank: BTreeMap<i64, i64>,
  default_phases_loaded: bool,
  default_phase_count: i64,
  default_order_valid: bool,
  config_parsed: bool,
  cfg_a_timeout: i64,
  cfg_a_recover: bool,
  cfg_a_enabled: bool,
  cfg_b_timeout: i64,
  cfg_c_recover: bool,
  cfg_c_enabled: bool,
  exit_code_resolved: bool,
  resolved_reason: ModelExitReason,
  exit_code: i64,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  dag: ModelDagState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PositiveTraces {
  topological_sort_diamond_test: Vec<Step>,
  detect_self_cycle_test: Vec<Step>,
  detect_two_cycle_test: Vec<Step>,
  detect_three_cycle_test: Vec<Step>,
  default_phases_and_config_test: Vec<Step>,
  default_exit_code_none_test: Vec<Step>,
  cluster_downing_exit_code_test: Vec<Step>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct NegativeTraces {
  allow_cycle_breaks_invariant_test: Vec<Step>,
  reverse_topo_order_breaks_invariant_test: Vec<Step>,
  missing_default_phase_breaks_invariant_test: Vec<Step>,
  wrong_config_defaults_breaks_invariant_test: Vec<Step>,
  wrong_exit_code_breaks_invariant_test: Vec<Step>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Observed {
  sort_status: ModelSortStatus,
  topo_edges_respected: bool,
  default_phases_loaded: bool,
  default_phase_count: i64,
  default_order_valid: bool,
  config_parsed: bool,
  cfg_a_timeout: i64,
  cfg_a_recover: bool,
  cfg_a_enabled: bool,
  cfg_b_timeout: i64,
  cfg_c_recover: bool,
  cfg_c_enabled: bool,
  exit_code_resolved: bool,
  resolved_reason: ModelExitReason,
  exit_code: i64,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  actual: Observed,
}

fn node_name(id: i64) -> &'static str {
  match id {
    | 0 => "a",
    | 1 => "b",
    | 2 => "c",
    | other => panic!("unexpected node id {other}"),
  }
}

fn parse_two_ints(args: &str) -> (i64, i64) {
  let parts: Vec<&str> = args.split(',').map(str::trim).collect();
  assert_eq!(parts.len(), 2, "expected two int args, got {args}");
  (parts[0].parse().unwrap(), parts[1].parse().unwrap())
}

fn model_edges_respected(dag: &ModelDagState) -> bool {
  if dag.sort_status != ModelSortStatus::Ok {
    return true;
  }
  dag.edges.iter().all(|(u, v)| dag.rank.get(v) < dag.rank.get(u))
}

struct DagHarness {
  phases: BTreeMap<String, ShutdownPhaseConfig>,
  edges: BTreeSet<(i64, i64)>,
  sort_status: ModelSortStatus,
  topo_edges_respected: bool,
  default_phases_loaded: bool,
  default_phase_count: i64,
  default_order_valid: bool,
  config_parsed: bool,
  cfg_a_timeout: i64,
  cfg_a_recover: bool,
  cfg_a_enabled: bool,
  cfg_b_timeout: i64,
  cfg_c_recover: bool,
  cfg_c_enabled: bool,
  exit_code_resolved: bool,
  resolved_reason: ModelExitReason,
  exit_code: i64,
}

impl DagHarness {
  fn new() -> Self {
    Self {
      phases: BTreeMap::new(),
      edges: BTreeSet::new(),
      sort_status: ModelSortStatus::NotRun,
      topo_edges_respected: true,
      default_phases_loaded: false,
      default_phase_count: 0,
      default_order_valid: false,
      config_parsed: false,
      cfg_a_timeout: 0,
      cfg_a_recover: false,
      cfg_a_enabled: false,
      cfg_b_timeout: 0,
      cfg_c_recover: true,
      cfg_c_enabled: false,
      exit_code_resolved: false,
      resolved_reason: ModelExitReason::None,
      exit_code: 0,
    }
  }

  fn apply(&mut self, action: &str) {
    if matches!(
      action,
      "init"
        | "initAllowCycle"
        | "initReverseTopoOrder"
        | "initMissingDefaultPhase"
        | "initWrongConfigDefaults"
        | "initWrongExitCode"
    ) {
      return;
    }
    if let Some(arg) = action.strip_prefix("addNode(").and_then(|s| s.strip_suffix(')')) {
      let id: i64 = arg.trim().parse().unwrap();
      self.phases.entry(node_name(id).to_owned()).or_default();
      return;
    }
    if let Some(args) = action.strip_prefix("addDependency(").and_then(|s| s.strip_suffix(')')) {
      let (u, v) = parse_two_ints(args);
      self.edges.insert((u, v));
      self.phases.entry(node_name(v).to_owned()).or_default();
      self.phases.entry(node_name(u).to_owned()).or_default().depends_on.insert(node_name(v).to_owned());
      return;
    }
    if action == "sortPhases" {
      let config = CoordinatedShutdownConfig { phases: self.phases.clone(), ..CoordinatedShutdownConfig::default() };
      match CoordinatedShutdownSettings::try_from(config) {
        | Ok(settings) => {
          self.sort_status = ModelSortStatus::Ok;
          let ordered = settings.ordered_phases();
          let expected_nodes: BTreeSet<&str> = self.phases.keys().map(String::as_str).collect();
          let ordered_set: BTreeSet<&str> = ordered.iter().map(String::as_str).collect();
          let unique_and_complete = ordered.len() == expected_nodes.len() && ordered_set == expected_nodes;
          let edges_in_order = self.edges.iter().all(|(u, v)| {
            let pos_u = ordered.iter().position(|n| n == node_name(*u));
            let pos_v = ordered.iter().position(|n| n == node_name(*v));
            matches!((pos_v, pos_u), (Some(pv), Some(pu)) if pv < pu)
          });
          self.topo_edges_respected = unique_and_complete && edges_in_order;
        },
        | Err(CoordinatedShutdownSettingsError::PhaseCycle { .. }) => {
          self.sort_status = ModelSortStatus::CycleError;
          self.topo_edges_respected = true;
        },
        | Err(other) => panic!("unexpected settings error: {other:?}"),
      }
      return;
    }
    if action == "loadDefaultPhases" {
      let settings = CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig::default()).unwrap();
      let ordered = settings.ordered_phases();
      self.default_phases_loaded = true;
      self.default_phase_count = i64::try_from(ordered.len()).unwrap();
      self.default_order_valid = ordered == CANONICAL_DEFAULT_PHASES;
      return;
    }
    if action == "parseConfigPhases" {
      let config = CoordinatedShutdownConfig {
        default_phase_timeout: Duration::from_secs(10),
        phases: BTreeMap::from([
          ("a".to_owned(), ShutdownPhaseConfig::default()),
          (
            "b".to_owned(),
            ShutdownPhaseConfig {
              depends_on: BTreeSet::from(["a".to_owned()]),
              timeout: Some(Duration::from_secs(15)),
              ..ShutdownPhaseConfig::default()
            },
          ),
          (
            "c".to_owned(),
            ShutdownPhaseConfig {
              depends_on: BTreeSet::from(["a".to_owned(), "b".to_owned()]),
              recover: Some(false),
              ..ShutdownPhaseConfig::default()
            },
          ),
        ]),
        ..CoordinatedShutdownConfig::default()
      };
      let settings = CoordinatedShutdownSettings::try_from(config).unwrap();
      let a = settings.phases().get("a").unwrap();
      let b = settings.phases().get("b").unwrap();
      let c = settings.phases().get("c").unwrap();
      assert!(a.depends_on().is_empty(), "phase a must have no dependencies");
      assert_eq!(b.depends_on(), &BTreeSet::from(["a".to_owned()]), "phase b must depend on a");
      assert_eq!(c.depends_on(), &BTreeSet::from(["a".to_owned(), "b".to_owned()]), "phase c must depend on a and b");
      self.config_parsed = true;
      self.cfg_a_timeout = i64::try_from(a.timeout().as_secs()).unwrap();
      self.cfg_a_recover = a.recover();
      self.cfg_a_enabled = a.enabled();
      self.cfg_b_timeout = i64::try_from(b.timeout().as_secs()).unwrap();
      self.cfg_c_recover = c.recover();
      self.cfg_c_enabled = c.enabled();
      return;
    }
    if let Some(arg) = action.strip_prefix("resolveExitCode(").and_then(|s| s.strip_suffix(')')) {
      let settings = CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig::default()).unwrap();
      self.exit_code_resolved = true;
      match arg.trim() {
        | "ReasonNone" => {
          self.resolved_reason = ModelExitReason::None;
          self.exit_code = i64::from(settings.exit_code(None));
        },
        | "ReasonClusterDowning" => {
          self.resolved_reason = ModelExitReason::ClusterDowning;
          self.exit_code = i64::from(settings.exit_code(Some(&ClusterDowningReason)));
        },
        | "ReasonOther" => {
          self.resolved_reason = ModelExitReason::Other;
          self.exit_code = i64::from(settings.exit_code(Some(&UnknownReason)));
        },
        | other => panic!("unrecognized exit reason {other}"),
      }
      return;
    }
    panic!("unrecognized action {action}");
  }

  fn observe(&self) -> Observed {
    Observed {
      sort_status: self.sort_status,
      topo_edges_respected: self.topo_edges_respected,
      default_phases_loaded: self.default_phases_loaded,
      default_phase_count: self.default_phase_count,
      default_order_valid: self.default_order_valid,
      config_parsed: self.config_parsed,
      cfg_a_timeout: self.cfg_a_timeout,
      cfg_a_recover: self.cfg_a_recover,
      cfg_a_enabled: self.cfg_a_enabled,
      cfg_b_timeout: self.cfg_b_timeout,
      cfg_c_recover: self.cfg_c_recover,
      cfg_c_enabled: self.cfg_c_enabled,
      exit_code_resolved: self.exit_code_resolved,
      resolved_reason: self.resolved_reason,
      exit_code: self.exit_code,
    }
  }
}

fn model_observed(dag: &ModelDagState) -> Observed {
  Observed {
    sort_status: dag.sort_status,
    topo_edges_respected: model_edges_respected(dag),
    default_phases_loaded: dag.default_phases_loaded,
    default_phase_count: dag.default_phase_count,
    default_order_valid: dag.default_order_valid,
    config_parsed: dag.config_parsed,
    cfg_a_timeout: dag.cfg_a_timeout,
    cfg_a_recover: dag.cfg_a_recover,
    cfg_a_enabled: dag.cfg_a_enabled,
    cfg_b_timeout: dag.cfg_b_timeout,
    cfg_c_recover: dag.cfg_c_recover,
    cfg_c_enabled: dag.cfg_c_enabled,
    exit_code_resolved: dag.exit_code_resolved,
    resolved_reason: dag.resolved_reason,
    exit_code: dag.exit_code,
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut harness = DagHarness::new();
  for step in steps {
    harness.apply(&step.action);
    let model = model_observed(&step.dag);
    let actual = harness.observe();
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn coordinated_shutdown_dag_replays_positive_runs() {
  let traces: PositiveTraces = itf::from_str(include_str!("coordinated_shutdown_dag_traces.json")).unwrap();
  for trace in [
    traces.topological_sort_diamond_test,
    traces.detect_self_cycle_test,
    traces.detect_two_cycle_test,
    traces.detect_three_cycle_test,
    traces.default_phases_and_config_test,
    traces.default_exit_code_none_test,
    traces.cluster_downing_exit_code_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn coordinated_shutdown_dag_rejects_negative_controls() {
  let traces: NegativeTraces = itf::from_str(include_str!("coordinated_shutdown_dag_negative_traces.json")).unwrap();

  let diff = replay(&traces.allow_cycle_breaks_invariant_test).expect_err("allow cycle must diverge");
  assert_eq!(diff.action, "sortPhases");
  assert_eq!(diff.model.sort_status, ModelSortStatus::Ok);
  assert_eq!(diff.actual.sort_status, ModelSortStatus::CycleError);

  let diff = replay(&traces.reverse_topo_order_breaks_invariant_test).expect_err("reverse topo order must diverge");
  assert_eq!(diff.action, "sortPhases");
  assert!(!diff.model.topo_edges_respected && diff.actual.topo_edges_respected);

  let diff =
    replay(&traces.missing_default_phase_breaks_invariant_test).expect_err("missing default phase must diverge");
  assert_eq!(diff.action, "loadDefaultPhases");
  assert_eq!(diff.model.default_phase_count, 11);
  assert_eq!(diff.actual.default_phase_count, 12);
  assert!(!diff.model.default_order_valid && diff.actual.default_order_valid);

  let diff =
    replay(&traces.wrong_config_defaults_breaks_invariant_test).expect_err("wrong config defaults must diverge");
  assert_eq!(diff.action, "parseConfigPhases");
  assert_eq!(diff.model.cfg_a_timeout, 5);
  assert_eq!(diff.actual.cfg_a_timeout, 10);
  assert!(!diff.model.cfg_a_recover && diff.actual.cfg_a_recover);
  assert_eq!(diff.model.cfg_b_timeout, 10);
  assert_eq!(diff.actual.cfg_b_timeout, 15);
  assert!(diff.model.cfg_c_recover && !diff.actual.cfg_c_recover);

  let diff = replay(&traces.wrong_exit_code_breaks_invariant_test).expect_err("wrong exit code must diverge");
  assert_eq!(diff.action, "resolveExitCode(ReasonClusterDowning)");
  assert_eq!(diff.model.exit_code, 0);
  assert_eq!(diff.actual.exit_code, -1);
}
