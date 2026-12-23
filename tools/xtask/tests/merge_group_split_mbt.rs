// SPDX-License-Identifier: Apache-2.0
//! Replays every scenario of `tools/xtask/specs/merge_group_split.qnt` under every schedule of the
//! two jobs, through the placement and the comparison `xtask merge-group-split` runs (#2177).

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use check_domain::merge_group_split::{place, split_verdict, Build, Placement, Shard, SplitBuild, SuiteKind};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SCENARIOS: [&str; 9] = [
  "whole",
  "name-dropped",
  "name-in-both",
  "examples-forgotten",
  "exclusion-forgotten",
  "examples-as-tests",
  "features-narrowed",
  "empty-graph",
  "kind-unsupported",
];
const SCHEDULES: [[(Shard, &str); 4]; 5] = [
  [(Shard::First, "check"), (Shard::Second, "check"), (Shard::First, "pass"), (Shard::Second, "pass")],
  [(Shard::Second, "check"), (Shard::Second, "pass"), (Shard::First, "check"), (Shard::First, "pass")],
  [(Shard::First, "check"), (Shard::First, "pass"), (Shard::Second, "check"), (Shard::Second, "fail")],
  [(Shard::First, "check"), (Shard::First, "fail"), (Shard::Second, "cancel"), (Shard::Second, "check")],
  [(Shard::Second, "check"), (Shard::First, "cancel"), (Shard::Second, "pass"), (Shard::First, "check")],
];
const TURNS_PER_CASE: usize = 6;
const TURNS: usize = TURNS_PER_CASE * SCHEDULES.len() * SCENARIOS.len();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  /// The second job runs its half of all tests as before the split, whatever the check says.
  FallsBack,
  /// An empty unit graph counts as one that was compared.
  EmptyAccepted,
  /// A suite neither shard can select is left out without a word.
  UnsupportedSkipped,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Target {
  name:     String,
  kind:     String,
  features: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Facts {
  suites:      u32,
  missing:     u32,
  extra:       u32,
  built_twice: u32,
  unsupported: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct World {
  scenario:   String,
  facts:      Facts,
  verdict:    String,
  first:      String,
  second:     String,
  ran_first:  BTreeSet<Target>,
  ran_second: BTreeSet<Target>,
  gate:       String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  turn:  usize,
  world: World,
}

fn target(name: &str, kind: &str) -> Target {
  Target { name: name.into(), kind: kind.into(), features: "workspace".into() }
}

fn is_suite(target: &Target) -> bool {
  ["lib", "test", "other"].contains(&target.kind.as_str())
}

fn suites(units: &[Target]) -> Vec<Target> {
  units.iter().filter(|target| is_suite(target)).cloned().collect()
}

struct Split {
  today:       Vec<Target>,
  first:       Vec<Target>,
  second:      Vec<Target>,
  examples:    Vec<Target>,
  unsupported: u32,
}

impl Split {
  fn whole(mut today: Vec<Target>, fault: Option<Fault>) -> Self {
    let (mut first, mut second, mut unsupported) = (vec![], vec![], vec![]);
    for suite in suites(&today) {
      let kind = match suite.kind.as_str() {
        | "lib" => SuiteKind::Lib,
        | "test" => SuiteKind::Test,
        | _ => SuiteKind::Other,
      };
      let pinned = ["held", "integration"].contains(&suite.name.as_str());
      let low = ["early", "held", "integration"].contains(&suite.name.as_str());
      match place(kind, pinned, low) {
        | Placement::Run(Shard::First) => first.push(suite),
        | Placement::Run(Shard::Second) => second.push(suite),
        | Placement::Unsupported => unsupported.push(suite),
      }
    }
    if fault == Some(Fault::UnsupportedSkipped) {
      today.retain(|target| !unsupported.contains(target));
      unsupported.clear();
    }
    let examples = today.iter().filter(|target| target.kind == "example").cloned().collect();
    Self { today, first, second, examples, unsupported: unsupported.len() as u32 }
  }

  fn of(scenario: &str, fault: Option<Fault>) -> Self {
    let mut today = vec![
      target("unit", "lib"),
      target("held", "test"),
      target("integration", "test"),
      target("early", "test"),
      target("late", "test"),
      target("demo", "example"),
    ];
    if scenario == "empty-graph" {
      today.clear();
    } else if scenario == "kind-unsupported" {
      today.push(target("tool", "other"));
    }
    let mut split = Self::whole(today, fault);
    match scenario {
      | "name-dropped" => split.first.retain(|target| target.name != "early"),
      | "name-in-both" => split.first.push(target("late", "test")),
      | "examples-forgotten" => split.examples.clear(),
      | "exclusion-forgotten" => split.first.push(target("heldUnit", "lib")),
      | "examples-as-tests" => split.examples = vec![target("demo", "example-test")],
      | "features-narrowed" => split.second.iter_mut().for_each(|target| target.features = "package".into()),
      | "whole" | "empty-graph" | "kind-unsupported" => {},
      | other => panic!("the driver does not know the scenario {other}"),
    }
    split
  }

  fn judge(&self, fault: Option<Fault>) -> (Facts, String) {
    let today = suites(&self.today);
    let build = SplitBuild {
      today:    Build { units: &self.today, suites: &today },
      first:    Build { units: &self.first, suites: &self.first },
      second:   Build { units: &self.second, suites: &self.second },
      examples: &self.examples,
    };
    let mut facts = build.facts(self.unsupported);
    if fault == Some(Fault::EmptyAccepted) {
      facts.suites = facts.suites.max(1);
    }
    let verdict = format!("{:?}", split_verdict(facts));
    let facts = Facts {
      // The fault changes what the verdict reads and not what was counted.
      suites:      today.len() as u32,
      missing:     facts.missing,
      extra:       facts.extra,
      built_twice: facts.built_twice,
      unsupported: facts.unsupported,
    };
    (facts, verdict)
  }
}

fn open(case: usize, fault: Option<Fault>) -> (Split, World) {
  let scenario = SCENARIOS[case / SCHEDULES.len()];
  let split = Split::of(scenario, fault);
  let (facts, verdict) = split.judge(fault);
  let world = World {
    scenario: scenario.into(),
    facts,
    verdict,
    first: "waiting".into(),
    second: "waiting".into(),
    ran_first: BTreeSet::new(),
    ran_second: BTreeSet::new(),
    gate: "pending".into(),
  };
  (split, world)
}

fn ended(phase: &str) -> bool {
  ["passed", "failed", "cancelled"].contains(&phase)
}

fn happen(split: &Split, world: &mut World, (shard, event): (Shard, &str), fault: Option<Fault>) {
  let (phase, ran, own) = match shard {
    | Shard::First => (&mut world.first, &mut world.ran_first, &split.first),
    | Shard::Second => (&mut world.second, &mut world.ran_second, &split.second),
  };
  let falls_back = fault == Some(Fault::FallsBack) && shard == Shard::Second;
  *phase = match (event, phase.as_str()) {
    | ("check", "waiting") if world.verdict == "Complete" || falls_back => "checked",
    | ("check", "waiting") => "failed",
    | ("pass", "checked") => {
      let half_of_all = [target("held", "test"), target("integration", "test"), target("early", "test")];
      *ran = if falls_back { BTreeSet::from(half_of_all) } else { own.iter().cloned().collect() };
      "passed"
    },
    | ("fail", "checked") => "failed",
    | ("cancel", "waiting" | "checked") => "cancelled",
    | _ => return,
  }
  .into();
}

fn decide(world: &mut World) {
  if ended(&world.first) && ended(&world.second) {
    world.gate = if world.first == "passed" && world.second == "passed" { "pass" } else { "fail" }.into();
  }
}

struct Replay {
  observations: Rc<RefCell<Vec<View>>>,
  split:        Split,
  world:        World,
  fault:        Option<Fault>,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, _step: &Step) -> Result<()> {
    let turn = self.observations.borrow().len();
    let case = turn / TURNS_PER_CASE;
    match turn % TURNS_PER_CASE {
      | 0 => (self.split, self.world) = open(case, self.fault),
      | 5 => decide(&mut self.world),
      | place => {
        let event = SCHEDULES[case % SCHEDULES.len()][place - 1];
        happen(&self.split, &mut self.world, event, self.fault);
      },
    }
    self.observations.borrow_mut().push(View { turn, world: self.world.clone() });
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Vec<View>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let (split, world) = open(0, fault);
  let result = run_test(Replay { observations: Rc::clone(&observations), split, world, fault }, Config {
    test_name:  format!("merge group split {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/merge_group_split.qnt".into(),
      main:        None,
      init:        Some("first".into()),
      step:        Some("replay".into()),
      max_samples: Some(1),
      max_steps:   Some(TURNS - 1),
      seed:        "0x2177".into(),
    },
  });
  let observations = observations.borrow().clone();
  (result, observations)
}

fn first_divergence(fault: Fault) -> View {
  let (result, observations) = replay(Some(fault));
  let error = result.expect_err("the replay must reach the case the fault changes");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} world divergence: {error:#}");
  observations.last().unwrap().clone()
}

#[test]
fn replays_every_split_under_every_schedule() {
  let (result, observations) = replay(None);
  result.unwrap();
  assert_eq!(observations.len(), TURNS);
  let passed: BTreeSet<_> =
    observations.iter().filter(|view| view.world.gate == "pass").map(|view| view.world.scenario.as_str()).collect();
  assert_eq!(passed, BTreeSet::from(["whole"]));
}

#[test]
fn rejects_one_job_that_falls_back() {
  let view = first_divergence(Fault::FallsBack);
  assert_eq!(view.turn, 4, "the pass of job 2 in the whole split");
  let ran: Vec<_> = view.world.ran_second.iter().map(|target| target.name.as_str()).collect();
  assert_eq!(ran, ["early", "held", "integration"], "step 4 ranSecond repeats early and loses late");
}

#[test]
fn rejects_accepting_an_empty_graph() {
  let view = first_divergence(Fault::EmptyAccepted);
  assert_eq!(view.turn, 7 * SCHEDULES.len() * TURNS_PER_CASE, "the first turn of the empty graph");
  assert_eq!(view.world.scenario, "empty-graph");
  assert_eq!(view.world.verdict, "Complete", "step 210 verdict accepted instead of Empty");
}

#[test]
fn rejects_skipping_an_unsupported_suite() {
  let view = first_divergence(Fault::UnsupportedSkipped);
  assert_eq!(view.turn, 8 * SCHEDULES.len() * TURNS_PER_CASE, "the first turn of the unsupported kind");
  assert_eq!(view.world.scenario, "kind-unsupported");
  assert_eq!(view.world.verdict, "Complete", "step 240 verdict accepted instead of Unsupported for `tool`");
}
