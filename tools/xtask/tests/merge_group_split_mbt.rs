// SPDX-License-Identifier: Apache-2.0
//! Replays every scenario of `tools/xtask/specs/merge_group_split.qnt` with 2, 4, 8 and 16 jobs
//! under every schedule, through the placement and the comparison `xtask merge-group-split` runs
//! (#2177).

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use check_domain::merge_group_split::{
  place, split_verdict, Build as Part, Placement, ShardCount, SplitBuild, SplitFacts, Suite,
};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SCENARIOS: [&str; 11] = [
  "whole",
  "name-dropped",
  "name-in-both",
  "shard-dropped",
  "package-not-left-out",
  "examples-forgotten",
  "exclusion-forgotten",
  "examples-as-tests",
  "features-narrowed",
  "empty-graph",
  "kind-unsupported",
];
/// The jobs of an event, and its name.
const SCHEDULES: [[(&str, &str); 4]; 5] = [
  [("all", "check"), ("all", "pass"), ("all", "cancel"), ("all", "check")],
  [("last", "check"), ("last", "pass"), ("all but last", "check"), ("all but last", "pass")],
  [("all", "check"), ("all but last", "pass"), ("last", "fail"), ("last", "pass")],
  [("first", "check"), ("first", "fail"), ("all but first", "cancel"), ("all but first", "check")],
  [("all but last", "check"), ("last", "cancel"), ("all but last", "pass"), ("last", "check")],
];
const TURNS_PER_CASE: usize = 6;
const TURNS_PER_COUNT: usize = TURNS_PER_CASE * SCHEDULES.len();
const TURNS_PER_SCENARIO: usize = TURNS_PER_COUNT * ShardCount::ALL.len();
const TURNS: usize = TURNS_PER_SCENARIO * SCENARIOS.len();
/// The most jobs of the model. Its map of phases has "none" for the jobs that are not there.
const JOBS: u32 = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  /// The last job runs a part of all tests as before the split, whatever the check says.
  FallsBack,
  /// An empty unit graph counts as one that was compared.
  EmptyAccepted,
  /// A suite no shard can select is left out without a word.
  UnsupportedSkipped,
  /// The check does not miss what the shards after the second would build.
  LaterShardsSkipped,
  /// The placement of two shards, whatever the number of shards is.
  CountIgnored,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Target {
  name:     String,
  kind:     String,
  package:  String,
  features: String,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Build {
  target: Target,
  shard:  u32,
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
struct World {
  scenario: String,
  count:    u32,
  builds:   BTreeSet<Build>,
  facts:    Facts,
  verdict:  String,
  phases:   BTreeMap<u32, String>,
  ran:      BTreeSet<Build>,
  gate:     String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  turn:  usize,
  world: World,
}

fn target(name: &str, kind: &str) -> Target {
  Target { name: name.into(), kind: kind.into(), package: String::new(), features: "workspace".into() }
}

fn integration(package: &str) -> Target {
  Target { package: package.into(), ..target("integration", "test") }
}

fn is_suite(target: &Target) -> bool {
  ["lib", "test", "other"].contains(&target.kind.as_str())
}

/// What `xtask` reads from a target, with the hashes that the model gives the names.
fn suite(target: &Target) -> Suite {
  let slot = |package: &str| "abcd".find(package).unwrap() as u8;
  match (target.kind.as_str(), target.name.as_str()) {
    | ("lib", _) => Suite::Lib,
    | ("test", "integration") => Suite::Integration { slot: slot(&target.package) },
    | ("test", "held") => Suite::Held,
    | ("test", "early") => Suite::Named { bucket: 10 },
    | ("test", "middle") => Suite::Named { bucket: 100 },
    | ("test", _) => Suite::Named { bucket: 200 },
    | _ => Suite::Other,
  }
}

struct Split {
  count:       ShardCount,
  today:       Vec<Target>,
  builds:      Vec<Build>,
  examples:    Vec<Target>,
  unsupported: u32,
}

impl Split {
  fn shard_of(target: &Target, count: ShardCount) -> Option<u32> {
    match place(suite(target), count) {
      | Placement::Run(shard) => Some(shard.number()),
      | Placement::Unsupported => None,
    }
  }

  fn whole(mut today: Vec<Target>, count: ShardCount, fault: Option<Fault>) -> Self {
    let placed = if fault == Some(Fault::CountIgnored) { ShardCount::Two } else { count };
    let (mut builds, mut unsupported) = (vec![], vec![]);
    for target in today.iter().filter(|target| is_suite(target)).cloned() {
      match Self::shard_of(&target, placed) {
        | Some(shard) => builds.push(Build { target, shard }),
        | None => unsupported.push(target),
      }
    }
    if fault == Some(Fault::UnsupportedSkipped) {
      today.retain(|target| !unsupported.contains(target));
      unsupported.clear();
    }
    let examples = today.iter().filter(|target| target.kind == "example").cloned().collect();
    Self { count, today, builds, examples, unsupported: unsupported.len() as u32 }
  }

  fn of(scenario: &str, count: ShardCount, fault: Option<Fault>) -> Self {
    let mut today: Vec<_> = ["a", "b", "c", "d"].map(integration).into();
    today.extend([("unit", "lib"), ("held", "test"), ("early", "test")].map(|(name, kind)| target(name, kind)));
    today.extend([("middle", "test"), ("late", "test"), ("demo", "example")].map(|(name, kind)| target(name, kind)));
    if scenario == "empty-graph" {
      today.clear();
    } else if scenario == "kind-unsupported" {
      today.push(target("tool", "other"));
    }
    let mut split = Self::whole(today, count, fault);
    let builds = &mut split.builds;
    let first = |target: Target| Build { target, shard: 1 };
    match scenario {
      | "name-dropped" => builds.retain(|build| build.target.name != "early"),
      | "name-in-both" => builds.push(first(target("late", "test"))),
      | "shard-dropped" => builds.retain(|build| build.shard != count.number()),
      | "package-not-left-out" => {
        let build = Build { target: integration("a"), shard: Self::shard_of(&integration("b"), count).unwrap() };
        if !builds.contains(&build) {
          builds.push(build);
        }
      },
      | "examples-forgotten" => split.examples.clear(),
      | "exclusion-forgotten" => builds.push(first(target("heldUnit", "lib"))),
      | "examples-as-tests" => split.examples = vec![target("demo", "example-test")],
      | "features-narrowed" => {
        builds.iter_mut().filter(|build| build.shard == 2).for_each(|build| build.target.features = "package".into())
      },
      | "whole" | "empty-graph" | "kind-unsupported" => {},
      | other => panic!("the driver does not know the scenario {other}"),
    }
    split
  }

  fn judge(&self, fault: Option<Fault>) -> (Facts, String) {
    let later_skipped = fault == Some(Fault::LaterShardsSkipped);
    let suites: Vec<_> = self.today.iter().filter(|target| is_suite(target)).cloned().collect();
    let part = |shard: u32| -> Vec<Target> {
      let builds = self.builds.iter().filter(|build| build.shard == shard);
      builds.map(|build| build.target.clone()).collect()
    };
    let parts: Vec<_> = (1..=self.count.number()).map(part).collect();
    let shards: Vec<_> = parts.iter().map(|part| Part { units: part, suites: part }).collect();
    let mut compared = self.today.clone();
    if later_skipped {
      compared.retain(|target| Self::shard_of(target, self.count).is_none_or(|shard| shard <= 2));
    }
    let split =
      SplitBuild { today: Part { units: &compared, suites: &suites }, shards: &shards, examples: &self.examples };
    let SplitFacts { suites, missing, extra, built_twice, unsupported } = split.facts(self.unsupported);
    let extra = if later_skipped { 0 } else { extra };
    let read = if fault == Some(Fault::EmptyAccepted) { suites.max(1) } else { suites };
    let verdict = split_verdict(SplitFacts { suites: read, missing, extra, built_twice, unsupported });
    // The fault changes what the verdict reads and not what was counted.
    (Facts { suites, missing, extra, built_twice, unsupported }, format!("{verdict:?}"))
  }
}

fn open(case: usize, fault: Option<Fault>) -> World {
  let scenario = SCENARIOS[case * TURNS_PER_CASE / TURNS_PER_SCENARIO];
  let count = ShardCount::ALL[case / SCHEDULES.len() % ShardCount::ALL.len()];
  let split = Split::of(scenario, count, fault);
  let (facts, verdict) = split.judge(fault);
  let phase = |job| if job <= count.number() { "waiting" } else { "none" };
  World {
    scenario: scenario.into(),
    count: count.number(),
    builds: split.builds.into_iter().collect(),
    facts,
    verdict,
    phases: (1..=JOBS).map(|job| (job, phase(job).to_owned())).collect(),
    ran: BTreeSet::new(),
    gate: "pending".into(),
  }
}

fn jobs(group: &str, count: u32) -> std::ops::RangeInclusive<u32> {
  match group {
    | "first" => 1..=1,
    | "last" => count..=count,
    | "all but first" => 2..=count,
    | "all but last" => 1..=count - 1,
    | _ => 1..=count,
  }
}

fn happen(world: &mut World, job: u32, event: &str, fault: Option<Fault>) {
  let falls_back = fault == Some(Fault::FallsBack) && job == world.count;
  let phase = world.phases.get_mut(&job).unwrap();
  *phase = match (event, phase.as_str()) {
    | ("check", "waiting") if world.verdict == "Complete" || falls_back => "checked",
    | ("check", "waiting") => "failed",
    | ("pass", "checked") if falls_back => {
      let part_of_all = ["held", "early"].map(|name| Build { target: target(name, "test"), shard: job });
      world.ran.extend(part_of_all);
      "passed"
    },
    | ("pass", "checked") => {
      world.ran.extend(world.builds.iter().filter(|build| build.shard == job).cloned());
      "passed"
    },
    | ("fail", "checked") => "failed",
    | ("cancel", "waiting" | "checked") => "cancelled",
    | _ => return,
  }
  .into();
}

fn decide(world: &mut World) {
  let phases = || world.phases.values().map(String::as_str);
  if phases().all(|phase| !["waiting", "checked"].contains(&phase)) {
    world.gate = if phases().all(|phase| ["passed", "none"].contains(&phase)) { "pass" } else { "fail" }.into();
  }
}

struct Replay {
  observations: Rc<RefCell<Vec<View>>>,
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
      | 0 => self.world = open(case, self.fault),
      | 5 => decide(&mut self.world),
      | place => {
        let (group, event) = SCHEDULES[case % SCHEDULES.len()][place - 1];
        jobs(group, self.world.count).for_each(|job| happen(&mut self.world, job, event, self.fault));
      },
    }
    self.observations.borrow_mut().push(View { turn, world: self.world.clone() });
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Vec<View>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let result = run_test(Replay { observations: Rc::clone(&observations), world: open(0, fault), fault }, Config {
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

/// The first turn of a scenario with `count` jobs.
fn opening(scenario: &str, count: ShardCount) -> usize {
  let scenario = SCENARIOS.iter().position(|name| *name == scenario).unwrap();
  let count = ShardCount::ALL.iter().position(|other| *other == count).unwrap();
  scenario * TURNS_PER_SCENARIO + count * TURNS_PER_COUNT
}

#[test]
fn replays_every_split_with_every_number_of_jobs_under_every_schedule() {
  let (result, observations) = replay(None);
  result.unwrap();
  assert_eq!(observations.len(), TURNS);
  let passed = observations.iter().filter(|view| view.world.gate == "pass");
  let passed: BTreeSet<_> = passed.map(|view| (view.world.scenario.as_str(), view.world.count)).collect();
  // Two shards take `integration` of every package in one of them, so none is left out.
  let harmless = ("package-not-left-out", 2);
  assert_eq!(passed, BTreeSet::from([("whole", 2), ("whole", 4), ("whole", 8), ("whole", 16), harmless]));
}

#[test]
fn rejects_one_job_that_falls_back() {
  let view = first_divergence(Fault::FallsBack);
  assert_eq!(view.turn, 2, "the pass of both jobs in the whole split");
  let again = |build: &&Build| build.target.name == "early";
  assert_eq!(view.world.ran.iter().filter(again).count(), 2, "step 2 ran repeats early in job 2");
  assert!(!view.world.ran.iter().any(|build| build.target.name == "late"), "step 2 ran loses late");
}

#[test]
fn rejects_accepting_an_empty_graph() {
  let view = first_divergence(Fault::EmptyAccepted);
  assert_eq!(view.turn, opening("empty-graph", ShardCount::Two), "the first turn of the empty graph");
  assert_eq!(view.world.verdict, "Complete", "the verdict accepted the empty graph instead of Empty");
}

#[test]
fn rejects_skipping_an_unsupported_suite() {
  let view = first_divergence(Fault::UnsupportedSkipped);
  assert_eq!(view.turn, opening("kind-unsupported", ShardCount::Two), "the first turn of the unsupported kind");
  assert_eq!(view.world.verdict, "Complete", "the verdict accepted `tool` instead of Unsupported");
}

/// The last of four shards selects nothing.
#[test]
fn rejects_skipping_the_shards_after_the_second() {
  let view = first_divergence(Fault::LaterShardsSkipped);
  assert_eq!(view.turn, opening("shard-dropped", ShardCount::Four), "the first turn without shard 4");
  assert!(!view.world.builds.iter().any(|build| build.shard == 4), "no shard builds what shard 4 lost");
  assert_eq!(view.world.verdict, "Complete", "the verdict accepted the lost shard 4 instead of Missing");
}

#[test]
fn rejects_a_placement_that_ignores_the_number_of_shards() {
  let view = first_divergence(Fault::CountIgnored);
  assert_eq!(view.turn, opening("whole", ShardCount::Four), "the first turn with four jobs");
  let shard = view.world.builds.iter().find(|build| build.target == integration("a")).unwrap().shard;
  assert_eq!(shard, 2, "builds has `integration` of package a in shard 2 instead of 3");
}
