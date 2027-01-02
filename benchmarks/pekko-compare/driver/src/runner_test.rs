// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;

use serde_json::{json, Value};

use super::*;
use crate::trial;

const PEKKO: &str = "pekko_classic_jvm";
const FRAKTOR: &str = "fraktor_classic_std";

#[test]
fn each_implementation_goes_first_in_every_other_round() {
  assert_eq!([1, 2, 3, 4].map(|round| order(Suite::Classic, round, 0)[0]), [PEKKO, FRAKTOR, PEKKO, FRAKTOR]);
  assert_eq!([0, 1, 2, 3].map(|index| order(Suite::Classic, 1, index)[0]), [PEKKO, FRAKTOR, PEKKO, FRAKTOR]);
}

fn printed() -> Value {
  json!({
    "implementation": PEKKO,
    "trial": "ping_pong",
    "samples_ns": [1.0, 2.0, 3.0],
    "figures": { "measured_batches": 3, "wall_ns": 6.0, "cpu_user_ns": 5.0, "cpu_system_ns": 1.0 },
  })
}

fn read(output: &Value) -> Result<Value, String> {
  read_output(&Plan::SMOKE, Suite::Classic, PEKKO, "ping_pong", &format!("a line of the log\n{output}\n"))
}

#[test]
fn the_last_line_of_a_trial_is_its_output() {
  assert_eq!(read(&printed()), Ok(printed()));
}

#[test]
fn a_trial_that_did_other_work_is_refused() {
  let refused = |change: fn(&mut Value)| {
    let mut output = printed();
    change(&mut output);
    read(&output).unwrap_err()
  };
  assert_eq!(refused(|o| o["figures"]["measured_batches"] = json!(2)), "measured_batches is 2, not 3");
  assert_eq!(refused(|o| o["samples_ns"] = json!([1.0, 2.0])), "the trial printed the samples [1.0,2.0], not 3 times");
  assert_eq!(
    refused(|o| o["samples_ns"] = json!([1.0, 2.0, 0.0])),
    "the trial printed the samples [1.0,2.0,0.0], not 3 times"
  );
  assert_eq!(refused(|o| o["figures"]["wall_ns"] = Value::Null), "the trial printed no wall_ns");
  assert_eq!(
    refused(|o| o["trial"] = json!("spawn_lifecycle")),
    "the trial printed the figures of \"pekko_classic_jvm\"/\"spawn_lifecycle\""
  );
}

#[test]
fn a_trial_of_the_other_suite_is_refused() {
  let refusal = read_output(&Plan::SMOKE, Suite::Typed, Suite::Typed.pekko(), "ping_pong", &printed().to_string());
  assert_eq!(refusal, Err("the trial printed the figures of \"pekko_classic_jvm\"/\"ping_pong\"".into()));
}

#[test]
fn every_trial_of_fraktor_prints_what_the_driver_reads() {
  for suite in [Suite::Classic, Suite::Typed, Suite::Stream] {
    for name in suite.trials() {
      let steps = Cell::new(0);
      let output = trial::run(suite, name, &Plan::SMOKE, &|| steps.set(steps.get() + 1)).expect("run the trial");
      // The start, the end and every batch. `resources` runs one batch of some scenarios and holds
      // idle actors or streams, whose start and end count.
      let mixed = if suite == Suite::Stream { 6 } else { 2 };
      let batches =
        if name == RESOURCES { mixed } else { Plan::SMOKE.warm_up_batches + Plan::SMOKE.measured_batches() };
      let held = if name == RESOURCES { 2 } else { 0 };
      assert_eq!(steps.get(), 2 + batches + held, "{suite:?} {name}");
      read_output(&Plan::SMOKE, suite, suite.fraktor(), name, &output.to_string())
        .unwrap_or_else(|error| panic!("{suite:?} {name}: {error}"));
    }
  }
}

#[test]
fn a_trial_that_holds_the_wrong_things_is_refused() {
  let printed = json!({
    "implementation": Suite::Stream.pekko(),
    "trial": RESOURCES,
    "samples_ns": [],
    "figures": { "held_streams": 16, "idle_cpu_pct": 0.5, "max_rss_kib": 1024 },
  });
  let read =
    |suite, output: &Value| read_output(&Plan::SMOKE, suite, Suite::Stream.pekko(), RESOURCES, &output.to_string());
  assert_eq!(read(Suite::Stream, &printed), Ok(printed.clone()));
  assert_eq!(read(Suite::Classic, &printed), Err("held_actors is null, not 16".into()));
  let mut fewer = printed;
  fewer["figures"]["held_streams"] = json!(15);
  assert_eq!(read(Suite::Stream, &fewer), Err("held_streams is 15, not 16".into()));
}

#[test]
fn a_scenario_of_another_suite_is_refused() {
  for (suite, name) in [(Suite::Classic, "batch"), (Suite::Typed, "map_async"), (Suite::Stream, "ping_pong")] {
    assert_eq!(trial::run(suite, name, &Plan::SMOKE, &|| ()), Err(format!("unknown trial {name:?}")));
  }
}
