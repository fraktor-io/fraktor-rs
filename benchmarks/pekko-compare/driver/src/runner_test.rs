// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;

use serde_json::{json, Value};

use super::*;
use crate::{plan::DENSITY, trial};

const PEKKO_STREAM: &str = "pekko_stream_jvm";
const PEKKO: &str = "pekko_classic_jvm";
const FRAKTOR: &str = "fraktor_classic_std";

fn first(suite: Suite, round: usize, trial: usize) -> &'static str {
  order(suite, round, trial)[0].name
}

#[test]
fn each_implementation_goes_first_in_every_other_round() {
  assert_eq!([1, 2, 3, 4].map(|round| first(Suite::Classic, round, 0)), [PEKKO, FRAKTOR, PEKKO, FRAKTOR]);
  assert_eq!([0, 1, 2, 3].map(|index| first(Suite::Classic, 1, index)), [PEKKO, FRAKTOR, PEKKO, FRAKTOR]);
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
fn the_collectors_take_turns_with_fraktor() {
  let names = |round| order(Suite::Tail, round, 0).iter().map(|implementation| implementation.name).collect::<Vec<_>>();
  let (g1, z) = ("pekko_classic_jvm_g1gc", "pekko_classic_jvm_zgc");
  assert_eq!([1, 2, 3].map(names), [[g1, z, FRAKTOR], [z, FRAKTOR, g1], [FRAKTOR, g1, z]]);
}

#[test]
fn every_jvm_gets_one_collector_and_the_heap_of_its_trial() {
  let options = |suite: Suite, index: usize, name| jvm_options(&Plan::FULL, suite.implementations()[index], name);
  let fixed = [NATIVE_ACCESS, "-XX:+UseG1GC", "-Xms2g", "-Xmx2g"];
  for suite in [Suite::Classic, Suite::Typed, Suite::Stream] {
    assert_eq!(options(suite, 1, suite.scenarios()[0].id), fixed);
    assert_eq!(options(suite, 1, RESOURCES), fixed[..2]);
    assert!(options(suite, 0, RESOURCES).is_empty());
  }
  assert_eq!(options(Suite::Tail, 1, "tail_steady"), fixed);
  assert_eq!(options(Suite::Tail, 2, "tail_steady"), [NATIVE_ACCESS, "-XX:+UseZGC", "-Xms2g", "-Xmx2g"]);
  for name in [COLD_START, "density_1k", "density_10k", "density_100k"] {
    assert_eq!(options(Suite::Cold, 1, name), fixed[..2], "{name}");
  }
}

fn latencies(implementation: &str) -> Value {
  let figures = json!({
    "measured_requests": 2_000, "wall_ns": 4e7, "cpu_user_ns": 1.0, "cpu_system_ns": 1.0, "generator_cpu_ns": 1.0,
  });
  json!({
    "implementation": implementation,
    "trial": "tail_steady",
    "samples_ns": [],
    "latency_ns": [[1_000, 1_998], [9_000, 2]],
    "figures": figures,
  })
}

#[test]
fn a_jvm_that_runs_another_collector_is_refused() {
  let (g1, z) = ("pekko_classic_jvm_g1gc", "pekko_classic_jvm_zgc");
  let read = |expected, printed: &Value| {
    read_output(&Plan::SMOKE, Suite::Tail, expected, "tail_steady", &printed.to_string()).map(drop)
  };
  for (expected, other) in [(g1, z), (z, g1)] {
    assert_eq!(read(expected, &latencies(expected)), Ok(()));
    let refusal = format!("the trial printed the figures of \"{other}\"/\"tail_steady\"");
    assert_eq!(read(expected, &latencies(other)), Err(refusal));
  }
}

#[test]
fn a_tail_trial_needs_every_latency_and_the_rate_of_its_plan() {
  let read = |plan: &Plan, change: fn(&mut Value)| {
    let mut output = latencies(FRAKTOR);
    change(&mut output);
    read_output(plan, Suite::Tail, FRAKTOR, "tail_steady", &output.to_string()).map(drop)
  };
  let refused = |reason: &str| Err(reason.to_owned());
  assert_eq!(read(&Plan::SMOKE, |_| ()), Ok(()));
  assert_eq!(
    read(&Plan::SMOKE, |output| output["latency_ns"] = json!([[1_000, 1_999]])),
    refused("the trial printed 1999 latencies, not 2000")
  );
  assert_eq!(
    read(&Plan::SMOKE, |output| output["latency_ns"] = Value::Null),
    refused("the trial printed 0 latencies, not 2000")
  );
  assert_eq!(
    read(&Plan::SMOKE, |output| output["figures"]["measured_requests"] = json!(1_999)),
    refused("measured_requests is 1999, not 2000")
  );
  // 2,000 requests, one every 20 us, are due within 40 ms.
  assert_eq!(
    read(&Plan::SMOKE, |output| output["figures"]["wall_ns"] = json!(2e7)),
    refused("sent too fast: the requests took 0.50 times as long as their schedule")
  );
  let full = Plan { smoke: false, ..Plan::SMOKE };
  assert_eq!(read(&full, |_| ()), Ok(()));
  assert_eq!(
    read(&full, |output| output["figures"]["wall_ns"] = json!(4.4e7)),
    refused("overloaded: the requests took 1.10 times as long as their schedule")
  );
}

fn shell(script: &str) -> Command {
  let mut command = Command::new("sh");
  command.args(["-c", script]);
  command
}

#[test]
fn the_first_reply_is_timed_and_not_the_end_of_the_process() {
  let start = Instant::now();
  let (time, rest) = time_first_reply(&mut shell("echo first reply; sleep 1; echo the figures")).expect("a reply");
  let after = start.elapsed() - time;
  assert!(after > Duration::from_millis(500), "the process ended {after:?} after its first reply");
  assert_eq!(rest, "the figures\n");
}

#[test]
fn a_process_without_a_first_reply_is_refused() {
  let refusal = |script| time_first_reply(&mut shell(script)).map(drop).unwrap_err();
  assert_eq!(refusal("echo something else"), "the trial printed \"something else\\n\" instead of \"first reply\"");
  assert_eq!(refusal("true"), "the trial printed \"\" instead of \"first reply\"");
  assert_eq!(refusal("echo first reply; echo no memory >&2; exit 3"), "exit status: 3: no memory");
}

#[test]
fn a_trial_of_the_other_suite_is_refused() {
  let refusal = read_output(&Plan::SMOKE, Suite::Typed, "pekko_typed_jvm", "ping_pong", &printed().to_string());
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
      read_output(&Plan::SMOKE, suite, suite.implementations()[0].name, name, &output.to_string())
        .unwrap_or_else(|error| panic!("{suite:?} {name}: {error}"));
    }
  }
}

#[test]
fn every_tail_and_density_trial_of_fraktor_prints_what_the_driver_reads() {
  let printed = |suite, name| {
    let steps = Cell::new(0);
    let output = trial::run(suite, name, &Plan::SMOKE, &|| steps.set(steps.get() + 1)).expect("run the trial");
    (read_output(&Plan::SMOKE, suite, FRAKTOR, name, &output.to_string()), steps.get())
  };
  for name in Suite::Tail.trials() {
    let (output, steps) = printed(Suite::Tail, name);
    assert!(output.is_ok(), "{name}: {output:?}");
    // The start, the warm-up and the end.
    assert_eq!(steps, 1 + Plan::SMOKE.warm_up_batches + 1, "{name}");
  }
  for name in DENSITY {
    let (output, steps) = printed(Suite::Cold, name);
    assert!(output.is_ok(), "{name}: {output:?}");
    // The actor that loads the code, the idle actors and the end.
    assert_eq!(steps, 3, "{name}");
  }
  let (output, _) = printed(Suite::Cold, COLD_START);
  assert!(output.is_ok(), "{output:?}");
}

#[test]
fn a_trial_that_holds_the_wrong_things_is_refused() {
  let printed = json!({
    "implementation": PEKKO_STREAM,
    "trial": RESOURCES,
    "samples_ns": [],
    "figures": { "held_streams": 16, "idle_cpu_pct": 0.5, "max_rss_kib": 1024 },
  });
  let read = |suite, output: &Value| read_output(&Plan::SMOKE, suite, PEKKO_STREAM, RESOURCES, &output.to_string());
  assert_eq!(read(Suite::Stream, &printed), Ok(printed.clone()));
  assert_eq!(read(Suite::Classic, &printed), Err("held_actors is null, not 16".into()));
  let mut fewer = printed;
  fewer["figures"]["held_streams"] = json!(15);
  assert_eq!(read(Suite::Stream, &fewer), Err("held_streams is 15, not 16".into()));
}

#[test]
fn a_scenario_of_another_suite_is_refused() {
  for (suite, name) in [
    (Suite::Classic, "batch"),
    (Suite::Typed, "map_async"),
    (Suite::Stream, "ping_pong"),
    (Suite::Tail, "ping_pong"),
    (Suite::Cold, RESOURCES),
  ] {
    assert_eq!(trial::run(suite, name, &Plan::SMOKE, &|| ()), Err(format!("unknown trial {name:?}")));
  }
}
