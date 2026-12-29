// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, sync::Arc};

use fraktor_stream_kernel::kernel::operators::MapStage;
use serde::Deserialize;

use crate::testkit::{Script, ScriptRunner};

#[derive(Debug, Deserialize, PartialEq)]
struct State {
  ins: usize,
  outs: isize,
  done: bool,
  remaining: usize,
  demand: usize,
  pulls: usize,
  closing: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

fn observe(runner: &ScriptRunner<i32, i32>) -> State {
  State {
    ins: runner.current_script.pending_ins(),
    outs: runner.current_script.pending_outs(),
    done: runner.current_script.completed(),
    remaining: runner.remaining_demand,
    demand: runner.outstanding_demand,
    pulls: runner.pending_requests,
    closing: runner.completed,
  }
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  actual: State,
  expected: State,
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).unwrap();
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    let (script, seed, overrun) = match name.as_str() {
      | "phaseTest" => (Script::new([(vec![1, 2], vec![3])]), 1, 3),
      | "inputFirstTest" => (Script::new([(vec![1], vec![2]), (vec![2], vec![3])]), 2, 2),
      | "requestFirstTest" => (Script::new([(vec![1], vec![2]), (vec![2], vec![3])]), 6, 2),
      | _ => panic!("unknown run {name}"),
    };
    let stage = Arc::new(MapStage::new(|x: i32| x + 1));
    let mut runner = ScriptRunner::with_seed(script, vec![stage], overrun, 2, 0, seed);
    for (index, row) in rows.into_iter().enumerate() {
      match row.action.as_str() {
        | "init" => {},
        | "first" | "last" => runner.current_script = runner.current_script.provide_input().1,
        | "consume" => runner.current_script = runner.current_script.consume_output(3),
        | "finish" if name == "phaseTest" => runner.current_script = runner.current_script.complete(),
        | "requestOne" if index == 1 => {
          let demand = runner.next_demand();
          runner.request(demand);
          runner.shake_it();
        },
        | "requestOne" => {
          runner.advance();
          runner.shake_it();
        },
        | "feed" | "closeInput" => runner.advance(),
        | "deliver" | "finish" => assert!(runner.shake_it()),
        | action => panic!("unknown action {action}"),
      }
      let actual = observe(&runner);
      if actual != row.s {
        runner.probe.shutdown();
        return Err(Box::new(Divergence { run: name, step: index, action: row.action, actual, expected: row.s }));
      }
    }
    assert!(runner.current_script.completed());
    runner.probe.shutdown();
  }
  Ok(())
}

#[test]
fn script_runner_runs_replay() {
  replay(include_str!("../../../tests/script_runner_traces.json")).unwrap();
}

#[test]
fn rejects_early_release() {
  let diff = replay(include_str!("../../../tests/script_runner_early_release_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("phaseTest", 1, "first"));
  assert_eq!((diff.actual.outs, diff.expected.outs), (0, 1));
  assert_eq!(diff.actual, State { outs: 0, ..diff.expected });
}

#[test]
fn rejects_keep_demand() {
  let diff = replay(include_str!("../../../tests/script_runner_keep_demand_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("requestFirstTest", 4, "deliver"));
  assert_eq!((diff.actual.demand, diff.expected.demand), (1, 2));
  assert_eq!(diff.actual, State { demand: 1, ..diff.expected });
}

#[test]
fn rejects_clamp_completion() {
  let diff = replay(include_str!("../../../tests/script_runner_clamp_completion_traces.json")).unwrap_err();
  assert_eq!((diff.run.as_str(), diff.step, diff.action.as_str()), ("inputFirstTest", 9, "finish"));
  assert_eq!((diff.actual.outs, diff.expected.outs), (-1, 0));
  assert_eq!(diff.actual, State { outs: -1, ..diff.expected });
}
