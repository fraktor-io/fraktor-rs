// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The drops of the values that a behavior of a typed actor owns, on worker threads (#3915), also when
//! the behavior never runs (#4214).
//!
//! Before the fixes a second panic ends the process, so each case also runs in a child process.
//!
//! Also replays `actor-typed/kernel/specs/boundary/typed_behavior_drop_boundary.qnt`.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  io,
  rc::Rc,
};

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, SupervisorStrategy};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestError;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
  ending_typed_behavior::{Ending, EndingBehavior, Shown, Surface},
  frail::in_child_process,
  starting_guardian::StartingGuardian,
  walks::{Difference, Recorder, Walks},
};

const SPEC: &str = "../../actor-typed/kernel/specs/boundary/typed_behavior_drop_boundary.qnt";
const MAIN: &str = "typed_behavior_drop_boundary";
const SEED: &str = "0x3915";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (400, 3);
/// A walk of a broken model starts a behavior and ends it.
const MUTANT_STEPS: usize = 2;

/// Every behavior with every way that it goes in the spec, and the number of values that go.
const CASES: [(Surface, Ending, usize); 42] = [
  (Surface::Handlers, Ending::Stop, 2),
  (Surface::Handlers, Ending::Restart, 2),
  (Surface::Handlers, Ending::SupervisedRestart, 2),
  (Surface::Handlers, Ending::Replace, 2),
  (Surface::MutableState, Ending::Stop, 3),
  (Surface::MutableState, Ending::Restart, 3),
  (Surface::MutableState, Ending::SupervisedRestart, 3),
  (Surface::MutableState, Ending::Replace, 3),
  (Surface::Interceptor, Ending::Stop, 3),
  (Surface::Interceptor, Ending::Restart, 3),
  (Surface::Interceptor, Ending::SupervisedRestart, 3),
  // The interceptor stays around the next behavior.
  (Surface::Interceptor, Ending::Replace, 2),
  (Surface::StopCallback, Ending::Stop, 2),
  (Surface::WaitingMessages, Ending::Stop, 3),
  (Surface::WaitingMessages, Ending::Restart, 3),
  (Surface::PoolFunctions, Ending::Stop, 2),
  (Surface::PoolFunctions, Ending::Restart, 2),
  (Surface::LoadedMessages, Ending::Stop, 2),
  (Surface::UnconfirmedMessages, Ending::Stop, 3),
  (Surface::StashedDeliveries, Ending::Stop, 3),
  (Surface::WorkerMessages, Ending::Stop, 4),
  (Surface::WaitingWork, Ending::Stop, 2),
  (Surface::StoringWork, Ending::Stop, 2),
  (Surface::LoadedWork, Ending::Stop, 2),
  (Surface::StartingGuardian, Ending::Stop, 5),
  (Surface::StartingGuardian, Ending::Fail, 5),
  (Surface::WaitingUnstash, Ending::Stop, 4),
  (Surface::WaitingUnstash, Ending::Restart, 4),
  (Surface::WaitingUnstash, Ending::Fail, 4),
  (Surface::LateAnswer, Ending::Stop, 3),
  (Surface::RefusedRequest, Ending::Fail, 2),
  (Surface::PipedResult, Ending::Stop, 3),
  (Surface::PipedResult, Ending::Fail, 2),
  (Surface::AdaptedMessage, Ending::Stop, 2),
  (Surface::SpawnedAdapters, Ending::Stop, 2),
  (Surface::RegisteredAdapters, Ending::Stop, 2),
  (Surface::RegisteredAdapters, Ending::Restart, 2),
  (Surface::RegisteredAdapters, Ending::Replace, 2),
  (Surface::ReturnedFactory, Ending::SupervisedRestart, 1),
  (Surface::ReturnedFactory, Ending::Fail, 1),
  (Surface::RefusedChildren, Ending::Replace, 2),
  (Surface::RefusedChildren, Ending::Fail, 2),
];

/// The behavior that a test lets go.
enum Live {
  Actor(Box<EndingBehavior>),
  Guardian(Box<StartingGuardian>),
}

impl Live {
  fn start(surface: Surface, ending: Ending) -> Self {
    match surface {
      | Surface::StartingGuardian => Self::Guardian(Box::new(StartingGuardian::start(ending))),
      | _ => Self::Actor(Box::new(EndingBehavior::start(surface, ending))),
    }
  }

  fn end(&mut self) {
    match self {
      | Self::Actor(behavior) => behavior.end(),
      | Self::Guardian(guardian) => guardian.end(),
    }
  }

  fn shown(&self) -> Shown {
    match self {
      | Self::Actor(behavior) => behavior.shown(),
      | Self::Guardian(guardian) => guardian.shown(),
    }
  }
}

/// Puts `behavior` under the supervisor that `ending` needs.
pub(crate) fn supervised<M: Send + 'static>(ending: Ending, behavior: Behavior<M>) -> Behavior<M> {
  if ending != Ending::SupervisedRestart {
    return behavior;
  }
  Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::restart().with_logging_enabled(false))
}

/// What the end of a behavior has to show when `values` values go.
fn end_of(surface: Surface, ending: Ending, values: usize) -> Shown {
  let is_stop = ending.is_stop();
  Shown {
    dropped: values,
    errors: match surface {
      // A message in flight is in no buffer.
      | Surface::StashedDeliveries => 1,
      | _ if surface.is_silent() => 0,
      | _ => values,
    },
    callback_ran: surface == Surface::StopCallback,
    parent_told: is_stop,
    watcher_told: is_stop,
    next_runs: !is_stop,
    others_run: true,
  }
}

/// Lets the behavior go, which has to drop `values` values.
fn end_with(surface: Surface, ending: Ending, values: usize) {
  let mut behavior = Live::start(surface, ending);
  behavior.end();
  assert_eq!(behavior.shown(), end_of(surface, ending, values), "{surface:?}, {ending:?}");
}

#[test]
fn a_stop_drops_both_handlers_by_themselves() {
  in_child_process("typed_behavior_drop_mbt_test::a_stop_drops_both_handlers_by_themselves", || {
    end_with(Surface::Handlers, Ending::Stop, 2);
  });
}

#[test]
fn a_restart_drops_both_handlers_by_themselves() {
  in_child_process("typed_behavior_drop_mbt_test::a_restart_drops_both_handlers_by_themselves", || {
    end_with(Surface::Handlers, Ending::Restart, 2);
  });
}

#[test]
fn a_supervisor_drops_both_handlers_by_themselves() {
  in_child_process("typed_behavior_drop_mbt_test::a_supervisor_drops_both_handlers_by_themselves", || {
    end_with(Surface::Handlers, Ending::SupervisedRestart, 2);
  });
}

#[test]
fn another_behavior_drops_both_handlers_by_themselves() {
  in_child_process("typed_behavior_drop_mbt_test::another_behavior_drops_both_handlers_by_themselves", || {
    end_with(Surface::Handlers, Ending::Replace, 2);
  });
}

#[test]
fn a_stop_drops_a_state_apart_from_its_handlers() {
  in_child_process("typed_behavior_drop_mbt_test::a_stop_drops_a_state_apart_from_its_handlers", || {
    end_with(Surface::MutableState, Ending::Stop, 3);
  });
}

#[test]
fn a_restart_drops_a_state_apart_from_its_handlers() {
  in_child_process("typed_behavior_drop_mbt_test::a_restart_drops_a_state_apart_from_its_handlers", || {
    end_with(Surface::MutableState, Ending::Restart, 3);
  });
}

#[test]
fn a_supervisor_drops_a_state_apart_from_its_handlers() {
  in_child_process("typed_behavior_drop_mbt_test::a_supervisor_drops_a_state_apart_from_its_handlers", || {
    end_with(Surface::MutableState, Ending::SupervisedRestart, 3);
  });
}

#[test]
fn another_behavior_drops_a_state_apart_from_its_handlers() {
  in_child_process("typed_behavior_drop_mbt_test::another_behavior_drops_a_state_apart_from_its_handlers", || {
    end_with(Surface::MutableState, Ending::Replace, 3);
  });
}

#[test]
fn a_stop_drops_an_interceptor_apart_from_the_behavior_inside_it() {
  in_child_process(
    "typed_behavior_drop_mbt_test::a_stop_drops_an_interceptor_apart_from_the_behavior_inside_it",
    || {
      end_with(Surface::Interceptor, Ending::Stop, 3);
    },
  );
}

#[test]
fn a_restart_drops_an_interceptor_apart_from_the_behavior_inside_it() {
  let name = "typed_behavior_drop_mbt_test::a_restart_drops_an_interceptor_apart_from_the_behavior_inside_it";
  in_child_process(name, || end_with(Surface::Interceptor, Ending::Restart, 3));
}

#[test]
fn a_supervisor_drops_an_interceptor_apart_from_the_behavior_inside_it() {
  let name = "typed_behavior_drop_mbt_test::a_supervisor_drops_an_interceptor_apart_from_the_behavior_inside_it";
  in_child_process(name, || end_with(Surface::Interceptor, Ending::SupervisedRestart, 3));
}

#[test]
fn another_behavior_inside_an_interceptor_drops_both_handlers_by_themselves() {
  let name = "typed_behavior_drop_mbt_test::another_behavior_inside_an_interceptor_drops_both_handlers_by_themselves";
  // The interceptor stays around the next behavior.
  in_child_process(name, || end_with(Surface::Interceptor, Ending::Replace, 2));
}

#[test]
fn a_stop_drops_its_callback_apart_from_the_last_behavior() {
  in_child_process("typed_behavior_drop_mbt_test::a_stop_drops_its_callback_apart_from_the_last_behavior", || {
    end_with(Surface::StopCallback, Ending::Stop, 2);
  });
}

#[test]
fn a_stop_drops_each_message_that_waits_for_a_listing_by_itself() {
  in_child_process(
    "typed_behavior_drop_mbt_test::a_stop_drops_each_message_that_waits_for_a_listing_by_itself",
    || {
      end_with(Surface::WaitingMessages, Ending::Stop, 3);
    },
  );
}

#[test]
fn a_restart_drops_each_message_that_waits_for_a_listing_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_restart_drops_each_message_that_waits_for_a_listing_by_itself";
  in_child_process(name, || end_with(Surface::WaitingMessages, Ending::Restart, 3));
}

#[test]
fn a_stop_drops_both_functions_of_a_pool_by_themselves() {
  in_child_process("typed_behavior_drop_mbt_test::a_stop_drops_both_functions_of_a_pool_by_themselves", || {
    end_with(Surface::PoolFunctions, Ending::Stop, 2);
  });
}

#[test]
fn a_restart_drops_both_functions_of_a_pool_by_themselves() {
  in_child_process("typed_behavior_drop_mbt_test::a_restart_drops_both_functions_of_a_pool_by_themselves", || {
    end_with(Surface::PoolFunctions, Ending::Restart, 2);
  });
}

#[test]
fn a_stop_drops_each_message_that_a_queue_has_loaded_by_itself() {
  in_child_process("typed_behavior_drop_mbt_test::a_stop_drops_each_message_that_a_queue_has_loaded_by_itself", || {
    end_with(Surface::LoadedMessages, Ending::Stop, 2);
  });
}

#[test]
fn a_producer_controller_drops_each_unconfirmed_message_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_producer_controller_drops_each_unconfirmed_message_by_itself";
  in_child_process(name, || end_with(Surface::UnconfirmedMessages, Ending::Stop, 3));
}

#[test]
fn a_consumer_controller_drops_the_message_in_flight_and_each_stashed_one_by_itself() {
  let name =
    "typed_behavior_drop_mbt_test::a_consumer_controller_drops_the_message_in_flight_and_each_stashed_one_by_itself";
  in_child_process(name, || end_with(Surface::StashedDeliveries, Ending::Stop, 3));
}

#[test]
fn a_work_pulling_controller_drops_each_unconfirmed_message_of_a_worker_by_itself() {
  let name =
    "typed_behavior_drop_mbt_test::a_work_pulling_controller_drops_each_unconfirmed_message_of_a_worker_by_itself";
  in_child_process(name, || end_with(Surface::WorkerMessages, Ending::Stop, 4));
}

#[test]
fn a_work_pulling_controller_drops_each_message_that_waits_for_a_worker_by_itself() {
  let name =
    "typed_behavior_drop_mbt_test::a_work_pulling_controller_drops_each_message_that_waits_for_a_worker_by_itself";
  in_child_process(name, || end_with(Surface::WaitingWork, Ending::Stop, 2));
}

#[test]
fn a_work_pulling_controller_drops_each_message_that_its_queue_stores_by_itself() {
  let name =
    "typed_behavior_drop_mbt_test::a_work_pulling_controller_drops_each_message_that_its_queue_stores_by_itself";
  in_child_process(name, || end_with(Surface::StoringWork, Ending::Stop, 2));
}

#[test]
fn a_work_pulling_controller_without_a_producer_drops_each_loaded_message_by_itself() {
  let name =
    "typed_behavior_drop_mbt_test::a_work_pulling_controller_without_a_producer_drops_each_loaded_message_by_itself";
  in_child_process(name, || end_with(Surface::LoadedWork, Ending::Stop, 2));
}

#[test]
fn a_failed_start_drops_each_message_that_waits_for_it_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_failed_start_drops_each_message_that_waits_for_it_by_itself";
  in_child_process(name, || end_with(Surface::StartingGuardian, Ending::Stop, 5));
}

#[test]
fn a_guardian_that_panics_as_it_starts_drops_each_message_that_waits_for_it_by_itself() {
  let name =
    "typed_behavior_drop_mbt_test::a_guardian_that_panics_as_it_starts_drops_each_message_that_waits_for_it_by_itself";
  in_child_process(name, || end_with(Surface::StartingGuardian, Ending::Fail, 5));
}

#[test]
fn a_stop_drops_each_unstash_that_an_effector_has_put_off_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_stop_drops_each_unstash_that_an_effector_has_put_off_by_itself";
  in_child_process(name, || end_with(Surface::WaitingUnstash, Ending::Stop, 4));
}

#[test]
fn a_restart_drops_each_unstash_that_an_effector_has_put_off_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_restart_drops_each_unstash_that_an_effector_has_put_off_by_itself";
  in_child_process(name, || end_with(Surface::WaitingUnstash, Ending::Restart, 4));
}

#[test]
fn a_turn_that_panics_drops_each_unstash_behind_it_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_turn_that_panics_drops_each_unstash_behind_it_by_itself";
  in_child_process(name, || end_with(Surface::WaitingUnstash, Ending::Fail, 4));
}

#[test]
fn a_stop_drops_a_late_answer_apart_from_each_function_that_maps_it() {
  let name = "typed_behavior_drop_mbt_test::a_stop_drops_a_late_answer_apart_from_each_function_that_maps_it";
  in_child_process(name, || end_with(Surface::LateAnswer, Ending::Stop, 3));
}

#[test]
fn a_request_that_cannot_be_made_drops_each_function_of_its_ask_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_request_that_cannot_be_made_drops_each_function_of_its_ask_by_itself";
  in_child_process(name, || end_with(Surface::RefusedRequest, Ending::Fail, 2));
}

#[test]
fn a_stop_drops_a_piped_result_apart_from_each_function_that_maps_it() {
  let name = "typed_behavior_drop_mbt_test::a_stop_drops_a_piped_result_apart_from_each_function_that_maps_it";
  in_child_process(name, || end_with(Surface::PipedResult, Ending::Stop, 3));
}

#[test]
fn a_mapper_that_panics_drops_each_function_around_it_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_mapper_that_panics_drops_each_function_around_it_by_itself";
  in_child_process(name, || end_with(Surface::PipedResult, Ending::Fail, 2));
}

#[test]
fn a_stop_drops_a_message_apart_from_the_spawned_adapter_that_it_waits_for() {
  let name = "typed_behavior_drop_mbt_test::a_stop_drops_a_message_apart_from_the_spawned_adapter_that_it_waits_for";
  in_child_process(name, || end_with(Surface::AdaptedMessage, Ending::Stop, 2));
}

#[test]
fn a_stop_drops_each_spawned_adapter_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_stop_drops_each_spawned_adapter_by_itself";
  in_child_process(name, || end_with(Surface::SpawnedAdapters, Ending::Stop, 2));
}

#[test]
fn a_stop_drops_each_registered_adapter_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_stop_drops_each_registered_adapter_by_itself";
  in_child_process(name, || end_with(Surface::RegisteredAdapters, Ending::Stop, 2));
}

#[test]
fn a_restart_drops_each_registered_adapter_by_itself() {
  let name = "typed_behavior_drop_mbt_test::a_restart_drops_each_registered_adapter_by_itself";
  in_child_process(name, || end_with(Surface::RegisteredAdapters, Ending::Restart, 2));
}

#[test]
fn a_registered_adapter_replaces_one_whose_drop_panics() {
  let name = "typed_behavior_drop_mbt_test::a_registered_adapter_replaces_one_whose_drop_panics";
  in_child_process(name, || end_with(Surface::RegisteredAdapters, Ending::Replace, 2));
}

#[test]
fn a_supervisor_restarts_behind_a_returned_factory_that_panics() {
  let name = "typed_behavior_drop_mbt_test::a_supervisor_restarts_behind_a_returned_factory_that_panics";
  in_child_process(name, || end_with(Surface::ReturnedFactory, Ending::SupervisedRestart, 1));
}

#[test]
fn a_returned_factory_that_panics_stops_its_actor() {
  let name = "typed_behavior_drop_mbt_test::a_returned_factory_that_panics_stops_its_actor";
  in_child_process(name, || end_with(Surface::ReturnedFactory, Ending::Fail, 1));
}

#[test]
fn an_actor_that_catches_the_refusals_of_its_children_goes_on() {
  let name = "typed_behavior_drop_mbt_test::an_actor_that_catches_the_refusals_of_its_children_goes_on";
  in_child_process(name, || end_with(Surface::RefusedChildren, Ending::Replace, 2));
}

#[test]
fn a_refused_child_stops_its_parent() {
  let name = "typed_behavior_drop_mbt_test::a_refused_child_stops_its_parent";
  in_child_process(name, || end_with(Surface::RefusedChildren, Ending::Fail, 2));
}

/// What a behavior has shown so far. The name of each field tells which behavior shows it.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(from = "SpecState")]
struct Observed {
  #[serde(flatten)]
  fields: BTreeMap<String, Value>,
}

/// The state of the spec that shows in the system.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  surface: Surface,
  ending: Ending,
  dropped: usize,
  errors: usize,
  callback_ran: bool,
  parent_told: bool,
  watcher_told: bool,
  next_runs: bool,
  others_run: bool,
}

impl From<SpecState> for Observed {
  fn from(spec: SpecState) -> Self {
    let shown = Shown {
      dropped: spec.dropped,
      errors: spec.errors,
      callback_ran: spec.callback_ran,
      parent_told: spec.parent_told,
      watcher_told: spec.watcher_told,
      next_runs: spec.next_runs,
      others_run: spec.others_run,
    };
    Self::of(spec.surface, spec.ending, &shown)
  }
}

impl Observed {
  fn of(surface: Surface, ending: Ending, shown: &Shown) -> Self {
    let shown = match serde_json::to_value(shown).expect("what a behavior shows is plain data") {
      | Value::Object(shown) => shown,
      | other => panic!("what a behavior shows is a record, got {other}"),
    };
    let fields = shown.into_iter().map(|(name, value)| (format!("{surface:?} {ending:?} {name}"), value));
    Self { fields: fields.collect() }
  }
}

/// The behaviors that ended in a walk.
type Ends = BTreeSet<(Surface, Ending)>;

#[derive(Default)]
struct EndingDriver {
  live: Option<(Live, Surface, Ending)>,
  ends: Rc<RefCell<Ends>>,
}

/// The behavior that a step starts.
#[derive(Deserialize)]
struct Chosen {
  surface: Surface,
  ending: Ending,
}

impl ReplayDriver for EndingDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.live = None,
      | "start" | "startWith" => {
        let chosen = step.nondet_pick("chosen").ok_or_else(|| io::Error::other("the step chose no behavior"))?;
        let Chosen { surface, ending } = Chosen::deserialize(chosen.clone())?;
        self.live = Some((Live::start(surface, ending), surface, ending));
      },
      | "rest" => {},
      | action if action == "end" || MUTANTS.iter().any(|(mutant, ..)| action == format!("mutant{mutant}")) => {
        let (behavior, surface, ending) = self.live.as_mut().expect("the walk has started a behavior");
        behavior.end();
        self.ends.borrow_mut().insert((*surface, *ending));
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Observed> {
    State::from_driver(self)
  }
}

impl Driver for EndingDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<EndingDriver> for Observed {
  fn from_driver(driver: &EndingDriver) -> Result<Self> {
    Ok(match &driver.live {
      | Some((behavior, surface, ending)) => Self::of(*surface, *ending, &behavior.shown()),
      // The spec names a behavior also when there is no actor yet.
      | None => Self::of(Surface::Handlers, Ending::Stop, &Shown { others_run: true, ..Shown::default() }),
    })
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Walks, Ends) {
  let driver = EndingDriver::default();
  let ends = Rc::clone(&driver.ends);
  let (recorder, walks) = Recorder::over(driver);
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let outcome = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder),
    | ReplayMode::Live => run_test(recorder, config),
  };
  (walks.finish(outcome), ends.take())
}

/// What a broken model says in place of the end of a behavior, or nothing if it has no such walk.
type Broken = fn(Surface, Ending, Shown) -> Option<Shown>;

/// The end of a process whose values go together: the second panic aborts it.
fn aborted(surface: Surface) -> Shown {
  // The first panic is that of a factory or of a refusal when the behavior never runs.
  let dropped = if surface.never_runs() { 1 } else { 2 };
  Shown { dropped, callback_ran: surface == Surface::StopCallback, ..Shown::default() }
}

/// Each broken model, with enough walks to end every behavior that it breaks. The system has to differ from it in exactly the fields that it breaks, for
/// every behavior that it breaks.
const MUTANTS: [(&str, usize, Broken); 18] = [
  ("SecondPanicAborts", 300, |surface, _, _| Some(aborted(surface))),
  ("OneErrorForAll", 100, |_, _, end| (end.errors > 1).then_some(Shown { errors: 1, ..end })),
  ("PanicLeavesRest", 300, |_, _, end| (end.dropped > 1).then_some(Shown { dropped: 1, ..end })),
  ("PanicEscapes", 300, |_, _, end| Some(Shown { parent_told: false, watcher_told: false, next_runs: false, ..end })),
  ("PanicSkipsCallback", 1, |_, _, end| end.callback_ran.then_some(Shown { callback_ran: false, ..end })),
  ("InterceptorGoesEarly", 1, |surface, ending, end| {
    ((surface, ending) == (Surface::Interceptor, Ending::Replace)).then_some(Shown { dropped: 3, errors: 3, ..end })
  }),
  ("BufferTellsOfPanics", 200, |surface, _, end| surface.is_silent().then_some(Shown { errors: end.dropped, ..end })),
  ("GuardianKeepsEarlyMessages", 20, |surface, _, end| {
    (surface == Surface::StartingGuardian).then(|| Shown { dropped: end.dropped - 2, ..end })
  }),
  ("UnstashKeepsItsFunction", 20, |surface, _, end| {
    (surface == Surface::WaitingUnstash).then(|| Shown { dropped: end.dropped - 1, ..end })
  }),
  ("AnswerTakesItsMapper", 1, |surface, _, _| (surface == Surface::LateAnswer).then(|| aborted(surface))),
  ("RefusalTakesItsMapper", 1, |surface, _, _| (surface == Surface::RefusedRequest).then(|| aborted(surface))),
  ("ResultTakesItsMapper", 20, |surface, ending, _| {
    // The panic of the function that adapts the result is the first one.
    let dropped = if ending == Ending::Fail { 1 } else { 2 };
    (surface == Surface::PipedResult).then(|| Shown { dropped, ..aborted(surface) })
  }),
  ("MessageTakesItsAdapter", 1, |surface, _, _| (surface == Surface::AdaptedMessage).then(|| aborted(surface))),
  ("ReplacedAdapterTakesTheNext", 1, |surface, ending, _| {
    ((surface, ending) == (Surface::RegisteredAdapters, Ending::Replace)).then(|| aborted(surface))
  }),
  ("SpawnedAdapterEndsTheSystem", 1, |surface, _, end| {
    (surface == Surface::SpawnedAdapters).then_some(Shown { others_run: false, ..end })
  }),
  ("DeadLetterEndsTheSystem", 30, |surface, ending, end| {
    let is_letter = matches!(surface, Surface::LateAnswer | Surface::PipedResult | Surface::AdaptedMessage);
    (is_letter && ending == Ending::Stop).then_some(Shown { others_run: false, ..end })
  }),
  ("FactoryTakesItsBehavior", 20, |surface, _, _| (surface == Surface::ReturnedFactory).then(|| aborted(surface))),
  ("RefusalTakesTheChild", 20, |surface, _, _| (surface == Surface::RefusedChildren).then(|| aborted(surface))),
];

/// The fields in which the end of a behavior differs from what `broken` says, with both values.
fn differences_of(action: &str, broken: Broken) -> BTreeSet<Difference> {
  let mut expected = BTreeSet::new();
  for (surface, ending, values) in CASES {
    let end = end_of(surface, ending, values);
    let Some(model) = broken(surface, ending, end.clone()) else { continue };
    let [model, system] = [model, end].map(|shown| Observed::of(surface, ending, &shown).fields.into_iter());
    let differing = model.zip(system).filter(|((_, model), (_, system))| model != system);
    expected.extend(
      differing.map(|((name, model), (_, system))| (action.to_owned(), name, model.to_string(), system.to_string())),
    );
  }
  expected
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_behavior_drop_matches_quint_spec() {
  let (walks, ends) = replay(mode(), "step", WALKS);
  assert_eq!(walks.differences, BTreeSet::new(), "the end of a behavior follows {MAIN}.qnt");
  let every_end = CASES.map(|(surface, ending, _)| (surface, ending));
  assert_eq!(ends, BTreeSet::from(every_end), "the walks end every behavior in every way");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_behavior_drop_rejects_each_mutant() {
  for (mutant, samples, broken) in MUTANTS {
    let action = format!("mutant{mutant}");
    let (walks, _) = replay(mode(), &format!("mutantStep{mutant}"), (samples, MUTANT_STEPS));
    assert_eq!(walks.differences, differences_of(&action, broken), "`{action}` leaves the system in these fields");
  }
}
