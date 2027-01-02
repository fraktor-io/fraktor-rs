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

//! Replays `crates/actor-testkit/bundle/specs/boundary/test_kit_queue_drop_boundary.qnt` on real test
//! kits whose values all panic as they are dropped (#3964). The test kits live in a child process.

use std::{cell::RefCell, collections::BTreeSet, io, rc::Rc, time::Duration};

use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::de::DeserializeOwned;

use super::{
  stage::{Call, Command, Kind, Manner, Slot},
  stage_process::{is_child, serve, Seen, StageProcess},
};
use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-testkit/bundle/specs/boundary/test_kit_queue_drop_boundary.qnt";
/// So many that the walks ask every owner for every call.
const SAMPLES: usize = 479;
const MUTANT_SAMPLES: usize = 40;
const STEPS: usize = 10;

/// What each owner is asked for in the walks.
const CALLS: [(Kind, &[&str]); 7] = [
  (
    Kind::Probe,
    &[
      "arrive",
      "receive",
      "ExpectNothing",
      "ExpectOther",
      "ReceiveTooMany",
      "FishInVain",
      "FishIgnoresAll",
      "FishRefused",
      "FisherPanics",
      "TellOtherType",
      "BlockTooQuick",
      "BlockTooSlow",
      "BlockTooLate",
      "AssertGivesUp",
      "BeforeItsSystem",
      "AfterItsSystem",
      "AfterItsActor",
      "AsTheTestFails",
    ],
  ),
  (Kind::Inbox, &["arrive", "receive", "ExpectOther", "ReceiveOtherType", "BeforeItsSystem", "AsTheTestFails"]),
  (
    Kind::Kit,
    &[
      "arrive",
      "receive",
      "glance",
      "Filter",
      "Pilot",
      "endPilot",
      "ExpectNothing",
      "ReceiveTooMany",
      "PickFails",
      "ExpectAllOf",
      "ExpectAllClassOf",
      "BlockTooQuick",
      "BlockTooSlow",
      "InterceptTooMany",
      "FilterEventsTooMany",
      "BeforeItsSystem",
      "AfterItsSystem",
      "AsTheTestFails",
    ],
  ),
  (
    Kind::Scheduler,
    &[
      "arrive",
      "runDue",
      "cancel",
      "CallbackFails",
      "RepeatFails",
      "RefuseLateStart",
      "RefuseZeroInterval",
      "BeforeItsSystem",
      "AsTheTestFails",
    ],
  ),
  (Kind::Reply, &["arrive", "receive", "ExpectNothing", "ExpectOther", "BeforeItsSystem", "AsTheTestFails"]),
  (
    Kind::Logging,
    &["Custom", "ExpectTooFewEvents", "ExpectTooManyEvents", "BeforeItsSystem", "AfterItsSystem", "AsTheTestFails"],
  ),
  (
    Kind::Machine,
    &["SetState", "StartSingleTimer", "StartDelayTimer", "StartRateTimer", "BeforeItsSystem", "AsTheTestFails"],
  ),
];

/// Each mutant, with the fields that differ after it.
const MUTANTS: [(&str, &[&str]); 19] = [
  ("SecondPanicAborts", &["othersRun"]),
  ("PanicAbortsTheFailure", &["othersRun"]),
  ("PanicLeavesTheRest", &["dropped"]),
  ("PanicHidesTheFailure", &["shown"]),
  ("ValuesGoTwice", &["dropped"]),
  ("ReceiveDropsTheValues", &["dropped", "handed"]),
  ("ReplacedFunctionStays", &["dropped"]),
  ("EndedPilotStays", &["dropped"]),
  ("LastMessageStays", &["dropped"]),
  ("CancelledCallbackStays", &["dropped"]),
  ("CollectedValuesAbort", &["othersRun"]),
  ("ReplyAborts", &["othersRun"]),
  ("OtherTypeAborts", &["othersRun"]),
  ("BlockResultAborts", &["othersRun"]),
  ("GivenFunctionAborts", &["othersRun"]),
  ("InterceptedResultAborts", &["othersRun"]),
  ("LoggedResultAborts", &["othersRun"]),
  ("CallbackAborts", &["othersRun"]),
  ("StoppedMachineAborts", &["othersRun"]),
];

/// Another test of the process, which goes on whatever the owner does.
struct OtherTest {
  spec: FraktorSpec,
  probe: RefCell<TestProbe>,
}

impl OtherTest {
  fn start() -> Self {
    let mut spec = FraktorSpec::new("TestKitQueueDropOther");
    let probe = RefCell::new(TestProbe::new(spec.system_mut()));
    Self { spec, probe }
  }

  fn runs(&self) -> bool {
    let mut probe = self.probe.borrow_mut();
    let target = probe.ref_handle();
    target.tell("next", target.no_sender());
    self.spec.system().downgrade().run_until_idle();
    probe.receive_one(Duration::ZERO).is_some_and(|message| message.downcast_ref() == Some(&"next"))
  }
}

/// The calls of the walks, each with the owner it went to.
type Played = Rc<RefCell<BTreeSet<String>>>;

struct TestKits {
  kind: Option<Kind>,
  stage: StageProcess,
  played: Played,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl TestKits {
  fn new(played: Played) -> Self {
    Self { kind: None, stage: StageProcess::new(HOST), played }
  }

  fn open(&mut self, kind: Kind) -> Result {
    self.kind = Some(kind);
    self.stage.perform(Command::Open(kind))
  }

  fn play(&mut self, call: &str, command: Command) -> Result {
    let kind = self.kind.ok_or_else(|| io::Error::other("a walk opens an owner first"))?;
    self.played.borrow_mut().insert(format!("{kind:?} {call}"));
    self.stage.perform(command)
  }

  fn fail(&mut self, call: Call) -> Result {
    self.play(&format!("{call:?}"), Command::Fail(call))
  }

  fn close(&mut self, manner: Manner) -> Result {
    self.play(&format!("{manner:?}"), Command::Close(manner))
  }
}

impl ReplayDriver for TestKits {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    match action {
      | "init" => self.stage.perform(Command::Clear),
      | "open" | "openLarge" => self.open(pick(step, "owner")?),
      | "arrive" => self.play(action, Command::Arrive),
      | "receive" | "mutantReceiveDropsTheValues" => self.play("receive", Command::Receive),
      | "glance" => self.play(action, Command::Glance),
      | "install" | "mutantReplacedFunctionStays" => {
        let slot: Slot = pick(step, "slot")?;
        self.play(&format!("{slot:?}"), Command::Install(slot))
      },
      | "endPilot" | "mutantEndedPilotStays" => self.play("endPilot", Command::EndPilot),
      | "runDue" => self.play(action, Command::RunDue),
      | "cancel" | "mutantCancelledCallbackStays" => self.play("cancel", Command::Cancel),
      | "mutantPanicLeavesTheRest" | "mutantLastMessageStays" => self.fail(Call::ReceiveTooMany),
      | "failCall"
      | "mutantPanicHidesTheFailure"
      | "mutantCollectedValuesAbort"
      | "mutantReplyAborts"
      | "mutantOtherTypeAborts"
      | "mutantBlockResultAborts"
      | "mutantGivenFunctionAborts"
      | "mutantInterceptedResultAborts"
      | "mutantLoggedResultAborts"
      | "mutantCallbackAborts"
      | "mutantStoppedMachineAborts" => self.fail(pick(step, "call")?),
      | "close" => self.close(pick(step, "manner")?),
      | "mutantSecondPanicAborts" | "mutantValuesGoTwice" => self.close(Manner::BeforeItsSystem),
      | "mutantPanicAbortsTheFailure" => self.close(Manner::AsTheTestFails),
      | other => Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TestKits {
  type State = Seen;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<TestKits> for Seen {
  fn from_driver(driver: &TestKits) -> Result<Self> {
    Ok(driver.stage.seen)
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(mode: ReplayMode, step: &str, samples: usize) -> (Walks, BTreeSet<String>) {
  let played = Played::default();
  let (recorder, walks) = Recorder::over(TestKits::new(Rc::clone(&played)));
  let config = Config {
    test_name: format!("test_kit_queue_drop {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  (walks.finish(outcome), played.take())
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_follows_the_model(mode: ReplayMode) {
  let (walks, played) = replay(mode, "step", SAMPLES);
  assert!(walks.divergences.is_empty(), "a test kit differs from the model after {:?}", walks.divergences);
  let every_call: BTreeSet<String> =
    CALLS.iter().flat_map(|(kind, calls)| calls.iter().map(move |call| format!("{kind:?} {call}"))).collect();
  assert_eq!(played, every_call, "the walks ask every owner for every call");
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, fields) in MUTANTS {
    let (walks, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_SAMPLES);
    let divergence = (format!("mutant{mutant}"), fields.iter().map(ToString::to_string).collect());
    assert_eq!(walks.divergences, [divergence].into(), "only the mutant {mutant} differs, in {fields:?}");
  }
}

#[test]
fn the_test_kits_follow_the_cached_walks() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn the_test_kits_reject_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_test_kits_follow_the_spec() {
  assert_follows_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_test_kits_reject_each_mutant() {
  assert_rejects_each_mutant(from_env());
}

/// The test that a child process of this binary runs to be the stage.
const HOST: &str = "test_kit_queue_drop::replay::the_replay_outlives_a_stage_that_aborts";

#[test]
fn the_replay_outlives_a_stage_that_aborts() -> Result {
  if is_child() {
    let other = OtherTest::start();
    serve(|| other.runs());
    return Ok(());
  }
  let mut stage = StageProcess::new(HOST);
  let begin = [Command::Clear, Command::Open(Kind::Probe), Command::Arrive, Command::Fail(Call::ReceiveTooMany)];
  begin.into_iter().try_for_each(|command| stage.perform(command))?;
  assert_eq!(stage.seen, Seen { handed: 0, dropped: 1, shown: 1, others_run: true });
  [Command::Abort, Command::Arrive].into_iter().try_for_each(|command| stage.perform(command))?;
  assert_eq!(stage.seen, Seen { handed: 0, dropped: 1, shown: 1, others_run: false }, "the last look at the kits");
  [Command::Clear, Command::Open(Kind::Kit)].into_iter().try_for_each(|command| stage.perform(command))?;
  assert_eq!(stage.seen, Seen { others_run: true, ..Seen::default() }, "the next walk has a new stage");
  Ok(())
}
