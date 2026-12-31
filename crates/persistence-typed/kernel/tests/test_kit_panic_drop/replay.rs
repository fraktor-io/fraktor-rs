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

//! Replays `persistence_test_kit_panic_drop_boundary.qnt` against real calls of the persistence test kits, each
//! in a process of its own, whose drops of the user's values panic (#3976).

use std::{
  env, mem,
  panic::{self, AssertUnwindSafe},
  process,
  sync::{atomic::Ordering, Arc},
  thread,
  time::Duration,
};

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_testkit::{dilated, state_kit::SerializationSettings};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::stage::{
  each, events, given, note, note_panics, one, saver, snapshots, watch, watch_plugin, with_aggregate, Command,
  FailingPolicy, Held,
  Kind::{self, Changed, Sound, Unreadable, Unwritable},
  Kits,
  Origin::{Copied, Given, ReadBack},
  Outcome, Report, ALL, ARMED, ID, SPARED,
};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_cached, replay_mbt, Mutant, ReplayDriver};
use StorageCall::{Expect, ExpectType, Preload, Read, Receive};

const SPEC: &str = "../../persistence-testkit/bundle/specs/boundary/persistence_test_kit_panic_drop_boundary.qnt";

/// The runs, each with its number of states.
const RUNS: [(&str, usize); 10] = [
  ("preloadTest", 15),
  ("readStorageTest", 15),
  ("expectEventTest", 20),
  ("receiveEventsTest", 19),
  ("expectSnapshotTest", 20),
  ("receiveSnapshotsTest", 19),
  ("runCommandTest", 28),
  ("askCommandTest", 20),
  ("clearTest", 4),
  ("policyTest", 15),
];

const CASE: &str = "FRAKTOR_TEST_KIT_PANIC_DROP_CASE";

/// A call of the model.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Call {
  PreloadEvents,
  ReadEvents,
  ExpectEvent,
  ExpectEventType,
  ReceiveEvents,
  PreloadSnapshots,
  ReadSnapshots,
  ExpectSnapshot,
  ExpectSnapshotType,
  ReceiveSnapshots,
  RunCommand,
  AskCommand,
  ClearState,
  SaveSnapshot,
  LoadSnapshot,
}

/// What is wrong with the values of a call in the model.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Trouble {
  Nothing,
  NotWritable,
  NotReadable,
  NotThere,
  OtherType,
  OtherValue,
  StartNotWritable,
  StateNotReadable,
  StateNotThere,
  ReplyNotWritable,
  PolicyFails,
}

#[derive(Clone, Copy)]
enum StorageCall {
  Preload,
  Read,
  Expect,
  ExpectType,
  Receive,
}

/// Makes a call of the test kit `$kit`. Its messages name `$what`, or have `$noun` before a value.
macro_rules! call_storage {
  ($kit:ident, $values:ident, $what:literal, $noun:literal, $call:expr, $trouble:expr) => {{
    let (call, trouble) = ($call, $trouble);
    let mut kits = Kits::with_stored(match (call, trouble) {
      | (Preload, _) | (_, Trouble::NotThere) => &[],
      | (Expect, Trouble::NotReadable) => &[Unreadable],
      | (_, Trouble::NotReadable) => &[Sound, Sound, Unreadable],
      | _ => &[Sound, Sound],
    });
    let kit = &mut kits.$kit;
    let expected = if matches!(trouble, Trouble::OtherValue) { Changed } else { Sound };
    match (call, trouble) {
      | (Preload, _) => {
        let second = if matches!(trouble, Trouble::Nothing) { Sound } else { Unwritable };
        let message = concat!("serialize recovery ", $what, ": ");
        watch(message, ALL, || kit.persist_for_recovery(ID, $values(&[Sound, second, Sound])));
        let mut unseen = 0;
        while panic::catch_unwind(AssertUnwindSafe(|| kit.receive_persisted::<Held>(ID, 1))).is_ok() {
          unseen += 1;
        }
        note(&format!("stored {}", kit.persisted_in_storage(ID).len()));
        note(&format!("unseen {unseen}"));
      },
      | (Read, _) => watch(concat!("deserialize stored ", $what, ": "), ALL, || kit.persisted_in_storage(ID)),
      | (Expect, Trouble::OtherType) => {
        let message = concat!("Failed to persist ", $noun, "1 for [holder], expected ");
        watch(message, ALL, || mem::size_of_val(&kit.expect_next_persisted(ID, 1_u8)))
      },
      | (Expect, _) => {
        let message = match trouble {
          | Trouble::NotReadable => concat!("deserialize ", $what, ": "),
          | Trouble::OtherValue => {
            concat!("assertion `left == right` failed: Failed to persist ", $noun, "Changed, got Sound instead")
          },
          | _ => concat!("Failed to persist ", $noun, "Sound for [holder], got None instead"),
        };
        watch(message, ALL, || kit.expect_next_persisted(ID, given(expected)))
      },
      | (ExpectType, Trouble::Nothing) => watch("", ALL, || kit.expect_next_persisted_type::<Held>(ID)),
      | (ExpectType, _) => {
        let message = concat!("Expected ", $noun, "[u8] for [holder] but got unexpected [");
        watch(message, ALL, || mem::size_of_val(&kit.expect_next_persisted_type::<u8>(ID)))
      },
      | (Receive, Trouble::OtherType) => {
        let message = concat!("Persisted ", $what, " for [holder] has type [");
        watch(message, ALL, || drop(kit.receive_persisted::<u8>(ID, 2)))
      },
      | (Receive, Trouble::Nothing) => watch("", ALL, || kit.receive_persisted::<Held>(ID, 2)),
      | (Receive, _) => watch(concat!("deserialize ", $what, ": "), ALL, || kit.receive_persisted::<Held>(ID, 3)),
    }
  }};
}

fn save_a_snapshot(trouble: Trouble) {
  let kits = Kits::with_stored(&[]);
  let told = kits.actors.create_test_probe();
  let actor = kits.actors.spawn(saver(told.actor_ref().clone()).into_behavior());
  assert_eq!(told.receive_message(), "recovered");
  if matches!(trouble, Trouble::PolicyFails) {
    kits.snapshots.with_policy(Arc::new(FailingPolicy));
  }
  watch_plugin(&told, "saved", || actor.tell("save".to_owned()));
}

const ON: SerializationSettings = SerializationSettings::ENABLED;
const EQUAL: SerializationSettings = ON.with_verify_equality(true);

fn command(kind: Kind) -> Command {
  Command::new(given(kind))
}

/// Makes a command that asks for a reply of the kind `reply`.
fn ask(kind: Kind, reply: Kind) -> impl Fn(ActorRef<Held>) -> Command {
  move |reply_to| Command { reply: Some((reply, reply_to)), ..command(kind) }
}

/// Makes `call` in this process.
fn make(call: Call, trouble: Trouble) {
  let gone = "The DurableStateBehavior did not tell its state. See logs.";
  let settings = match trouble {
    | Trouble::OtherValue => EQUAL,
    | Trouble::StateNotThere => ON.with_verify_state(false),
    | _ => ON,
  };
  // The actor lets go of its own copy of a command and of its old state. Those drops are not armed.
  let given_command = one(Changed, Given);
  let checked = |kind| one(kind, Given) | one(kind, Copied) | each(ReadBack);
  match call {
    | Call::PreloadEvents => call_storage!(events, events, "event", "", Preload, trouble),
    | Call::ReadEvents => call_storage!(events, events, "event", "", Read, trouble),
    | Call::ExpectEvent => call_storage!(events, events, "event", "", Expect, trouble),
    | Call::ExpectEventType => call_storage!(events, events, "event", "", ExpectType, trouble),
    | Call::ReceiveEvents => call_storage!(events, events, "event", "", Receive, trouble),
    | Call::PreloadSnapshots => call_storage!(snapshots, snapshots, "snapshot", "snapshot ", Preload, trouble),
    | Call::ReadSnapshots => call_storage!(snapshots, snapshots, "snapshot", "snapshot ", Read, trouble),
    | Call::ExpectSnapshot => call_storage!(snapshots, snapshots, "snapshot", "snapshot ", Expect, trouble),
    | Call::ExpectSnapshotType => call_storage!(snapshots, snapshots, "snapshot", "snapshot ", ExpectType, trouble),
    | Call::ReceiveSnapshots => call_storage!(snapshots, snapshots, "snapshot", "snapshot ", Receive, trouble),
    | Call::RunCommand => {
      let (empty, given_kind, state, message, armed) = match trouble {
        | Trouble::NotWritable => {
          (Sound, Unwritable, None, "Command [Command { held: Unwritable, ", checked(Unwritable))
        },
        | Trouble::NotReadable => {
          (Sound, Unreadable, None, "Command [Command { held: Unreadable, ", checked(Unreadable))
        },
        | Trouble::OtherValue => (Sound, Changed, None, "Command [Command { held: Changed, ", checked(Changed)),
        | Trouble::StartNotWritable => {
          (Unwritable, Changed, None, "Empty State [Unwritable] isn't", checked(Changed) | one(Unwritable, Copied))
        },
        | Trouble::StateNotReadable => {
          let armed = given_command | one(Unreadable, Copied) | each(ReadBack);
          (Sound, Changed, None, "State [Unreadable] isn't", armed)
        },
        | Trouble::StateNotThere => (Sound, Changed, Some(Unwritable), gone, given_command),
        | _ => (Sound, Changed, None, "", given_command | one(Sound, Copied) | each(ReadBack)),
      };
      with_aggregate(empty, settings, |mut kit| {
        if matches!(trouble, Trouble::StateNotReadable) {
          // The actor drops copies of a state as it persists it, so it gets the state before.
          let persist = Command { persist: Some(Unreadable), ..command(Changed) };
          panic::catch_unwind(AssertUnwindSafe(|| kit.run_command(persist))).expect_err("the state is unreadable");
        }
        watch(message, armed, || kit.run_command(Command { persist: state, ..command(given_kind) }))
      });
    },
    | Call::AskCommand => {
      let (given_kind, reply, message, armed) = match trouble {
        | Trouble::NotWritable => (Unwritable, Sound, "Command [Command { held: Unwritable, ", checked(Unwritable)),
        | Trouble::NotThere => (Changed, Sound, "Missing expected reply for command [Command { held: ", given_command),
        | Trouble::StateNotThere => (Changed, Sound, gone, given_command | one(Sound, Given)),
        | Trouble::ReplyNotWritable => {
          let armed = given_command | one(Sound, Copied) | checked(Unwritable);
          (Changed, Unwritable, "Reply [Unwritable] isn't", armed)
        },
        | _ => (Changed, Sound, "", given_command | one(Sound, Given) | one(Sound, Copied) | each(ReadBack)),
      };
      with_aggregate(Sound, settings, |mut kit| {
        watch(message, armed, || {
          kit.run_command_with_reply(|reply_to| match trouble {
            | Trouble::NotThere => command(given_kind),
            | Trouble::StateNotThere => Command { persist: Some(Sound), ..ask(given_kind, reply)(reply_to) },
            | _ => ask(given_kind, reply)(reply_to),
          })
        })
      });
    },
    | Call::ClearState => with_aggregate(Sound, ON, |mut kit| {
      // The actor drops copies of the empty state, too, and the kit the last one.
      SPARED.store(usize::MAX, Ordering::SeqCst);
      ARMED.store(one(Sound, Copied), Ordering::SeqCst);
      kit.clear();
      let drops = usize::MAX - SPARED.load(Ordering::SeqCst);
      SPARED.store(drops - 1, Ordering::SeqCst);
      watch("", one(Sound, Copied), || kit.clear());
    }),
    | Call::SaveSnapshot => save_a_snapshot(trouble),
    | Call::LoadSnapshot => {
      let kits = Kits::with_stored(&[Sound]);
      if matches!(trouble, Trouble::PolicyFails) {
        kits.snapshots.with_policy(Arc::new(FailingPolicy));
      }
      let told = kits.actors.create_test_probe();
      watch_plugin(&told, "recovered", || {
        kits.actors.spawn(saver(told.actor_ref().clone()).into_behavior());
      });
    },
  }
}

/// The test process. It does nothing in a run of the whole suite.
#[test]
fn one_call_of_a_test_kit() {
  let Ok(case) = env::var(CASE) else { return };
  let (call, trouble) = serde_json::from_str(&case).expect("a call and its trouble");
  note_panics();
  thread::spawn(|| {
    thread::sleep(dilated(Duration::from_secs(60)));
    eprintln!("the call takes too long");
    process::exit(1);
  });
  make(call, trouble);
}

/// Makes the call in a process of its own.
fn report_of(call: Call, trouble: Trouble) -> Report {
  let test = concat!(module_path!(), "::one_call_of_a_test_kit");
  let test = test.split_once("::").expect("the crate comes first").1;
  Report::of(test, CASE, &serde_json::to_string(&(call, trouble)).expect("a call and its trouble"))
}

/// What the test has seen of the call. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  outcome: Outcome,
  has_failed: bool,
  has_let_go: bool,
  stored: usize,
  unseen: usize,
}

impl Seen {
  const NOTHING: Self = Self { outcome: Outcome::Open, has_failed: false, has_let_go: false, stored: 0, unseen: 0 };
}

/// Lets a test process make each call and shows step by step what the process has written down.
struct Caller {
  report: Option<Report>,
  seen: Seen,
}

impl Default for Caller {
  fn default() -> Self {
    Self { report: None, seen: Seen::NOTHING }
  }
}

impl Caller {
  fn report(&self) -> &Report {
    self.report.as_ref().expect("the run has begun a call")
  }

  fn let_go(&mut self) {
    self.seen.has_let_go = self.report().has_let_go;
    // The end of the call is the next step, unless a drop has brought another one.
    if let outcome @ (Outcome::Hidden | Outcome::Aborted) = self.report().outcome {
      self.seen.outcome = outcome;
    }
  }

  fn finish(&mut self) {
    let Report { outcome, stored, unseen, .. } = *self.report();
    self.seen = Seen { outcome, stored, unseen, ..self.seen };
  }
}

impl ItfReplayDriver for Caller {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Begin" => {
        *self = Self { report: Some(report_of(pick(step, "call"), pick(step, "trouble"))), seen: Seen::NOTHING };
      },
      | "Raise" => self.seen.has_failed = self.report().has_raised,
      | "LetGo" => self.let_go(),
      | "Finish" => self.finish(),
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(self.seen)
  }
}

impl Driver for Caller {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Caller {}

impl State<Caller> for Seen {
  fn from_driver(driver: &Caller) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

/// A call that lets out the panic of the drop of one of its values, which is what it did before the fix.
macro_rules! reverted {
  ($run:literal, $step:literal, $call:ident, $value:ident, $outcome:ident) => {
    Mutant {
      name: concat!("Bug", stringify!($call), "Drops", stringify!($value)),
      run: $run,
      edits: &[(
        "staysInside(call: Call, value: Held): bool = true",
        concat!(
          "staysInside(call: Call, value: Held): bool = not(call == ",
          stringify!($call),
          " and value == ",
          stringify!($value),
          ")"
        ),
      )],
      violates: ("dropStaysInsideNow", "letGo"),
      diverges: concat!(
        $run,
        " step ",
        $step,
        " LetGo.outcome: expected {\"tag\":\"",
        stringify!($outcome),
        "\"}, got {\"tag\":\"Open\"}"
      ),
    }
  };
}

const MUTANTS: [Mutant<'static>; 32] = [
  reverted!("preloadTest", 3, PreloadEvents, Given, Aborted),
  reverted!("preloadTest", 3, PreloadEvents, Waiting, Aborted),
  reverted!("readStorageTest", 3, ReadEvents, Found, Aborted),
  reverted!("expectEventTest", 3, ExpectEvent, Given, Aborted),
  reverted!("expectEventTest", 11, ExpectEvent, Found, Aborted),
  reverted!("expectEventTest", 11, ExpectEvent, Copied, Aborted),
  reverted!("receiveEventsTest", 3, ExpectEventType, Found, Aborted),
  reverted!("receiveEventsTest", 10, ReceiveEvents, Received, Aborted),
  reverted!("receiveEventsTest", 14, ReceiveEvents, Found, Aborted),
  reverted!("preloadTest", 10, PreloadSnapshots, Given, Aborted),
  reverted!("preloadTest", 10, PreloadSnapshots, Waiting, Aborted),
  reverted!("readStorageTest", 10, ReadSnapshots, Found, Aborted),
  reverted!("expectSnapshotTest", 3, ExpectSnapshot, Given, Aborted),
  reverted!("expectSnapshotTest", 11, ExpectSnapshot, Found, Aborted),
  reverted!("expectSnapshotTest", 11, ExpectSnapshot, Copied, Aborted),
  reverted!("receiveSnapshotsTest", 3, ExpectSnapshotType, Found, Aborted),
  reverted!("receiveSnapshotsTest", 10, ReceiveSnapshots, Received, Aborted),
  reverted!("receiveSnapshotsTest", 14, ReceiveSnapshots, Found, Aborted),
  reverted!("runCommandTest", 3, RunCommand, Given, Aborted),
  reverted!("runCommandTest", 7, RunCommand, Checked, Aborted),
  reverted!("runCommandTest", 19, RunCommand, Start, Aborted),
  reverted!("runCommandTest", 23, RunCommand, Current, Aborted),
  reverted!("askCommandTest", 3, AskCommand, Given, Aborted),
  reverted!("askCommandTest", 7, AskCommand, Answer, Aborted),
  reverted!("askCommandTest", 15, AskCommand, Current, Aborted),
  reverted!("askCommandTest", 11, AskCommand, Checked, Aborted),
  reverted!("clearTest", 2, ClearState, Current, Hidden),
  reverted!("policyTest", 3, SaveSnapshot, Found, Aborted),
  reverted!("policyTest", 10, LoadSnapshot, Found, Aborted),
  Mutant {
    name: "BugFailedPreloadKeepsEvents",
    run: "preloadTest",
    edits: &[("else if (s.call == PreloadSnapshots) 1", "else if (s.call.in(PRELOADS)) 1")],
    violates: ("preloadIsKeptNow", "finish"),
    diverges: "preloadTest step 4 Finish.stored: expected 1, got 0",
  },
  Mutant {
    name: "BugPositionMovesAfterThePreload",
    run: "preloadTest",
    edits: &[("passed(s: State): int = kept(s)", "passed(s: State): int = if (s.hasFailed) 0 else kept(s)")],
    violates: ("noPreloadIsAwaitedNow", "finish"),
    diverges: "preloadTest step 11 Finish.unseen: expected 1, got 0",
  },
  Mutant {
    name: "BugFailureIsLost",
    run: "expectEventTest",
    edits: &[(
      "else if (s.hasFailed) Failed else Returned",
      "else if (s.hasFailed and s.trouble != NotThere) Failed else Returned",
    )],
    violates: ("troubleIsToldNow", "finish"),
    diverges: "expectEventTest step 4 Finish.outcome: expected {\"tag\":\"Returned\"}, got {\"tag\":\"Failed\"}",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_calls_of_the_test_kits_follow_the_spec() {
  replay_mbt(SPEC, &RUNS, Caller::default);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_calls_of_the_test_kits_reject_broken_specs() {
  assert_rejects_mutants(SPEC, &MUTANTS, Caller::default);
}

/// The registered traces, which need no Quint.
#[test]
fn the_calls_of_the_test_kits_follow_the_cached_walks() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, Caller::default()), Ok(states), "{run}");
  }
}

#[test]
fn the_calls_of_the_test_kits_reject_the_cached_broken_walks() {
  for Mutant { name, run, diverges, .. } in &MUTANTS {
    let divergence = diverges.strip_prefix(run).expect("the divergence starts with the run");
    let rejected = replay_cached(SPEC, &format!("mutant/{name}"), Caller::default());
    assert_eq!(rejected, Err(format!("mutant/{name}{divergence}")), "{name}");
  }
}
