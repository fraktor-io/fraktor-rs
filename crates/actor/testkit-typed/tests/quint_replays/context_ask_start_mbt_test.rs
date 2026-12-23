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

//! Replays `context_ask_start.qnt` on an asker and a recipient in a running
//! system.
//!
//! The replay drives the system on its own thread. An ask expires on the
//! deadline timer of the execution host, which runs in real time also in a
//! system with a manual clock, so `timePasses` waits for the timeout.

use std::{
  collections::BTreeSet,
  io,
  result::Result as StdResult,
  sync::{Arc, Mutex, MutexGuard},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, dead_letter::DeadLetter},
  event::EventClass,
  routing::TimeoutException,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  eventstream::DeadLetter as TypedDeadLetter,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SEED};

const SPEC: &str = "../typed/specs/context_ask_start.qnt";
const STEPS: usize = 7;
/// Fewer walks than the replays without real waits, and still every action and
/// every way in which a broken rule shows.
const SAMPLES: usize = 100;
/// Long enough for the steps between an ask and its reply.
const TIMEOUT: Duration = Duration::from_millis(100);
/// The limit of the wait for a timeout.
const PATIENCE: Duration = Duration::from_secs(10);

/// Fields of the spec's state that the asker, the recipient, and the system
/// show.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  outcomes: Vec<String>,
  received: Vec<String>,
  dead: Vec<String>,
}

#[derive(Clone, Debug)]
enum ToRecipient {
  Question(ActorRef<u32>),
  Stop,
}

#[derive(Clone, Debug)]
enum ToAsker {
  Ask(Duration),
  Outcome(String),
}

#[derive(Default)]
struct Record {
  observed: Observed,
  /// Where the reply to the last question of the recipient goes.
  reply_to: Option<ActorRef<u32>>,
}

#[derive(Clone, Default)]
struct SharedRecord(Arc<Mutex<Record>>);

impl SharedRecord {
  fn lock(&self) -> MutexGuard<'_, Record> {
    self.0.lock().expect("no panic holds the record")
  }

  fn recipient(&self, nobody: ActorRef<u32>) -> Behavior<ToRecipient> {
    let record = self.clone();
    Behaviors::receive_message(move |message| {
      let ToRecipient::Question(reply_to) = message else {
        return Behaviors::stopped();
      };
      let mut record = record.lock();
      record.observed.received.push(name_of(&reply_to, &nobody));
      record.reply_to = Some(reply_to);
      Behaviors::same()
    })
  }

  fn asker(&self, recipient: ActorRef<ToRecipient>) -> Behavior<ToAsker> {
    let record = self.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<ToAsker>, message| {
      match message {
        | ToAsker::Ask(timeout) => ctx.ask(&recipient, timeout, ToRecipient::Question, outcome),
        | ToAsker::Outcome(outcome) => record.lock().observed.outcomes.push(outcome),
      }
      Behaviors::same()
    })
  }

  /// Records the questions among the dead letters of `kit`, on the thread that
  /// publishes them.
  fn listen(&self, kit: &ActorTestKit) {
    let (record, nobody) = (self.clone(), kit.system().dead_letters::<u32>());
    let system = kit.system().classic();
    let listener = system.downgrade().function_ref("dead-letters", move |_: Option<&ClassicActorRef>, event| {
      let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter").clone();
      let name = TypedDeadLetter::from_classic(letter).with_message(|message: &ToRecipient| match message {
        | ToRecipient::Question(reply_to) => name_of(reply_to, &nobody),
        | ToRecipient::Stop => "a stop".to_owned(),
      });
      record.lock().observed.dead.extend(name);
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  }
}

fn name_of(reply_to: &ActorRef<u32>, nobody: &ActorRef<u32>) -> String {
  if reply_to == nobody { "nobody" } else { "asker" }.to_owned()
}

fn outcome(result: StdResult<u32, TimeoutException>) -> ToAsker {
  let outcome = match &result {
    | Ok(_) => "reply",
    | Err(error) if error.message().contains("had already been terminated") => "recipientEnded",
    | Err(error) if error.message().contains("must be positive") => "noTimeout",
    | Err(_) => "timeout",
  };
  ToAsker::Outcome(outcome.to_owned())
}

struct Run {
  _kit: ActorTestKit,
  time: ManualTime,
  asker: ActorRef<ToAsker>,
  recipient: ActorRef<ToRecipient>,
  record: SharedRecord,
  timeout: Duration,
  patience: Duration,
  /// When the ask that waits for its outcome expires.
  expires: Option<Instant>,
}

impl Run {
  fn start() -> Self {
    let kit = ActorTestKit::with_setup("ContextAskReplay", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let record = SharedRecord::default();
    record.listen(&kit);
    let recipient = kit.spawn(record.recipient(kit.system().dead_letters()));
    let asker = kit.spawn(record.asker(recipient.clone()));
    let settings = kit.test_kit_settings();
    let (timeout, patience) = (settings.dilated(TIMEOUT), settings.dilated(PATIENCE));
    let run = Self { _kit: kit, time, asker, recipient, record, timeout, patience, expires: None };
    run.settle();
    run
  }

  /// Runs the system until nothing is left.
  fn settle(&self) {
    self.time.time_passes(Duration::ZERO);
  }

  fn outcomes(&self) -> usize {
    self.record.lock().observed.outcomes.len()
  }

  /// Runs the system until the asker gets the outcome of the ask that waits.
  fn await_timeout(&mut self) -> Result {
    let (before, limit) = (self.outcomes(), Instant::now() + self.patience);
    let expires = self.expires.take().ok_or_else(|| io::Error::other("no ask waits"))?;
    thread::sleep(expires.saturating_duration_since(Instant::now()));
    while self.outcomes() == before {
      if Instant::now() > limit {
        return Err(io::Error::other("the ask did not time out").into());
      }
      thread::yield_now();
      self.settle();
    }
    Ok(())
  }

  /// Fails when the machine paused for so long that an ask expired before the
  /// walk said so, which is no divergence of the ask.
  fn check_pace(&self) -> Result {
    match self.expires {
      | Some(expires) if Instant::now() >= expires => {
        Err(io::Error::other("the steps took longer than the timeout of the ask").into())
      },
      | _ => Ok(()),
    }
  }
}

#[derive(Default)]
struct ContextAsk(Option<Run>);

impl Driver for ContextAsk {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    let action = step.action_taken.as_str();
    if action.starts_with("init") {
      self.0 = Some(Run::start());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "ask" => {
        let expires = Instant::now() + run.timeout;
        let before = run.outcomes();
        run.asker.tell(ToAsker::Ask(run.timeout));
        run.settle();
        run.expires = (run.outcomes() == before).then_some(expires);
      },
      | "askWithoutTimeout" => run.asker.tell(ToAsker::Ask(Duration::ZERO)),
      | "stopRecipient" => run.recipient.tell(ToRecipient::Stop),
      | "reply" => {
        let reply_to = run.record.lock().reply_to.clone();
        reply_to.ok_or_else(|| io::Error::other("the recipient got no question"))?.tell(42);
        run.settle();
        run.check_pace()?;
        run.expires = None;
      },
      | "timePasses" => run.await_timeout()?,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    run.settle();
    run.check_pace()
  }
}

impl State<ContextAsk> for Observed {
  fn from_driver(driver: &ContextAsk) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    let record = run.record.lock();
    Ok(record.observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(ContextAsk::default());
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: None,
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_owned(),
  };
  let outcome = run_test(recorder, Config { test_name: format!("context_ask_start {init}"), gen_config });
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn context_ask_start_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the ask diverges at {:?}", walks.divergences);
  let expected = ["init", "ask", "askWithoutTimeout", "reply", "timePasses", "stopRecipient"];
  assert_eq!(walks.actions, BTreeSet::from(expected.map(str::to_owned)), "the walks take every action");
}

/// Each broken rule must part from the ask, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn context_ask_start_rejects_each_mutant() {
  let way = |action: &str, field: &str| -> Divergence { (action.to_owned(), vec![field.to_owned()]) };
  let mutants = [
    ("initKeepsTheRequest", BTreeSet::from([way("ask", "dead"), way("askWithoutTimeout", "dead")])),
    ("initKeepsTheUntimedRequest", BTreeSet::from([way("askWithoutTimeout", "received")])),
    ("initTimeoutFirst", BTreeSet::from([way("askWithoutTimeout", "outcomes")])),
  ];
  for (init, expected) in mutants {
    assert_eq!(replay(init).divergences, expected, "`{init}`");
  }
}
