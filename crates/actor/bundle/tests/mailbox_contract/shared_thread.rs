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

//! Replays `mailbox_throughput.qnt` against two actors on a dispatcher with one thread of a thread pool.
//! The head of the spec says why no fork-join pool is replayed.

use std::{
  collections::{BTreeMap, BTreeSet},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dispatch_settings::DispatchSettings},
  dispatch::Throughput,
};
use quint_connect::{runner::run_test, Result};
use serde::Deserialize;

use crate::{
  activity::Activity,
  cast::{Answers, Command, Event, House, Pool, Work, Worker},
  replay::{assert_each_is_caught, Broken, Observation, Outcome, Picks, Replay, SharedLog, Stage, Walks, UNASKED},
};

const ONE_THREAD: &str = "one-thread";
const THROUGHPUT: u32 = 2;

#[derive(Deserialize)]
struct Contract {
  observed: Vec<String>,
  waiting: BTreeMap<String, i64>,
  running: BTreeSet<String>,
}

#[derive(Deserialize)]
struct Thread {
  turn: String,
  line: Vec<String>,
}

#[derive(Deserialize)]
pub(crate) struct Model {
  s: Contract,
  thread: Thread,
}

/// The actors in the order in which they began to handle a message.
impl Observation for Vec<String> {
  type Model = Model;

  /// The thread is free, and an actor that has it or waits for it has a message.
  fn of_spec(Model { s, thread }: Model) -> (Self, bool) {
    let has_message = |actor| s.waiting.get(actor).is_some_and(|count| *count > 0);
    let has_more = s.running.is_empty() && thread.line.iter().chain([&thread.turn]).any(has_message);
    (s.observed, has_more)
  }

  fn differences(&self, other: &Self) -> Vec<&'static str> {
    if self == other {
      Vec::new()
    } else {
      vec!["began"]
    }
  }
}

struct Pair {
  control: Option<Answers<Command>>,
  actors: [(&'static str, ActorRef); 2],
  house: House,
}

#[derive(Default)]
struct SharedThread {
  began: Vec<String>,
  pair: Option<Pair>,
}

impl Stage for SharedThread {
  type Observation = Vec<String>;

  fn start(&mut self) -> Result<()> {
    self.began.clear();
    self.pair = None;
    let pool = Pool::ThreadPool;
    let activity = Arc::<Activity>::default();
    let one_thread = pool.factory(1, &activity);
    let dispatchers = pool.dispatchers(&activity).with_executor(ONE_THREAD, one_thread, Throughput::new(THROUGHPUT));
    let mut house = House::open(dispatchers, DispatchSettings::new(), activity);
    let props = Worker::props(&house.reports).with_dispatcher(ONE_THREAD);
    let actors = ["a", "b"].map(|name| (name, house.system.actor_of(props.clone())));
    // `actor_of` returns before the actor has a mailbox (`actor/RepointableActorRef.scala:95-104`).
    // An actor that starts later than the first messages are sent gets into the line later as well.
    house.await_rest()?;
    self.pair = Some(Pair { control: None, actors, house });
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    let pair = self.pair.as_mut().expect("a walk starts with `init`");
    match action {
      | "sendMessage" => {
        let name = picks.name("receiver");
        let (_, actor) = pair.actors.iter().find(|(actor, _)| *actor == name).expect("the receiver exists");
        actor.tell(Work { name, nth: 0 }, actor.no_sender());
      },
      | "messageBegins" | "turnBugHasNoLimit" => {
        let began = pair.house.pick_event(|event| matches!(event, Event::Began { .. }))?;
        if let Some(Event::Began { work, control, .. }) = began {
          self.began.push(work.name);
          pair.control = Some(control);
        }
      },
      | "handlerReturns" => pair.control.take().expect("a handler runs").send(Command::Return)?,
      // Nothing shows where a turn begins or ends, except which actor handles the next message.
      | "turnBegins" | "turnEnds" | "turnBugForgetsActor" => {},
      | other => panic!("no actor performs `{other}`"),
    }
    Ok(())
  }

  fn observation(&self) -> Vec<String> {
    self.began.clone()
  }

  fn house(&mut self) -> &mut House {
    &mut self.pair.as_mut().expect("a walk starts with `init`").house
  }
}

const WALKS: Walks = Walks { spec: "mailbox_throughput", init: "init", step: "settledStep", count: 150, steps: 30 };
const ACTIONS: [&str; 6] = ["init", "sendMessage", "handlerReturns", "turnBegins", "messageBegins", "turnEnds"];

fn replay(stage: SharedThread, walks: Walks) -> Outcome {
  let log = SharedLog::default();
  let replayed = run_test(Replay::new(stage, &log), walks.config());
  Outcome::new(walks, replayed, &log)
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_one_pool_thread_take_turns() {
  replay(SharedThread::default(), WALKS).assert_agreement(&ACTIONS);
}

const BROKEN: [Broken; 2] = [
  Broken {
    init: "init",
    step: "any { settledStep, turnBugHasNoLimit }",
    count: 150,
    caught: &[("turnBugHasNoLimit", &["began"])],
  },
  Broken {
    init: "init",
    step: "any { settledStep, turnBugForgetsActor }",
    count: 150,
    caught: &[("turnBugForgetsActor", &[UNASKED]), ("handlerReturns", &[UNASKED]), ("messageBegins", &["began"])],
  },
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_one_thread_differ_from_each_broken_turn() {
  assert_each_is_caught(WALKS, &BROKEN, |walks| replay(SharedThread::default(), walks));
}
