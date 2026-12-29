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

//! Replays the runs of
//! `crates/actor-typed/kernel/specs/interface/typed_behavior_lifecycle_contract.qnt` on a real
//! typed actor (#2297). The actor's receive counts the messages it handles
//! and `PostStop`, and answers each message with the behavior it names; a
//! setup counts its factory calls. An event stream subscriber counts the
//! unhandled messages. The test kit's system runs on the test thread, so
//! each step delivers until the system is idle. The fixtures come from
//! `scripts/quint_fixtures/typed_behavior_lifecycle.py`.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, actor_system::WeakActorSystem, UnhandledMessage},
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Next(String);

#[derive(Default)]
struct Counters {
  factory_calls: AtomicUsize,
  post_stops: AtomicUsize,
  handled: AtomicUsize,
  unhandled: AtomicUsize,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  alive: bool,
  factory_calls: usize,
  post_stops: usize,
  handled: usize,
  unhandled: usize,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  actor: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  real: Observed,
}

fn setup(
  counters: &Arc<Counters>,
  then: impl Fn(&Arc<Counters>, &mut dyn ActorContext<Next>) -> Behavior<Next> + Send + Sync + 'static,
) -> Behavior<Next> {
  let counters = Arc::clone(counters);
  Behaviors::setup(move |context: &mut dyn ActorContext<Next>| {
    counters.factory_calls.fetch_add(1, Ordering::SeqCst);
    then(&counters, context)
  })
}

fn receive(counters: &Arc<Counters>) -> Behavior<Next> {
  let on_message = Arc::clone(counters);
  let on_signal = Arc::clone(counters);
  Behaviors::receive_with_signal(
    move |_, Next(name)| {
      on_message.handled.fetch_add(1, Ordering::SeqCst);
      named(&on_message, &name)
    },
    move |_, signal| match signal {
      | Signal::PostStop => {
        on_signal.post_stops.fetch_add(1, Ordering::SeqCst);
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

/// The behavior a spawn or a message names.
fn named(counters: &Arc<Counters>, name: &str) -> Behavior<Next> {
  match name {
    | "receive" => receive(counters),
    | "empty" => Behaviors::empty(),
    | "ignore" => Behaviors::ignore(),
    | "same" => Behaviors::same(),
    | "unhandled" => Behaviors::unhandled(),
    | "stopped" => Behaviors::stopped(),
    | "setupReceive" => setup(counters, |counters, _| receive(counters)),
    | "setupSetupReceive" => setup(counters, |counters, _| setup(counters, |counters, _| receive(counters))),
    | "setupSame" => setup(counters, |_, _| Behaviors::same()),
    | "setupUnhandled" => setup(counters, |_, _| Behaviors::unhandled()),
    | "setupStopped" => setup(counters, |_, _| Behaviors::stopped()),
    | "setupPanic" => setup(counters, |_, _| panic!("simulated exc from factory")),
    | "setupTellSelf" => setup(counters, |counters, context| {
      context.self_ref().tell(Next(String::from("same")));
      receive(counters)
    }),
    | other => panic!("unknown behavior {other}"),
  }
}

/// The argument of an action, `send("same")` giving `same`.
fn argument(action: &str) -> &str {
  action[action.find('(').expect("an argument list") + 1..action.len() - 1].trim_matches('"')
}

/// The real step a mutant's action stands for: the broken model claims the
/// actor answers that step the way the mutant does.
fn driven(action: &str) -> &str {
  match action {
    | "bugUndeferOnStop" => "spawn(\"setupPanic\")",
    | "bugInitialSameAccepted" => "spawn(\"setupSame\")",
    | "bugStoppedSkipsPostStop" => "send(\"stopped\")",
    | "bugEmptyIgnores" => "send(\"same\")",
    | real => real,
  }
}

struct Replay {
  kit: ActorTestKit,
  system: WeakActorSystem,
  counters: Arc<Counters>,
  subscriber: ClassicActorRef,
  actor: Option<ActorRef<Next>>,
}

impl Replay {
  fn new() -> Self {
    let kit = ActorTestKit::new("TypedBehaviorLifecycleMbt");
    let system = kit.system().classic().downgrade();
    let counters = Arc::new(Counters::default());
    let unhandled = Arc::clone(&counters);
    let subscriber = system.function_ref("unhandled-counter", move |_: Option<&ClassicActorRef>, message: Message| {
      if message.downcast_ref::<UnhandledMessage>().is_some() {
        unhandled.unhandled.fetch_add(1, Ordering::SeqCst);
      }
    });
    kit.system().classic().event_stream().subscribe(Some(subscriber.clone()), EventClass::of::<UnhandledMessage>());
    Self { kit, system, counters, subscriber, actor: None }
  }

  fn observe(&self) -> Observed {
    let alive = self.actor.as_ref().is_some_and(|actor| !actor.classic_ref().expect("a local actor").is_terminated());
    Observed {
      alive,
      factory_calls: self.counters.factory_calls.load(Ordering::SeqCst),
      post_stops: self.counters.post_stops.load(Ordering::SeqCst),
      handled: self.counters.handled.load(Ordering::SeqCst),
      unhandled: self.counters.unhandled.load(Ordering::SeqCst),
    }
  }

  fn actor(&self) -> &ActorRef<Next> {
    self.actor.as_ref().expect("the actor is spawned")
  }

  fn step(&mut self, action: &str) {
    match driven(action) {
      | "init" => {},
      | spawn if spawn.starts_with("spawn(") => {
        self.actor = Some(self.kit.spawn(named(&self.counters, argument(spawn))));
      },
      | send if send.starts_with("send(") => self.actor().tell(Next(argument(send).to_owned())),
      | "stopActor" => self.kit.stop(self.actor()),
      | other => panic!("unmapped Quint action {other}"),
    }
    self.system.run_until_idle();
  }

  fn finish(mut self) {
    self.kit.system().classic().event_stream().unsubscribe_all(Some(self.subscriber));
    self.kit.shutdown_test_kit();
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new();
  let mut result = Ok(());
  for row in rows {
    replay.step(&row.action);
    let real = replay.observe();
    if real != row.actor {
      result = Err(Box::new(Diverged { step: row.action.clone(), model: row.actor.clone(), real }));
      break;
    }
  }
  replay.finish();
  result
}

#[test]
fn typed_behavior_lifecycle_replays_the_selected_runs() {
  let runs = runs(include_str!("typed_behavior_lifecycle_traces.json"));
  assert_eq!(runs.len(), 12, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real actor at `step`, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model, real }) if at == step && parted(&model, &real) => {},
      | Ok(()) => panic!("{run}: the actor follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// The broken stop runs the deferred factory again. The real one leaves it.
#[test]
fn typed_behavior_lifecycle_rejects_undeferring_on_stop() {
  rejects(
    include_str!("typed_behavior_lifecycle_undefer_on_stop_traces.json"),
    "bugUndeferOnStopTest",
    "bugUndeferOnStop",
    |model, real| model.factory_calls == 2 && real.factory_calls == 1,
  );
}

// The broken spawn takes `same` as the initial behavior. The real one fails
// the actor.
#[test]
fn typed_behavior_lifecycle_rejects_an_initial_same() {
  rejects(
    include_str!("typed_behavior_lifecycle_initial_same_accepted_traces.json"),
    "bugInitialSameAcceptedTest",
    "bugInitialSameAccepted",
    |model, real| model.alive && !real.alive,
  );
}

// The broken `stopped` drops the receive without `PostStop`. The real one
// gives it `PostStop` first.
#[test]
fn typed_behavior_lifecycle_rejects_skipping_post_stop() {
  rejects(
    include_str!("typed_behavior_lifecycle_stopped_skips_post_stop_traces.json"),
    "bugStoppedSkipsPostStopTest",
    "bugStoppedSkipsPostStop",
    |model, real| model.post_stops == 0 && real.post_stops == 1,
  );
}

// The broken `empty` swallows a message. The real one publishes it as
// unhandled.
#[test]
fn typed_behavior_lifecycle_rejects_an_empty_that_ignores() {
  rejects(
    include_str!("typed_behavior_lifecycle_empty_ignores_traces.json"),
    "bugEmptyIgnoresTest",
    "bugEmptyIgnores",
    |model, real| model.unhandled == 0 && real.unhandled == 1,
  );
}
