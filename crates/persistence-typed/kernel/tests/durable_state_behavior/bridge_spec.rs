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

//! The behavior against an aggregate that calls the effector by itself: both have to notify, reply and
//! ask the store alike.

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::StateSourcedEffector,
};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{value_of, Fixture, Log, Request, Total, BACKOFF},
};

#[derive(Clone, Copy, Debug)]
enum Command {
  Add,
  Delete,
  Read,
  Refuse,
  Stop,
}

/// What a test does with one command.
#[derive(Clone, Copy, Debug)]
enum Input {
  Handled(Command),
  /// The store fails the write of an [`Command::Add`].
  FailedAdd,
}

const INPUTS: [Input; 5] = [
  Input::Handled(Command::Add),
  Input::Handled(Command::Delete),
  Input::Handled(Command::Read),
  Input::Handled(Command::Refuse),
  Input::FailedAdd,
];

fn note(log: &Log, total: &Total, revision: u64) {
  log.note(format!("reply {} at {revision}", total.0));
}

fn by_effects(fixture: &Fixture, id: &str) -> Behavior<Command> {
  let log = fixture.log.clone();
  DurableStateBehavior::from_config(fixture.restarting(id), move |total: &Total, command, effector| -> Effect<Total> {
    let (log, handle) = (log.clone(), effector.clone());
    let reply = move |total: &Total| note(&log, total, handle.last_revision());
    match command {
      | Command::Add => Effect::persist(Total::new(total.0 + 1)).then_run(reply).into(),
      | Command::Delete => Effect::delete().then_run(reply).into(),
      | Command::Read => Effect::none().then_run(reply).into(),
      | Command::Refuse => Effect::unhandled().into(),
      | Command::Stop => Effect::persist(Total::new(total.0 + 1)).then_stop().then_run(reply).into(),
    }
  })
  .into_behavior()
}

fn by_effector(fixture: &Fixture, id: &str) -> Behavior<Command> {
  let log = fixture.log.clone();
  StateSourcedEffector::behavior(fixture.restarting(id), move |_, _, effector| {
    let log = log.clone();
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, command| {
      let next = effector.with_state(ctx, |total| Total::new(total.0 + 1))?;
      let (log, handle) = (log.clone(), effector.clone());
      let reply = move |total: &Total| note(&log, total, handle.last_revision());
      match command {
        | Command::Add => effector.persist_state(ctx, next, move |_, total| {
          reply(total);
          Ok(Behaviors::same())
        }),
        | Command::Delete => {
          let handle = effector.clone();
          effector.delete_state(ctx, move |ctx| {
            handle.with_state(ctx, reply)?;
            Ok(Behaviors::same())
          })
        },
        | Command::Read => {
          effector.with_state(ctx, reply)?;
          Ok(Behaviors::same())
        },
        | Command::Refuse => Ok(Behaviors::unhandled()),
        | Command::Stop => effector.persist_state(ctx, next, move |_, total| {
          reply(total);
          Ok(Behaviors::stopped())
        }),
      }
    }))
  })
}

/// Notes the open question to the store, and answers it.
fn answer(fixture: &Fixture) {
  fixture.log.note(match fixture.store.open_request().expect("a store call is waiting") {
    | Request::Get => "get".to_owned(),
    | Request::Upsert(record) => format!("upsert {} at {}", value_of(&record), record.revision),
    | Request::Delete(revision) => format!("delete at {revision}"),
  });
  fixture.answer();
}

/// Everything that the outside sees of an aggregate which gets `inputs` and then a stop.
fn history(fixture: &Fixture, id: &str, behavior: Behavior<Command>, inputs: &[Input]) -> Vec<String> {
  let actor: ActorRef<Command> = fixture.kit.spawn(behavior);
  run_until_idle(&fixture.kit);
  answer(fixture);
  for input in inputs.iter().copied().chain([Input::Handled(Command::Stop)]) {
    let command = if let Input::Handled(command) = input { command } else { Command::Add };
    actor.tell(command);
    run_until_idle(&fixture.kit);
    if matches!(input, Input::FailedAdd) {
      fixture.fail();
      fixture.time_passes(BACKOFF * 2);
    }
    if fixture.store.open_request().is_some() {
      answer(fixture);
    }
  }
  assert!(fixture.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
  let (record, revision) = fixture.store.stored(id);
  fixture.log.note(format!("stored {:?} at {revision}", record.as_ref().map(value_of)));
  fixture.log.take()
}

/// Every sequence of three inputs.
#[test]
fn the_behavior_does_what_its_effector_does() {
  let fixture = Fixture::new();
  let sequences = INPUTS
    .iter()
    .flat_map(|one| INPUTS.iter().flat_map(move |two| INPUTS.iter().map(move |three| [*one, *two, *three])));
  let mut count = 0;
  for (index, inputs) in sequences.enumerate() {
    let (one, other) = (format!("effects-{index}"), format!("effector-{index}"));
    let bridged = history(&fixture, &one, by_effects(&fixture, &one), &inputs);
    let direct = history(&fixture, &other, by_effector(&fixture, &other), &inputs);
    assert_eq!(bridged, direct, "{inputs:?}");
    count += 1;
  }
  assert_eq!(count, 125);
}

#[test]
fn a_history_shows_the_signals_the_replies_and_the_store_calls() {
  let fixture = Fixture::new();
  let inputs = [Input::Handled(Command::Add), Input::FailedAdd, Input::Handled(Command::Delete)];
  assert_eq!(
    history(&fixture, "total", by_effects(&fixture, "total"), &inputs),
    [
      "get",
      "RecoveryCompleted sees 0",
      "upsert 1 at 1",
      "reply 1 at 1",
      "PreRestart sees 1",
      "get",
      "RecoveryCompleted sees 1",
      "delete at 2",
      "reply 0 at 2",
      "upsert 1 at 3",
      "reply 1 at 3",
      "PostStop sees 1",
      "stored Some(1) at 3",
    ]
  );
}
