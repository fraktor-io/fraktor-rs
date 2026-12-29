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

//! The counter of `EventSourcedBehaviorSpec.scala:110-326`.
//!
//! `PersistFilteredEvent` and `GetLastSequenceNumber` have no counterpart, because the only case that
//! sends them (lines 371-389) needs `FilteredPayload`, which does not exist here.

use std::{panic::panic_any, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  Done,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestError};
use serde::{Deserialize, Serialize};

use super::json_serialization::json_serialization;

pub(crate) const FIRST_LOGGING: &str = "first logging";
pub(crate) const SECOND_LOGGING: &str = "second logging";

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Command {
  Increment,
  IncrementThenLogThenStop,
  IncrementTwiceThenLogThenStop,
  IncrementLater,
  IncrementAfterReceiveTimeout,
  IncrementTwiceAndThenLog,
  IncrementWithConfirmation(ActorRef<Done>),
  DoNothingAndThenLog,
  EmptyEventsListAndThenLog,
  GetValue(ActorRef<State>),
  DelayFinished,
  Timeout,
  LogThenStop,
  Fail,
  StopIt,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(crate) struct Incremented(pub(crate) u64);

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(crate) struct State {
  pub(crate) value: u64,
  pub(crate) history: Vec<u64>,
}

pub(crate) fn state(value: u64, history: impl IntoIterator<Item = u64>) -> State {
  State { value, history: history.into_iter().collect() }
}

/// Where a counter reports what happens to it. The original makes a probe that nobody reads for each
/// one that a case leaves out.
#[derive(Default)]
pub(crate) struct Probes {
  pub(crate) logging: Option<ActorRef<&'static str>>,
  pub(crate) events: Option<ActorRef<(State, Incremented)>>,
  pub(crate) snapshots: Option<ActorRef<EventSourcedSignal>>,
}

pub(crate) type Counter = EventSourcedBehavior<Command, Incremented, State>;

/// `EventSourcedBehaviorSpec.scala:185-326`.
pub(crate) fn counter(persistence_id: &str, probes: Probes) -> Counter {
  let Probes { logging, events, snapshots } = probes;
  EventSourcedBehavior::new(
    persistence_id,
    state(0, []),
    move |state: &State, command: &Command| on_command(state, command, logging.as_ref()),
    move |mut state: State, event: &Incremented| {
      if let Some(probe) = &events {
        probe.tell((state.clone(), event.clone()));
      }
      state.history.push(state.value);
      state.value += event.0;
      state
    },
  )
  .receive_signal(move |_, signal, _| {
    let EffectorSignal::Persistence(signal) = signal else { return Ok(false) };
    match signal {
      | EventSourcedSignal::RecoveryCompleted => {},
      | EventSourcedSignal::SnapshotCompleted(_) | EventSourcedSignal::SnapshotFailed { .. } => {
        if let Some(probe) = &snapshots {
          probe.tell(signal.clone());
        }
      },
      | _ => return Ok(false),
    }
    Ok(true)
  })
}

fn on_command(
  state: &State,
  command: &Command,
  logging: Option<&ActorRef<&'static str>>,
) -> Effect<Incremented, State> {
  let log = |text: &'static str| {
    let logging = logging.cloned();
    move |_: &State| {
      if let Some(probe) = logging {
        probe.tell(text);
      }
    }
  };
  match command {
    | Command::Increment => Effect::persist(Incremented(1)).into(),
    | Command::IncrementThenLogThenStop => {
      Effect::persist(Incremented(1)).then_run(log(FIRST_LOGGING)).then_stop().into()
    },
    | Command::IncrementTwiceThenLogThenStop => {
      Effect::persist_all(vec![Incremented(1), Incremented(2)]).then_run(log(FIRST_LOGGING)).then_stop().into()
    },
    | Command::IncrementWithConfirmation(reply_to) => {
      Effect::persist(Incremented(1)).then_reply(reply_to.clone(), |_| Done).into()
    },
    | Command::GetValue(reply_to) => {
      reply_to.tell(state.clone());
      Effect::none().into()
    },
    // `ContextCommands` does what these two do with the context.
    | Command::IncrementLater | Command::IncrementAfterReceiveTimeout => Effect::none().into(),
    | Command::DelayFinished => Effect::persist(Incremented(10)).into(),
    | Command::Timeout => Effect::persist(Incremented(100)).into(),
    | Command::IncrementTwiceAndThenLog => Effect::persist_all(vec![Incremented(1), Incremented(1)])
      .then_run(log(FIRST_LOGGING))
      .then_run(log(SECOND_LOGGING))
      .into(),
    | Command::EmptyEventsListAndThenLog => Effect::persist_all(Vec::new()).then_run(log(FIRST_LOGGING)).into(),
    | Command::DoNothingAndThenLog => Effect::none().then_run(log(FIRST_LOGGING)).into(),
    | Command::LogThenStop => Effect::none().then_run(log(FIRST_LOGGING)).then_stop().into(),
    | Command::Fail => panic_any(TestError::new("boom!")),
    | Command::StopIt => Effect::none().then_stop().into(),
  }
}

/// Uses the context for the commands of `EventSourcedBehaviorSpec.scala:225-246`. The command handler of
/// the original does it itself, but the one of `EventSourcedBehavior` gets no context here.
pub(crate) struct ContextCommands;

impl BehaviorInterceptor<Command> for ContextCommands {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> Result<PartialReceive<Command>, ActorError> {
    match message {
      | Command::IncrementLater => {
        let delay = ctx.spawn_anonymous(Behaviors::with_timers(|timers| {
          timers.start_single_timer("tick", (), Duration::from_millis(10)).expect("timer start must succeed");
          Behaviors::receive_message(|()| Behaviors::stopped())
        }));
        ctx.watch_with(&delay, Command::DelayFinished);
      },
      | Command::IncrementAfterReceiveTimeout => {
        ctx.set_receive_timeout(dilated(Duration::from_millis(10)), Command::Timeout);
      },
      | Command::Timeout => ctx.cancel_receive_timeout(),
      | _ => {},
    }
    target.apply(ctx, message)
  }
}

/// Starts a system with `persistence`, which stores the events and the states as JSON.
pub(crate) fn counter_test_kit(persistence: PersistenceSetup) -> ActorTestKit {
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence)
    .with_setup(json_serialization::<Incremented, State>("example.Incremented", "example.State"));
  ActorTestKit::with_setup("EventSourcedBehaviorSpec", setup)
}
