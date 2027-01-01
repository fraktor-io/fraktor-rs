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

//! The owners of the test kit (#3974): results of commands and processing policies, each with values whose
//! drops panic.

use std::{
  cell::Cell,
  panic::{self, AssertUnwindSafe},
  sync::Arc,
  thread,
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_testkit::{
  kit::{
    DurableStateTestKitPlugin, JournalOperation, PersistenceTestKit, PersistenceTestKitPlugin, ProcessingPolicy,
    ProcessingResult, TestKitError,
  },
  memory::InMemoryDurableStateStore,
  state_kit::{CommandResult, CommandResultWithReply, DurableStateBehaviorTestKit, SerializationSettings},
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
use fraktor_testkit_typed::actor_test_kit::{ActorTestKit, TestKitCommand};

const NAME: &str = "OwnerDrop";

thread_local! {
  /// Whether the drop of a value panics on this thread. The actors drop their copies on other threads.
  static ARMED: Cell<bool> = const { Cell::new(false) };
  /// How many armed values have been dropped.
  static DROPPED: Cell<usize> = const { Cell::new(0) };
  /// How many of them met the panic of another one, which would have ended the process.
  static MET: Cell<usize> = const { Cell::new(0) };
}

/// A value of the user. Its drop panics while this thread is armed. If it meets another panic, it counts that
/// instead of ending the process, so that the replay can tell where the two sides differ.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Held;

impl Drop for Held {
  fn drop(&mut self) {
    if !ARMED.get() {
      return;
    }
    DROPPED.set(DROPPED.get() + 1);
    let meets = thread::panicking();
    MET.set(MET.get() + usize::from(meets));
    assert!(meets, "the drop of a value panics (expected)");
  }
}

/// What one drop has shown.
pub(super) struct Drops {
  pub(super) values: usize,
  /// The panic of a value has left its drop.
  pub(super) escaped: bool,
}

/// Runs `end`, in which the drop of every value panics.
pub(super) fn watch(end: impl FnOnce()) -> Drops {
  DROPPED.set(0);
  MET.set(0);
  ARMED.set(true);
  let ended = panic::catch_unwind(AssertUnwindSafe(end));
  ARMED.set(false);
  Drops { values: DROPPED.get(), escaped: ended.is_err() || MET.get() > 0 }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Command {
  held: Held,
  reply_to: Option<ActorRef<Held>>,
}

fn on_command(_: &Held, command: &Command) -> Effect<Held> {
  match &command.reply_to {
    | Some(reply_to) => Effect::reply(reply_to.clone(), Held).into(),
    | None => Effect::none().into(),
  }
}

/// Lets `run` give a command to an aggregate that keeps its state.
fn with_aggregate<R>(run: impl FnOnce(DurableStateBehaviorTestKit<'_, Command, Held, TestKitCommand>) -> R) -> R {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let setup = ActorSystemSetup::empty().with_setup(DurableStateTestKitPlugin::persistence_setup(&store));
  let actors = ActorTestKit::with_setup(NAME, setup);
  let aggregate = DurableStateBehavior::new("held", Held, on_command).into_behavior();
  run(DurableStateBehaviorTestKit::with_settings(&actors, store, aggregate, SerializationSettings::DISABLED))
}

pub(super) fn result() -> CommandResult<Command, Held> {
  with_aggregate(|mut kit| kit.run_command(Command { held: Held, reply_to: None }))
}

pub(super) fn result_with_reply() -> CommandResultWithReply<Command, Held, Held> {
  with_aggregate(|mut kit| kit.run_command_with_reply(|reply_to| Command { held: Held, reply_to: Some(reply_to) }))
}

/// Only the drop of its value matters.
struct Policy(Held);

impl ProcessingPolicy<JournalOperation> for Policy {
  fn try_process(&self, _: &str, _: &JournalOperation) -> ProcessingResult {
    ProcessingResult::Success
  }
}

/// A journal whose policy is below two counted ones (`ProcessingPolicy.scala:93-130`), and its system.
pub(super) fn policies() -> (PersistenceTestKit, ActorTestKit) {
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
  let actors = ActorTestKit::with_setup(NAME, setup);
  let kit = PersistenceTestKit::new(actors.system().classic()).expect("the test kit");
  kit.with_policy(Arc::new(Policy(Held)));
  for _ in 0..2 {
    let held = Held;
    let never = move |_: &str, _: &JournalOperation| {
      let _: &Held = &held;
      false
    };
    kit.fail_next_n_ops_cond_with(never, 1, TestKitError::ExpectedFailure);
  }
  (kit, actors)
}
