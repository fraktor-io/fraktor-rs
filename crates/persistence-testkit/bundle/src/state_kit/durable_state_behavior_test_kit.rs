// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runs one command at a time against a durable state behavior
//! (`DurableStateBehaviorTestKit.scala`, `DurableStateBehaviorTestKitImpl.scala`).

use std::{
  fmt::Debug,
  marker::PhantomData,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  drop_one_by_one::DropOneByOne,
  message::Message,
  serialization::{Serialization, SerializationError, SerializationExtension, Serializers},
  sync::Arc as KernelArc,
  UserValue,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_typed_kernel::state::StateQuery;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

use super::{CommandResult, CommandResultWithReply, RestartResult, SerializationSettings};
use crate::memory::InMemoryDurableStateStore;

/// Tests a durable state behavior with commands `M` and state `S`, one command at a time.
///
/// The behavior runs in a real actor over an in-memory store. Each call waits until the actor has
/// handled the command and the store has confirmed its write.
///
/// ```
/// use std::sync::Arc;
///
/// use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
/// use fraktor_persistence_testkit::{
///   kit::DurableStateTestKitPlugin, memory::InMemoryDurableStateStore,
///   state_kit::DurableStateBehaviorTestKit,
/// };
/// use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
/// use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
///
/// let store = Arc::new(InMemoryDurableStateStore::new());
/// let setup =
///   ActorSystemSetup::empty().with_setup(DurableStateTestKitPlugin::persistence_setup(&store));
/// let actors = ActorTestKit::with_setup("Counter", setup);
/// let counter = DurableStateBehavior::new("counter", 0, |total, amount: &i32| {
///   Effect::persist(total + amount)
/// });
/// let mut kit =
///   DurableStateBehaviorTestKit::<i32, i32, _>::new(&actors, store, counter.into_behavior());
/// assert_eq!(*kit.run_command(2).state(), 2);
/// assert_eq!(*kit.restart().state(), 2);
/// ```
pub struct DurableStateBehaviorTestKit<'a, M: Send + 'static, S: Send + Debug + 'static, T: Send + 'static> {
  actors: &'a ActorTestKit<T>,
  store: Arc<InMemoryDurableStateStore>,
  behavior: Behavior<M>,
  actor: ActorRef<M>,
  persistence_id: String,
  serialization: KernelArc<Serialization>,
  settings: SerializationSettings,
  empty_state_verified: bool,
  state: PhantomData<fn() -> S>,
}

impl<'a, M, S, T> DurableStateBehaviorTestKit<'a, M, S, T>
where
  M: Clone + Debug + PartialEq + Send + Sync + 'static,
  S: Clone + Debug + PartialEq + Send + Sync + 'static,
  T: Send + 'static,
{
  /// Starts `behavior`, and checks the serialization of commands, replies and states.
  ///
  /// `store` is the store that `behavior` finds in the actor system, for which
  /// [`DurableStateTestKitPlugin`](crate::kit::DurableStateTestKitPlugin) registers it. The test kit
  /// removes everything that it holds.
  ///
  /// # Panics
  ///
  /// Panics when `behavior` is neither a durable state behavior nor one that wraps it.
  #[must_use]
  pub fn new(actors: &'a ActorTestKit<T>, store: Arc<InMemoryDurableStateStore>, behavior: Behavior<M>) -> Self {
    Self::with_settings(actors, store, behavior, SerializationSettings::ENABLED)
  }

  /// The same with other serialization checks.
  ///
  /// # Panics
  ///
  /// Panics as [`new`](Self::new) does.
  #[must_use]
  pub fn with_settings(
    actors: &'a ActorTestKit<T>,
    store: Arc<InMemoryDurableStateStore>,
    behavior: Behavior<M>,
    settings: SerializationSettings,
  ) -> Self {
    store.clear_all();
    let serialization =
      actors.system().classic().extension(&SerializationExtension).expect("every actor system has a serialization");
    let actor = actors.spawn(behavior.clone());
    let ids = actors.create_test_probe();
    StateQuery::<S>::PersistenceId(ids.actor_ref().clone()).ask(&actor);
    let persistence_id =
      receive_last(&ids).into_inner().expect("Only DurableStateBehavior, or nested DurableStateBehavior allowed.");
    Self {
      actors,
      store,
      behavior,
      actor,
      persistence_id,
      serialization,
      settings,
      empty_state_verified: false,
      state: PhantomData,
    }
  }

  /// Runs `command`, and returns the state after it.
  ///
  /// # Panics
  ///
  /// Panics when the actor does not tell its state in time, or when a serialization check fails.
  pub fn run_command(&mut self, command: M) -> CommandResult<M, S> {
    let command = UserValue::new(command);
    self.check_before(&command);
    self.actor.tell((*command).clone());
    let state = UserValue::new(self.state());
    self.check_state(&state, "State");
    CommandResult::new(command, state)
  }

  /// Runs the command that `make` creates with the address for the reply, and returns the reply and
  /// the state after it.
  ///
  /// # Panics
  ///
  /// Panics when no reply arrives in time, and as [`run_command`](Self::run_command) does.
  pub fn run_command_with_reply<R>(&mut self, make: impl FnOnce(ActorRef<R>) -> M) -> CommandResultWithReply<M, S, R>
  where
    R: Clone + Debug + PartialEq + Send + Sync + 'static,
  {
    let make = UserValue::new(make);
    let replies = self.actors.create_test_probe();
    let command = UserValue::new(make.into_inner()(replies.actor_ref().clone()));
    self.check_before(&command);
    self.actor.tell((*command).clone());
    let reply = receive_last(&replies)
      .into_inner()
      .unwrap_or_else(|| panic!("Missing expected reply for command [{:?}].", *command));
    let reply = UserValue::new(reply);
    let state = UserValue::new(self.state());
    self.check_state(&state, "State");
    if self.settings.verify_commands {
      self.check(&*reply, "Reply");
    }
    CommandResultWithReply::new(CommandResult::new(command, state), reply)
  }

  /// Returns the state, after the commands that the actor got before.
  ///
  /// # Panics
  ///
  /// Panics when the actor does not tell its state in time, such as after it has stopped.
  #[must_use]
  pub fn state(&self) -> S {
    self.ask_state().into_inner().expect("The DurableStateBehavior did not tell its state. See logs.")
  }

  /// Stops the actor and starts the behavior again, which recovers from the store.
  ///
  /// # Panics
  ///
  /// Panics when the actor does not stop or does not recover in time.
  pub fn restart(&mut self) -> RestartResult<S> {
    self.actors.stop(&self.actor);
    self.actor = self.actors.spawn(self.behavior.clone());
    RestartResult { state: self.ask_state().into_inner().expect("Could not restart DurableStateBehavior. See logs.") }
  }

  /// Removes what the store holds for this behavior, and restarts it.
  ///
  /// # Panics
  ///
  /// Panics as [`restart`](Self::restart) does.
  pub fn clear(&mut self) {
    self.store.clear_by_persistence_id(&self.persistence_id);
    drop(UserValue::new(self.restart()));
  }

  /// Asks with a probe of its own, so that the late reply to a query that timed out does not answer
  /// a later one. Pekko keeps one probe, because its store ends a write at once
  /// (`PersistenceTestKitDurableStateStore.scala:81-88`), while a write here can stay open.
  fn ask_state(&self) -> DropOneByOne<Option<S>> {
    let states = self.actors.create_test_probe();
    StateQuery::state(states.actor_ref().clone()).ask(&self.actor);
    receive_last(&states)
  }

  fn check_before(&mut self, command: &M) {
    if self.settings.verify_commands {
      self.check(command, "Command");
    }
    if self.settings.enabled && self.settings.verify_state && !self.empty_state_verified {
      self.check_state(&UserValue::new(self.state()), "Empty State");
      self.empty_state_verified = true;
    }
  }

  fn check_state(&self, state: &S, kind: &str) {
    if self.settings.verify_state {
      self.check(state, kind);
    }
  }

  fn check<V: Clone + Debug + PartialEq + Send + Sync + 'static>(&self, value: &V, kind: &str) {
    if !self.settings.enabled {
      return;
    }
    let message = UserValue::new(Message::new(value.clone()));
    let copy =
      self.round_trip(&message).unwrap_or_else(|error| panic!("{kind} [{value:?}] isn't serializable: {error}"));
    let copy = UserValue::new(copy);
    assert!(
      !self.settings.verify_equality || copy.downcast_ref::<V>() == Some(value),
      "{kind} [{value:?}] isn't serializable: it was read back as another value"
    );
  }

  /// `SerializationTestKit.verifySerialization` (`SerializationTestKit.scala:42-54`).
  fn round_trip(&self, message: &Message) -> Result<Message, SerializationError> {
    let serializer = self.serialization.find_serializer_for(message)?;
    let manifest = Serializers::manifest_for(serializer.as_ref(), message, self.serialization.types())?;
    self.serialization.deserialize(&serializer.to_binary(message)?, serializer.identifier(), &manifest)
  }
}

/// Returns the next message, or `None` when none arrives in time, and stops `probe`.
fn receive_last<V: Send + Debug + 'static>(probe: &TestProbe<V>) -> DropOneByOne<Option<V>> {
  let message = DropOneByOne(catch_unwind(AssertUnwindSafe(|| probe.receive_message())).ok());
  probe.stop();
  message
}
