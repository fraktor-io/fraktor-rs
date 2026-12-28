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

//! An aggregate that notes what each of its callbacks sees.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{setup::Setup, supervision::ActorError};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_typed_kernel::{
  state::{DurableStateSignal, StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig},
  EffectorError,
};
use fraktor_testkit_typed::ManualTime;

use super::held_store::{AsText, HeldStore, Total};
use crate::effector::{run_until_idle, test_kit_with_setup, TestKit};

pub(crate) const BACKOFF: Duration = Duration::from_secs(1);

/// A command that is neither `Clone` nor `Sync`.
pub(crate) type Command = Box<dyn FnOnce(&mut dyn ActorContext<Do>, &Account) -> Outcome + Send>;
pub(crate) struct Do(pub(crate) Command);
pub(crate) type Outcome = Result<Behavior<Do>, ActorError>;

/// What a command can use.
#[derive(Clone)]
pub(crate) struct Account {
  pub(crate) effector: StateSourcedEffector<Total, Do>,
  pub(crate) log: Log,
}

#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  pub(crate) fn note(&self, entry: impl Into<String>) {
    self.0.lock().unwrap().push(entry.into());
  }

  /// The entries since the last call.
  pub(crate) fn take(&self) -> Vec<String> {
    self.0.lock().unwrap().drain(..).collect()
  }
}

impl Account {
  pub(crate) fn total(&self, ctx: &dyn ActorContext<Do>) -> Result<u64, EffectorError> {
    self.effector.with_state(ctx, |total| total.0)
  }

  /// Stores `value`, and notes the state and the revision that the callback sees.
  pub(crate) fn store(&self, ctx: &mut dyn ActorContext<Do>, value: u64) -> Outcome {
    let account = self.clone();
    self.effector.persist_state(ctx, Total::new(value), move |_, total| {
      account.log.note(format!("stored {} at {}", total.0, account.effector.last_revision()));
      Ok(Behaviors::same())
    })
  }

  pub(crate) fn delete(&self, ctx: &mut dyn ActorContext<Do>) -> Outcome {
    let account = self.clone();
    self.effector.delete_state(ctx, move |ctx| {
      account.log.note(format!("deleted to {} at {}", account.total(ctx)?, account.effector.last_revision()));
      Ok(Behaviors::same())
    })
  }
}

/// A command that runs `body`.
pub(crate) fn run(body: impl FnOnce(&mut dyn ActorContext<Do>, &Account) -> Outcome + Send + 'static) -> Do {
  Do(Box::new(body))
}

pub(crate) fn store(value: u64) -> Do {
  run(move |ctx, account| account.store(ctx, value))
}

pub(crate) fn delete() -> Do {
  run(|ctx, account| account.delete(ctx))
}

/// Notes the state that a command sees.
pub(crate) fn read() -> Do {
  run(|ctx, account| {
    account.log.note(format!("read {}", account.total(ctx)?));
    Ok(Behaviors::same())
  })
}

pub(crate) fn note(entry: &'static str) -> Do {
  run(move |_, account| {
    account.log.note(entry);
    Ok(Behaviors::same())
  })
}

pub(crate) struct Fixture {
  pub(crate) kit: TestKit,
  pub(crate) time: ManualTime,
  pub(crate) store: HeldStore,
  pub(crate) log: Log,
}

impl Fixture {
  pub(crate) fn new() -> Self {
    Self::with(PersistenceSetup::new())
  }

  pub(crate) fn with(persistence: PersistenceSetup) -> Self {
    Self::with_setup(persistence)
  }

  /// An actor system with `setup` and the clock of the test.
  pub(crate) fn with_setup(setup: impl Setup) -> Self {
    let kit = test_kit_with_setup("StateSourced", ManualTime::config().with_setup(setup));
    let time = ManualTime::from_system(kit.system());
    Self { kit, time, store: HeldStore::default(), log: Log::default() }
  }

  /// The configuration of the aggregate `id`, which notes each signal with the state that it sees.
  pub(crate) fn config(&self, id: &str) -> StateSourcedEffectorConfig<Total> {
    let log = self.log.clone();
    StateSourcedEffectorConfig::new(id, || Total::new(0), Arc::new(self.store.clone()), AsText).with_signal_handler(
      move |total: &Total, signal| {
        log.note(format!("{} sees {}", name_of(signal), total.0));
        Ok(true)
      },
    )
  }

  /// The same, restarted after a failure of the store.
  pub(crate) fn restarting(&self, id: &str) -> StateSourcedEffectorConfig<Total> {
    self.config(id).with_on_persist_failure(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0))
  }

  pub(crate) fn behavior(&self, config: StateSourcedEffectorConfig<Total>) -> Behavior<Do> {
    let log = self.log.clone();
    StateSourcedEffector::behavior(config, move |_, total, effector| {
      log.note(format!("ready with {}", total.0));
      let account = Account { effector, log: log.clone() };
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Do>, Do(command)| command(ctx, &account)))
    })
  }

  /// Starts an aggregate, whose first question to the store stays open.
  pub(crate) fn spawn(&self, config: StateSourcedEffectorConfig<Total>) -> ActorRef<Do> {
    let actor = self.kit.spawn(self.behavior(config));
    run_until_idle(&self.kit);
    actor
  }

  /// Starts an aggregate that has nothing stored, and lets it recover.
  pub(crate) fn spawn_ready(&self, config: StateSourcedEffectorConfig<Total>) -> ActorRef<Do> {
    let actor = self.spawn(config);
    self.answer();
    assert_eq!(self.log.take(), ["RecoveryCompleted sees 0", "ready with 0"]);
    actor
  }

  pub(crate) fn send(&self, actor: &ActorRef<Do>, command: Do) {
    actor.tell(command);
    run_until_idle(&self.kit);
  }

  pub(crate) fn answer(&self) {
    self.store.answer();
    run_until_idle(&self.kit);
  }

  pub(crate) fn fail(&self) {
    self.store.fail();
    run_until_idle(&self.kit);
  }

  pub(crate) fn time_passes(&self, amount: Duration) {
    self.time.time_passes(amount);
    run_until_idle(&self.kit);
  }

  pub(crate) fn has_stopped(&self, actor: &ActorRef<Do>) -> bool {
    self.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic"))
  }

  /// Starts a parent of `child` that notes why it ends.
  pub(crate) fn spawn_watched(&self, child: Behavior<Do>) -> ActorRef<Do> {
    let started = Arc::new(Mutex::new(None));
    let (slot, log) = (started.clone(), self.log.clone());
    drop(self.kit.spawn::<()>(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let actor = ctx.spawn_anonymous(child.clone());
      ctx.watch(&actor);
      *slot.lock().unwrap() = Some(actor);
      let log = log.clone();
      Behaviors::receive_signal(move |_: &mut dyn ActorContext<()>, signal: &Signal| {
        if let Signal::ChildFailed(failed) = signal {
          log.note(format!("failed: {}", failed.cause().message().unwrap_or("without a message")));
        }
        Behaviors::same()
      })
    })));
    run_until_idle(&self.kit);
    let actor = started.lock().unwrap().take();
    actor.expect("a started aggregate")
  }
}

fn name_of(signal: &StateEffectorSignal) -> &'static str {
  match signal {
    | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted) => "RecoveryCompleted",
    | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryFailed(_)) => "RecoveryFailed",
    | StateEffectorSignal::Actor(Signal::PostStop) => "PostStop",
    | StateEffectorSignal::Actor(Signal::PreRestart) => "PreRestart",
    | StateEffectorSignal::Actor(Signal::Terminated(_)) => "Terminated",
    | StateEffectorSignal::Actor(_) => "another signal",
  }
}
