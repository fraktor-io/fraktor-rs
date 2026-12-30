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

//! Shared fixtures for `EventSourcedActorFailureSpec` and `EventSourcedActorDeleteFailureSpec`.

use std::{
  any::Any,
  collections::BTreeMap,
  error::Error,
  fmt::{self, Debug},
  future::{ready, Ready},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{PersistenceSetup, PluginSettings},
  snapshot::SnapshotStore,
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

pub(crate) const INMEM_JOURNAL: &str = "pekko.persistence.journal.inmem";
pub(crate) const INMEM_SNAPSHOT_STORE: &str = "pekko.persistence.snapshot-store.inmem";

/// In-memory snapshot store so `Persistence` does not emit the unconfigured-snapshot-store warning
/// (matching `PersistenceSpec.config` which configures a default snapshot store).
#[derive(Clone, Default)]
struct EmptySnapshotStore;

impl SnapshotStorePort for EmptySnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

pub(crate) fn with_default_snapshot_store(setup: PersistenceSetup) -> PersistenceSetup {
  let plugin = PluginSettings::new(|_, _| Ok(SnapshotStore::props(EmptySnapshotStore::default)));
  setup.with_plugin(INMEM_SNAPSHOT_STORE, plugin).with_default_snapshot_store(INMEM_SNAPSHOT_STORE)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cmd(pub(crate) String);

impl Cmd {
  pub(crate) fn new(data: &str) -> Self {
    Self(data.to_owned())
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Evt(pub(crate) String);

pub(crate) struct GetState;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SimulatedException(pub(crate) String);

impl fmt::Display for SimulatedException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl Error for SimulatedException {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SimulatedSerializationException(pub(crate) String);

impl fmt::Display for SimulatedSerializationException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl Error for SimulatedSerializationException {}

pub(crate) fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// `pekko.test.single-expect-default = 10s` (`PersistenceSpec.scala`).
pub(crate) fn single_expect() -> Duration {
  dilated(Duration::from_secs(10))
}

pub(crate) fn spec(name: &str, setup: PersistenceSetup) -> FraktorSpec {
  FraktorSpec::with_setup(name, ActorSystemSetup::empty().with_setup(setup))
}

pub(crate) fn expect<T: Any + Clone + Debug + PartialEq>(probe: &mut TestProbe, expected: &T) {
  assert_eq!(probe.expect_msg_type_within::<T>(single_expect()), *expected);
}

/// Shared in-memory store mirroring `InmemMessages` (`InmemJournal.scala:166-204`).
#[derive(Clone, Default)]
pub(crate) struct StoredEvents(Arc<Mutex<BTreeMap<String, Vec<PersistentRepr>>>>);

impl StoredEvents {
  pub(crate) fn add(&self, event: PersistentRepr) {
    self.0.lock().expect("stored events").entry(event.persistence_id.to_string()).or_default().push(event);
  }

  pub(crate) fn read(&self, persistence_id: &str, from: u64, to: u64, max: u64) -> Vec<PersistentRepr> {
    let limit = usize::try_from(max).unwrap_or(usize::MAX);
    self
      .0
      .lock()
      .expect("stored events")
      .get(persistence_id)
      .map(|events| {
        events
          .iter()
          .filter(|event| event.sequence_nr >= from && event.sequence_nr <= to)
          .take(limit)
          .cloned()
          .collect()
      })
      .unwrap_or_default()
  }

  pub(crate) fn highest_sequence_nr(&self, persistence_id: &str) -> u64 {
    self
      .0
      .lock()
      .expect("stored events")
      .get(persistence_id)
      .and_then(|events| events.iter().map(|event| event.sequence_nr).max())
      .unwrap_or(0)
  }

  pub(crate) fn delete_to(&self, persistence_id: &str, to_sequence_nr: u64) {
    if let Some(events) = self.0.lock().expect("stored events").get_mut(persistence_id) {
      events.retain(|event| event.sequence_nr > to_sequence_nr);
    }
  }
}

/// Mirrors `EventSourcedActorFailureSpec.Supervisor` and `ResumingSupervisor`
/// (`EventSourcedActorFailureSpec.scala:91-110`).
pub(crate) struct Supervisor {
  test_actor: ActorRef,
  directive: Directive,
}

impl Supervisor {
  pub(crate) fn restarting(test_actor: ActorRef) -> Props {
    Props::new(move || Self { test_actor: test_actor.clone(), directive: Directive::Restart })
  }

  pub(crate) fn resuming(test_actor: ActorRef) -> Props {
    Props::new(move || Self { test_actor: test_actor.clone(), directive: Directive::Resume })
  }
}

impl Actor for Supervisor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let test_actor = self.test_actor.clone();
    let directive = self.directive;
    SupervisorStrategy::one_for_one(10).with_logging_enabled(false).with_decider(
      move |_: &ActorRef, cause: &FailureCause| {
        if let Ok(Some(err)) = cause.with_ref::<SimulatedException, _>(Clone::clone) {
          test_actor.tell(err, test_actor.no_sender());
        } else {
          test_actor.tell(cause.clone(), test_actor.no_sender());
        }
        directive
      },
    )
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = ctx.sender();
    if let Some(props) = message.downcast_ref::<Props>() {
      let child = ctx.actor_of_anonymous(props.clone());
      sender.tell(child, ctx.self_ref());
    } else {
      sender.tell(message, ctx.self_ref());
    }
    Ok(())
  }
}
