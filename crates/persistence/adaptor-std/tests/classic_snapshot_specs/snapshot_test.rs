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

//! `SnapshotSpec.scala`: recovery from a snapshot that the bounds of the recovery select.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  event::EventClass,
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::{
  classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  snapshot::protocol::{
    delete_many::{DeleteSnapshots, DeleteSnapshotsSuccess},
    DeleteSnapshot, DeleteSnapshotSuccess, SaveSnapshotSuccess, SnapshotMetadata,
  },
};
use fraktor_testkit::test_kit::TestProbe;

use crate::fixture::{list, state_of, text_of, SnapshotDir, SnapshotSpec, EXPECT};

const UP_TO_ALL: u64 = u64::MAX;

struct TakeSnapshot;
struct GetState;
struct Delete1(SnapshotMetadata);
struct DeleteN(SnapshotSelectionCriteria);

struct SaveSnapshotTestPersistentActor {
  name: String,
  probe: ActorRef,
  /// The newest entry comes first.
  state: Vec<String>,
}

impl PersistentActorBehavior for SaveSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if let Some(payload) = text_of(&event) {
      self.state.insert(0, format!("{payload}-{}", ctx.last_sequence_nr()));
    } else if let RecoveryEvent::SnapshotOffer(offer) = &event {
      self.state = state_of(offer);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<String>() {
      ctx.persist(message, |actor, ctx, payload| {
        let payload = payload.downcast_ref::<String>().expect("an event is a text");
        actor.state.insert(0, format!("{payload}-{}", ctx.last_sequence_nr()));
        Ok(())
      })?;
    } else if message.is::<TakeSnapshot>() {
      ctx.save_snapshot(Message::new(self.state.clone()));
    } else if let Some(saved) = message.downcast_ref::<SaveSnapshotSuccess>() {
      self.probe.tell(Message::new(saved.metadata.sequence_nr), ctx.self_ref());
    } else if message.is::<GetState>() {
      self.probe.tell(Message::new(self.state.iter().rev().cloned().collect::<Vec<_>>()), ctx.self_ref());
    }
    Ok(())
  }
}

/// `LoadSnapshotTestPersistentActor`, `IgnoringSnapshotTestPersistentActor` when it does not handle offers, and
/// `DeleteSnapshotTestPersistentActor` with the two delete commands.
struct LoadSnapshotTestPersistentActor {
  name: String,
  recovery: Recovery,
  handles_offers: bool,
  probe: ActorRef,
}

impl PersistentActorBehavior for LoadSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn recovery(&self) -> Recovery {
    self.recovery
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if let Some(payload) = text_of(&event) {
      self.probe.tell(Message::new(format!("{payload}-{}", ctx.last_sequence_nr())), ctx.self_ref());
    } else if self.handles_offers || !matches!(event, RecoveryEvent::SnapshotOffer(_)) {
      self.probe.tell(Message::new(event), ctx.self_ref());
    } else {
      ctx.unhandled();
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(Delete1(metadata)) = message.downcast_ref::<Delete1>() {
      ctx.delete_snapshot(metadata.sequence_nr);
    } else if let Some(DeleteN(criteria)) = message.downcast_ref::<DeleteN>() {
      ctx.delete_snapshots(*criteria);
    } else {
      self.probe.tell(message, ctx.self_ref());
    }
    Ok(())
  }
}

/// A system in which `name` has six events, and snapshots after the first, the second and the fourth
/// (`SnapshotSpec.scala:114-131`).
fn spec(name: &str, snapshots: &SnapshotDir) -> SnapshotSpec {
  let mut spec = SnapshotSpec::new(name, snapshots);
  let (persistence_id, probe) = (name.to_owned(), spec.test_ref());
  let persistent_actor = spec.start(move || SaveSnapshotTestPersistentActor {
    name: persistence_id.clone(),
    probe: probe.clone(),
    state: Vec::new(),
  });
  spec.tell(&persistent_actor, "a".to_owned());
  spec.tell(&persistent_actor, TakeSnapshot);
  spec.tell(&persistent_actor, "b".to_owned());
  spec.tell(&persistent_actor, TakeSnapshot);
  spec.tell(&persistent_actor, "c".to_owned());
  spec.tell(&persistent_actor, "d".to_owned());
  spec.tell(&persistent_actor, TakeSnapshot);
  spec.tell(&persistent_actor, "e".to_owned());
  spec.tell(&persistent_actor, "f".to_owned());
  let mut saved: Vec<u64> = (0..3).map(|_| spec.test_actor.expect_msg_type_within(EXPECT)).collect();
  saved.sort_unstable();
  assert_eq!(saved, [1, 2, 4]);
  // Pekko's spec does not wait for the last two events. A pool of threads may still write them here.
  spec.tell(&persistent_actor, GetState);
  spec.expect(list(&["a-1", "b-2", "c-3", "d-4", "e-5", "f-6"]));
  spec
}

fn load(spec: &mut SnapshotSpec, name: &str, recovery: Recovery, handles_offers: bool) -> ActorRef {
  let (name, probe) = (name.to_owned(), spec.test_ref());
  spec.start(move || LoadSnapshotTestPersistentActor {
    name: name.clone(),
    recovery,
    handles_offers,
    probe: probe.clone(),
  })
}

fn recovery(from_snapshot: SnapshotSelectionCriteria, to_sequence_nr: u64) -> Recovery {
  Recovery::Custom { from_snapshot, to_sequence_nr, replay_max: u64::MAX }
}

fn up_to(max_sequence_nr: u64) -> SnapshotSelectionCriteria {
  SnapshotSelectionCriteria::new(max_sequence_nr, u64::MAX, 0, 0)
}

/// Expects the offer of the state at `sequence_nr`, whose newest entry comes first.
fn expect_state(spec: &mut SnapshotSpec, name: &str, sequence_nr: u64, state: &[&str]) -> SnapshotMetadata {
  let offer = spec.expect_offer(name, sequence_nr);
  assert_eq!(state_of(&offer), list(state));
  assert!(offer.metadata.timestamp_millis > 0);
  offer.metadata
}

const STATE_AT_2: [&str; 2] = ["b-2", "a-1"];
const STATE_AT_4: [&str; 4] = ["d-4", "c-3", "b-2", "a-1"];

/// `SnapshotSpec.scala:134-146`
#[test]
fn recovers_state_starting_from_the_most_recent_snapshot() {
  let (name, snapshots) = ("snapshot-most-recent", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  load(&mut spec, name, Recovery::Default, true);
  expect_state(&mut spec, name, 4, &STATE_AT_4);
  spec.expect_text("e-5");
  spec.expect_text("f-6");
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:147-157`
#[test]
fn recovers_completely_if_the_snapshot_is_not_handled() {
  let (name, snapshots) = ("snapshot-not-handled", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  load(&mut spec, name, Recovery::Default, false);
  for event in ["a-1", "b-2", "c-3", "d-4", "e-5", "f-6"] {
    spec.expect_text(event);
  }
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:158-169`
#[test]
fn recovers_from_the_most_recent_snapshot_matching_an_upper_sequence_number_bound() {
  let (name, snapshots) = ("snapshot-upper-bound", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  load(&mut spec, name, recovery(SnapshotSelectionCriteria::LATEST, 3), true);
  expect_state(&mut spec, name, 2, &STATE_AT_2);
  spec.expect_text("c-3");
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:170-184`
#[test]
fn recovers_from_the_most_recent_snapshot_matching_an_upper_sequence_number_bound_without_further_replay() {
  let (name, snapshots) = ("snapshot-no-replay", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  let persistent_actor = load(&mut spec, name, recovery(SnapshotSelectionCriteria::LATEST, 4), true);
  spec.tell(&persistent_actor, "done".to_owned());
  expect_state(&mut spec, name, 4, &STATE_AT_4);
  spec.expect_recovery_completed();
  spec.expect_text("done");
  spec.stop();
}

/// `SnapshotSpec.scala:185-200`
#[test]
fn recovers_from_the_most_recent_snapshot_matching_criteria() {
  let (name, snapshots) = ("snapshot-criteria", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  load(&mut spec, name, recovery(up_to(2), UP_TO_ALL), true);
  expect_state(&mut spec, name, 2, &STATE_AT_2);
  for event in ["c-3", "d-4", "e-5", "f-6"] {
    spec.expect_text(event);
  }
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:201-213`
#[test]
fn recovers_from_the_most_recent_snapshot_matching_criteria_and_an_upper_sequence_number_bound() {
  let (name, snapshots) = ("snapshot-criteria-and-bound", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  load(&mut spec, name, recovery(up_to(2), 3), true);
  expect_state(&mut spec, name, 2, &STATE_AT_2);
  spec.expect_text("c-3");
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:214-222`
#[test]
fn recovers_from_scratch_if_snapshot_based_recovery_is_disabled() {
  let (name, snapshots) = ("snapshot-disabled", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  load(&mut spec, name, recovery(SnapshotSelectionCriteria::NONE, 3), true);
  for event in ["a-1", "b-2", "c-3"] {
    spec.expect_text(event);
  }
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:223-259`
#[test]
fn supports_single_snapshot_deletions() {
  let (name, snapshots) = ("snapshot-delete-one", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  let mut delete_probe = TestProbe::new(&mut spec.system);
  let recovery = recovery(SnapshotSelectionCriteria::LATEST, 4);
  let persistent_actor = load(&mut spec, name, recovery, true);
  assert!(spec.system.event_stream().subscribe(Some(delete_probe.ref_handle()), EventClass::of::<DeleteSnapshot>()));
  spec.tell(&persistent_actor, "done".to_owned());
  let metadata = expect_state(&mut spec, name, 4, &STATE_AT_4);
  spec.expect_recovery_completed();
  spec.expect_text("done");

  spec.tell(&persistent_actor, Delete1(metadata));
  delete_probe.expect_msg_type_within::<DeleteSnapshot>(EXPECT);
  let deleted = spec.test_actor.expect_msg_type_within::<DeleteSnapshotSuccess>(EXPECT).metadata;
  assert_eq!((deleted.persistence_id.as_str(), deleted.sequence_nr), (name, 4));

  load(&mut spec, name, recovery, true);
  expect_state(&mut spec, name, 2, &STATE_AT_2);
  spec.expect_text("c-3");
  spec.expect_text("d-4");
  spec.expect_recovery_completed();
  spec.stop();
}

/// `SnapshotSpec.scala:260-292`
#[test]
fn supports_bulk_snapshot_deletions() {
  let (name, snapshots) = ("snapshot-delete-many", SnapshotDir::new());
  let mut spec = spec(name, &snapshots);
  let mut delete_probe = TestProbe::new(&mut spec.system);
  let recovery = recovery(SnapshotSelectionCriteria::LATEST, 4);
  let persistent_actor = load(&mut spec, name, recovery, true);
  assert!(spec.system.event_stream().subscribe(Some(delete_probe.ref_handle()), EventClass::of::<DeleteSnapshots>()));

  spec.tell(&persistent_actor, DeleteN(up_to(4)));
  expect_state(&mut spec, name, 4, &STATE_AT_4);
  spec.expect_recovery_completed();
  delete_probe.expect_msg_type_within::<DeleteSnapshots>(EXPECT);
  let criteria = spec.test_actor.expect_msg_type_within::<DeleteSnapshotsSuccess>(EXPECT).criteria;
  assert_eq!(
    (criteria.max_sequence_nr, criteria.max_timestamp_millis, criteria.min_sequence_nr, criteria.min_timestamp_millis),
    (4, u64::MAX, 0, 0)
  );

  load(&mut spec, name, recovery, true);
  for event in ["a-1", "b-2", "c-3", "d-4"] {
    spec.expect_text(event);
  }
  spec.expect_recovery_completed();
  spec.stop();
}
