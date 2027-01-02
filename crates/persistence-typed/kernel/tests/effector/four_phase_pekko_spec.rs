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

//! Apache Pekko v2.0.0 `persistence-typed` 4-phase state-machine specifications:
//! `RecoveryPermitter`, `SnapshotAdapter`, `RetentionCriteria`, `Tagger`,
//! `onPersistFailure`, recovery/failure signals (`#2487`, `#2513`), and
//! recovery timeouts (`#2674`).

use std::{
  collections::VecDeque,
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  num::NonZeroU64,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_kernel::{
  classic::RecoveryTimedOutError,
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings},
  snapshot::{SnapshotStore, SnapshotStoreSettings},
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffector, EventSourcedEffectorConfig, SnapshotAdapter,
};
use fraktor_testkit_typed::ManualTime;

use crate::aggregate_fixture::{run_until_idle, test_kit_with_setup, Event, IdAdapter, State, TestKit};

const JOURNAL_ID: &str = "pekko.test.journal";
const SNAPSHOT_ID: &str = "pekko.test.snapshot";

#[derive(Clone, Copy, Debug)]
pub(super) enum OpReply {
  Ok,
  Fail,
  Reject,
}

#[derive(Default)]
struct GateSlot {
  reply: Option<OpReply>,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
pub(super) struct OpGate {
  hold: Arc<Mutex<bool>>,
  queue: Arc<Mutex<VecDeque<Arc<Mutex<GateSlot>>>>>,
}

impl OpGate {
  pub(super) fn set_hold(&self, hold: bool) {
    *self.hold.lock().expect("hold") = hold;
  }

  fn is_holding(&self) -> bool {
    *self.hold.lock().expect("hold")
  }

  pub(super) fn pending(&self) -> usize {
    self.queue.lock().expect("queue").len()
  }

  pub(super) fn release(&self, reply: OpReply) {
    let slot = self.queue.lock().expect("queue").pop_front().expect("a gated operation is waiting");
    let waker = {
      let mut slot = slot.lock().expect("slot");
      slot.reply = Some(reply);
      slot.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn gate<T: Send + 'static>(
    &self,
    finish: impl FnOnce(OpReply) -> T + Send + 'static,
  ) -> Pin<Box<dyn Future<Output = T> + Send>> {
    if !self.is_holding() {
      return Box::pin(ready(finish(OpReply::Ok)));
    }
    let slot = Arc::new(Mutex::new(GateSlot::default()));
    self.queue.lock().expect("queue").push_back(Arc::clone(&slot));
    Box::pin(async move {
      let reply = poll_fn(|cx| {
        let mut slot = slot.lock().expect("slot");
        match slot.reply.take() {
          | Some(reply) => Poll::Ready(reply),
          | None => {
            slot.waker = Some(cx.waker().clone());
            Poll::Pending
          },
        }
      })
      .await;
      finish(reply)
    })
  }
}

#[derive(Clone, Default)]
pub(super) struct MemJournal {
  pub(super) rows: Arc<Mutex<Vec<JournalRecord>>>,
  deleted_events_to: Arc<Mutex<Vec<u64>>>,
  pub(super) read_gate: OpGate,
  pub(super) write_gate: OpGate,
  pub(super) replay_gate: OpGate,
  pub(super) event_gate: OpGate,
}

impl MemJournal {
  fn rows(&self) -> Vec<JournalRecord> {
    self.rows.lock().expect("rows").clone()
  }

  fn deleted_to(&self) -> Vec<u64> {
    self.deleted_events_to.lock().expect("deleted").clone()
  }
}

impl JournalPort for MemJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Pin<Box<dyn Future<Output = Result<u64, JournalError>> + Send>>;
  type ReplayFuture<'a> = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send>>;
  type WriteFuture<'a> = Pin<Box<dyn Future<Output = WriteResult> + Send>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let rows = Arc::clone(&self.rows);
    self.write_gate.gate(move |reply| match reply {
      | OpReply::Ok => {
        let results = batches
          .into_iter()
          .map(|batch| {
            rows.lock().expect("rows").extend(batch.into_records());
            Ok(())
          })
          .collect();
        Ok(results)
      },
      | OpReply::Reject => Ok(vec![Err(JournalError::Rejected("rejected".into()))]),
      | OpReply::Fail => Err(JournalError::IoFailure("write failed".into())),
    })
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let matching: Vec<_> = self
      .rows()
      .into_iter()
      .filter(|r| {
        r.persistence_id.as_ref() == persistence_id && (from_sequence_nr..=to_sequence_nr).contains(&r.sequence_nr)
      })
      .take(max as usize)
      .collect();
    if self.event_gate.is_holding() {
      let gate = self.event_gate.clone();
      let mut deliver = recovery_callback;
      return Box::pin(async move {
        for row in matching {
          gate.gate(|_| ()).await;
          deliver(row)?;
        }
        gate.gate(|_| ()).await;
        Ok(())
      });
    }
    self.replay_gate.gate(move |reply| match reply {
      | OpReply::Ok => matching.into_iter().try_for_each(recovery_callback),
      | OpReply::Fail | OpReply::Reject => Err(JournalError::IoFailure("replay failed".into())),
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.deleted_events_to.lock().expect("deleted").push(to_sequence_nr);
    self
      .rows
      .lock()
      .expect("rows")
      .retain(|r| r.persistence_id.as_ref() != persistence_id || r.sequence_nr > to_sequence_nr);
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    let rows = Arc::clone(&self.rows);
    let pid = persistence_id.to_owned();
    self.read_gate.gate(move |reply| match reply {
      | OpReply::Ok => {
        let highest =
          rows.lock().expect("rows").iter().filter(|r| r.persistence_id.as_ref() == pid).map(|r| r.sequence_nr).max();
        Ok(highest.unwrap_or(0))
      },
      | OpReply::Fail | OpReply::Reject => Err(JournalError::IoFailure("highest seq read failed".into())),
    })
  }
}

#[derive(Clone, Default)]
pub(super) struct MemSnapshotStore {
  pub(super) snapshots: Arc<Mutex<Vec<SnapshotRecord>>>,
  deleted_criteria: Arc<Mutex<Vec<SnapshotSelection>>>,
  pub(super) load_gate: OpGate,
  pub(super) save_gate: OpGate,
  delete_gate: OpGate,
}

impl MemSnapshotStore {
  pub(super) fn snapshots(&self) -> Vec<SnapshotRecord> {
    self.snapshots.lock().expect("snaps").clone()
  }

  fn deleted_criteria(&self) -> Vec<SnapshotSelection> {
    self.deleted_criteria.lock().expect("deleted criteria").clone()
  }
}

impl SnapshotStorePort for MemSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send>>;
  type LoadFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<SnapshotRecord>, SnapshotError>> + Send>>;
  type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let snaps = Arc::clone(&self.snapshots);
    let pid = persistence_id.to_owned();
    self.load_gate.gate(move |reply| match reply {
      | OpReply::Ok => {
        let found = snaps
          .lock()
          .expect("snaps")
          .iter()
          .filter(|s| {
            s.persistence_id == pid
              && s.sequence_nr >= criteria.min_sequence_nr
              && s.sequence_nr <= criteria.max_sequence_nr
              && s.timestamp_millis >= criteria.min_timestamp_millis
              && s.timestamp_millis <= criteria.max_timestamp_millis
          })
          .max_by_key(|s| s.sequence_nr)
          .cloned();
        Ok(found)
      },
      | OpReply::Fail | OpReply::Reject => Err(SnapshotError::IoFailure("snapshot load failed".into())),
    })
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let snaps = Arc::clone(&self.snapshots);
    self.save_gate.gate(move |reply| match reply {
      | OpReply::Ok => {
        let mut guard = snaps.lock().expect("snaps");
        guard.retain(|s| !(s.persistence_id == snapshot.persistence_id && s.sequence_nr == snapshot.sequence_nr));
        guard.push(snapshot);
        Ok(())
      },
      | OpReply::Fail | OpReply::Reject => Err(SnapshotError::IoFailure("snapshot save failed".into())),
    })
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    self.snapshots.lock().expect("snaps").retain(|s| {
      !(s.persistence_id == persistence_id
        && s.sequence_nr == sequence_nr
        && timestamp_millis.is_none_or(|ts| s.timestamp_millis == ts))
    });
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let snaps = Arc::clone(&self.snapshots);
    let recorded = Arc::clone(&self.deleted_criteria);
    let pid = persistence_id.to_owned();
    self.delete_gate.gate(move |reply| match reply {
      | OpReply::Ok => {
        recorded.lock().expect("deleted criteria").push(criteria);
        snaps.lock().expect("snaps").retain(|s| {
          !(s.persistence_id == pid
            && s.sequence_nr >= criteria.min_sequence_nr
            && s.sequence_nr <= criteria.max_sequence_nr)
        });
        Ok(())
      },
      | OpReply::Fail | OpReply::Reject => Err(SnapshotError::IoFailure("snapshot delete failed".into())),
    })
  }
}

pub(super) struct CsvStateAdapter;

impl SnapshotAdapter<State> for CsvStateAdapter {
  fn adapt_to_journal(&self, state: &State) -> Message {
    let csv = state.0.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
    Message::new(format!("v1:{csv}"))
  }

  fn adapt_from_journal(&self, from: &Message) -> Result<State, ActorError> {
    let text = from.downcast_ref::<String>().ok_or_else(|| ActorError::message("snapshot is not String"))?;
    let body = text.strip_prefix("v1:").ok_or_else(|| ActorError::message("missing v1 prefix"))?;
    if body.is_empty() {
      return Ok(State(Vec::new(), PhantomData));
    }
    let nums = body
      .split(',')
      .map(|part| part.parse::<u64>().map_err(|_| ActorError::message("bad number")))
      .collect::<Result<Vec<_>, _>>()?;
    Ok(State(nums, PhantomData))
  }
}

#[derive(Clone, Debug)]
pub(super) enum Cmd {
  Add(u64),
  Read(Arc<Mutex<Vec<u64>>>),
  SeqNr(Arc<Mutex<u64>>),
}

pub(super) fn build_kit(
  name: &str,
  journal: &MemJournal,
  snapshot_store: &MemSnapshotStore,
  journal_settings: JournalSettings,
  snapshot_settings: SnapshotStoreSettings,
  max_concurrent_recoveries: usize,
  manual_time: bool,
) -> TestKit {
  let j = journal.clone();
  let s = snapshot_store.clone();
  let journal_plugin = PluginSettings::new(move |_, _| {
    let j = j.clone();
    Ok(AsyncWriteJournal::props(move || j.clone()))
  })
  .with_journal(journal_settings);
  let snapshot_plugin = PluginSettings::new(move |_, _| {
    let s = s.clone();
    Ok(SnapshotStore::props(move || s.clone()))
  })
  .with_snapshot_store(snapshot_settings);
  let persistence = PersistenceSetup::new()
    .with_plugin(JOURNAL_ID, journal_plugin)
    .with_default_journal(JOURNAL_ID)
    .with_plugin(SNAPSHOT_ID, snapshot_plugin)
    .with_default_snapshot_store(SNAPSHOT_ID)
    .with_max_concurrent_recoveries(max_concurrent_recoveries);
  let setup = if manual_time { ManualTime::config() } else { ActorSystemSetup::empty() };
  test_kit_with_setup(name, setup.with_setup(persistence))
}

pub(super) fn base_config(pid: &str) -> EventSourcedEffectorConfig<State, Event> {
  EventSourcedEffectorConfig::new(
    pid,
    || State(Vec::new(), PhantomData),
    |mut state: State, event: &Event| {
      state.0.push(event.0);
      state
    },
    IdAdapter,
  )
  .with_snapshot_adapter(CsvStateAdapter)
}

pub(super) fn simple_behavior(
  config: EventSourcedEffectorConfig<State, Event>,
  log: Arc<Mutex<Vec<String>>>,
) -> Behavior<Cmd> {
  EventSourcedEffector::behavior(config, move |_, state: &State, effector| {
    log.lock().expect("log").push(format!("recovered:{:?}", state.0));
    let log = Arc::clone(&log);
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Cmd>, cmd: Cmd| match cmd {
      | Cmd::Add(v) => {
        let log = Arc::clone(&log);
        effector.persist_event(ctx, Event(v, PhantomData), move |_, ev| {
          log.lock().expect("log").push(format!("persisted:{}", ev.0));
          Ok(Behaviors::same())
        })
      },
      | Cmd::Read(out) => {
        *out.lock().expect("out") = effector.with_state(|s| s.0.clone())?;
        Ok(Behaviors::same())
      },
      | Cmd::SeqNr(out) => {
        *out.lock().expect("out") = effector.last_sequence_nr();
        Ok(Behaviors::same())
      },
    }))
  })
}

pub(super) fn seed_events(kit: &TestKit, pid: &str, values: &[u64]) {
  let cfg = base_config(pid).with_recovery(Recovery::None);
  let seeder = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(kit);
  for &v in values {
    seeder.tell(Cmd::Add(v));
  }
  run_until_idle(kit);
  kit.stop(&seeder);
  run_until_idle(kit);
}

/// `ManyRecoveriesSpec.scala`: `max_concurrent_recoveries = 1` queues a second entity until the
/// first completes recovery.
#[test]
fn should_limit_concurrent_recoveries_via_shared_recovery_permitter() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.read_gate.set_hold(true);
  let kit = build_kit("PermitLimit", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  let (log_a, log_b) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
  let _a = kit.spawn(simple_behavior(base_config("entity-a"), Arc::clone(&log_a)));
  let _b = kit.spawn(simple_behavior(base_config("entity-b"), Arc::clone(&log_b)));
  run_until_idle(&kit);

  assert_eq!(journal.read_gate.pending(), 1, "only one entity may recover while permit limit is 1");
  assert!(log_a.lock().expect("a").is_empty());
  assert!(log_b.lock().expect("b").is_empty());

  journal.read_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*log_a.lock().expect("a"), ["recovered:[]"]);
  assert_eq!(journal.read_gate.pending(), 1, "second entity acquires permit after first finishes");

  journal.read_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*log_b.lock().expect("b"), ["recovered:[]"]);
}

/// `EventSourcedSnapshotAdapterSpec.scala` & `SnapshotRecoveryWithEmptyJournalSpec.scala`.
#[test]
fn should_adapt_state_and_recover_from_snapshot_with_empty_journal() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("SnapAdapter", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  let log = Arc::new(Mutex::new(Vec::new()));
  let cfg = base_config("snap-entity").with_snapshot_when(|_, _, seq| seq == 2);
  let a = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);
  a.tell(Cmd::Add(10));
  a.tell(Cmd::Add(20));
  run_until_idle(&kit);
  assert_eq!(snaps.snapshots().len(), 1);
  assert_eq!(snaps.snapshots()[0].sequence_nr, 2);

  // Empty the journal completely (simulating deleted events) and recover a new incarnation.
  journal.rows.lock().expect("rows").clear();
  let log2 = Arc::new(Mutex::new(Vec::new()));
  let b = kit.spawn(simple_behavior(base_config("snap-entity"), Arc::clone(&log2)));
  run_until_idle(&kit);
  assert_eq!(*log2.lock().expect("log2"), ["recovered:[10, 20]"]);

  let seq = Arc::new(Mutex::new(0));
  b.tell(Cmd::SeqNr(Arc::clone(&seq)));
  b.tell(Cmd::Add(30));
  run_until_idle(&kit);
  assert_eq!(*seq.lock().expect("seq"), 2);
  assert_eq!(journal.rows().last().expect("new event").sequence_nr, 3);
}

/// `ReplayingSnapshot.scala:102-116` & `BehaviorSetup.scala:88-96`.
#[test]
fn should_handle_optional_snapshot_fallback_and_reject_delete_events_combination() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let snap_settings = SnapshotStoreSettings::new().with_snapshot_is_optional(true);
  let kit = build_kit("OptSnap", &journal, &snaps, JournalSettings::new(), snap_settings, 10, false);
  seed_events(&kit, "opt-entity", &[77]);
  snaps.load_gate.set_hold(true);

  // 1. Optional snapshot load failure falls back to event replay.
  let log = Arc::new(Mutex::new(Vec::new()));
  let _a = kit.spawn(simple_behavior(base_config("opt-entity"), Arc::clone(&log)));
  run_until_idle(&kit);
  snaps.load_gate.release(OpReply::Fail);
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[77]"]);

  // 2. snapshot-is-optional + delete_events_on_snapshot is rejected at startup.
  let invalid_cfg = base_config("invalid-entity")
    .with_retention(RetentionCriteria::snapshot_every(2, 1, true).expect("valid retention"));
  let invalid_behavior = simple_behavior(invalid_cfg, Arc::new(Mutex::new(Vec::new())));
  let ends = Arc::new(Mutex::new(Vec::new()));
  let ends_ref = Arc::clone(&ends);
  let _parent = kit.spawn::<()>(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let child = ctx.spawn_anonymous(invalid_behavior.clone());
    ctx.watch(&child);
    let ends_ref = Arc::clone(&ends_ref);
    Behaviors::receive_signal(move |_, signal: &Signal| {
      if let Signal::ChildFailed(failed) = signal {
        ends_ref.lock().expect("ends").push(failed.cause().message().unwrap_or("").to_owned());
      }
      Behaviors::same()
    })
  }));
  run_until_idle(&kit);
  let failures = ends.lock().expect("ends");
  assert_eq!(failures.len(), 1);
  assert!(failures[0].contains("snapshot-is-optional=true"), "{}", failures[0]);
}

/// `EventSourcedBehaviorRetentionSpec.scala` & `EventSourcedBehaviorRetentionOnlyOneSnapshotSpec.scala`.
#[test]
fn should_run_retention_and_respect_only_one_snapshot_and_skip_overlapping() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("Retention", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let cfg = base_config("ret-entity")
    .with_retention(RetentionCriteria::snapshot_every(2, 1, true).expect("valid"))
    .with_signal_handler(move |_, sig| {
      if let EffectorSignal::Persistence(es) = sig {
        let label = match es {
          | EventSourcedSignal::SnapshotCompleted(m) => format!("snap:{}", m.sequence_nr),
          | EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr } => format!("del-ev:{to_sequence_nr}"),
          | EventSourcedSignal::DeleteSnapshotsCompleted(_) => "del-snap".to_owned(),
          | EventSourcedSignal::RecoveryCompleted => "recovered".to_owned(),
          | _ => "other".to_owned(),
        };
        sigs.lock().expect("sigs").push(label);
      }
      Ok(true)
    });
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  for v in 1..=6 {
    actor.tell(Cmd::Add(v));
  }
  run_until_idle(&kit);

  assert_eq!(journal.deleted_to(), [2, 4]);
  assert_eq!(snaps.deleted_criteria().len(), 2);
  let recorded = signals.lock().expect("sigs").clone();
  assert!(recorded.contains(&"snap:2".to_owned()), "{recorded:?}");
  assert!(recorded.contains(&"snap:4".to_owned()), "{recorded:?}");
  assert!(recorded.contains(&"del-ev:2".to_owned()), "{recorded:?}");
  assert!(recorded.contains(&"del-ev:4".to_owned()), "{recorded:?}");
  assert!(recorded.contains(&"del-snap".to_owned()), "{recorded:?}");

  // Overlapping retention is skipped while previous retention deletion is still in flight.
  snaps.delete_gate.set_hold(true);
  actor.tell(Cmd::Add(7));
  actor.tell(Cmd::Add(8)); // triggers snap:8 + del-ev:6 + held del-snap
  run_until_idle(&kit);
  assert_eq!(snaps.delete_gate.pending(), 1);
  actor.tell(Cmd::Add(9));
  actor.tell(Cmd::Add(10)); // skipped because retention_in_progress == true
  run_until_idle(&kit);
  assert!(
    !snaps.snapshots().iter().any(|s| s.sequence_nr == 10),
    "overlapping retention must be skipped: {:?}",
    snaps.snapshots()
  );
  snaps.delete_gate.release(OpReply::Ok);
  run_until_idle(&kit);
}

/// `#2495` (`ReplayingEvents.scala:192-211`): snapshot after recovery when `events_replayed >=
/// number_of_events`, without triggering event or snapshot deletions.
#[test]
fn should_snapshot_after_recovery_without_deletions_when_threshold_reached() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("PostRecSnap", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  seed_events(&kit, "post-rec", &[10, 20, 30]);
  let cfg = base_config("post-rec").with_retention(RetentionCriteria::snapshot_every(2, 1, true).expect("valid"));
  let log = Arc::new(Mutex::new(Vec::new()));
  let _actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);

  assert_eq!(*log.lock().expect("log"), ["recovered:[10, 20, 30]"]);
  assert_eq!(snaps.snapshots().len(), 1, "post-recovery snapshot must be saved");
  assert_eq!(snaps.snapshots()[0].sequence_nr, 3);
  assert!(journal.deleted_to().is_empty(), "post-recovery snapshot must NOT delete events");
  assert!(snaps.deleted_criteria().is_empty(), "post-recovery snapshot must NOT delete snapshots");
}

/// `Running.scala:679`: `with_tagger_for_state` sees the post-event state.
#[test]
fn should_tag_events_with_post_event_state() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("Tagger", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  let cfg = base_config("tagged")
    .with_tagger_for_state(|state, event| vec![format!("len={}", state.0.len()), format!("ev={}", event.0)]);
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  actor.tell(Cmd::Add(5));
  actor.tell(Cmd::Add(9));
  run_until_idle(&kit);

  let rows = journal.rows();
  assert_eq!(rows[0].tags, ["len=1", "ev=5"]);
  assert_eq!(rows[1].tags, ["len=2", "ev=9"]);
}

/// `EventSourcedBehaviorFailureSpec.scala` & `EventSourcedBehaviorImpl.scala:145-146,253`:
/// `onPersistFailure` preserves stashed commands across backoff restart and does not catch
/// `EventRejectedError`.
#[test]
fn should_preserve_stash_on_persist_failure_backoff_and_stop_on_rejection() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.write_gate.set_hold(true);
  let kit = build_kit("BackoffStash", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, true);
  let time = ManualTime::from_system(kit.system());
  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let cfg = base_config("backoff-entity")
    .with_stash_capacity(NonZeroU64::new(8).expect("non-zero"))
    .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(
      Duration::from_secs(1),
      Duration::from_secs(1),
      0.0,
    ))
    .with_signal_handler(move |_, sig| {
      if let EffectorSignal::Persistence(es) = sig {
        match es {
          | EventSourcedSignal::JournalPersistFailed(_) => sigs.lock().expect("sigs").push("persist-failed"),
          | EventSourcedSignal::JournalPersistRejected(_) => sigs.lock().expect("sigs").push("persist-rejected"),
          | _ => {},
        }
      }
      Ok(true)
    });
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);

  let read_out = Arc::new(Mutex::new(vec![999]));
  actor.tell(Cmd::Add(1));
  actor.tell(Cmd::Read(Arc::clone(&read_out))); // stashed while Add(1) is persisting
  run_until_idle(&kit);
  journal.write_gate.release(OpReply::Fail);
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["persist-failed"]);

  // Advance ManualTime past backoff; restarted actor recovers and drains stashed Cmd::Read!
  time.time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  assert_eq!(*read_out.lock().expect("out"), Vec::<u64>::new(), "stashed Read must run after backoff restart");

  // Rejection raises EventRejectedError which is NOT caught by on_persist_failure.
  actor.tell(Cmd::Add(2));
  run_until_idle(&kit);
  journal.write_gate.release(OpReply::Reject);
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["persist-failed", "persist-rejected"]);
  time.time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  let classic = actor.to_classic().expect("classic");
  assert!(kit.system().classic().is_actor_terminated(&classic), "rejected write must stop actor");
}

/// `#2513` (`ReplayingEvents.scala:122-129`, `EventSourcedBehaviorRecoverySignalSpec.scala`):
/// signals are delivered immediately during recovery; unhandled `Terminated` triggers immediate
/// death pact and returns the recovery permit.
#[test]
fn should_deliver_signals_immediately_during_recovery_and_death_pact_on_unhandled_terminated() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.read_gate.set_hold(true);
  let kit = build_kit("RecSignals", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  let watched = kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped()));
  let watched_for_setup = watched.clone();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let seen_ref = Arc::clone(&seen);
  let inner = simple_behavior(
    base_config("sig-entity").with_signal_handler(move |_, sig| {
      if let EffectorSignal::Actor(Signal::Terminated(_)) = sig {
        seen_ref.lock().expect("seen").push("terminated-during-recovery");
        return Ok(false); // leave unhandled -> immediate DeathPactException!
      }
      Ok(true)
    }),
    Arc::new(Mutex::new(Vec::new())),
  );
  let behavior = Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
    ctx.watch(&watched_for_setup);
    inner.clone()
  });
  let actor = kit.spawn(behavior);
  run_until_idle(&kit);

  // Actor holds the single recovery permit while blocked in read_highest_sequence_nr.
  let second_log = Arc::new(Mutex::new(Vec::new()));
  let _second = kit.spawn(simple_behavior(base_config("second-entity"), Arc::clone(&second_log)));
  run_until_idle(&kit);
  assert_eq!(journal.read_gate.pending(), 1);

  // Stop watched actor while first entity is mid-recovery -> immediate Terminated + DeathPactException!
  watched.tell(());
  run_until_idle(&kit);
  assert_eq!(*seen.lock().expect("seen"), ["terminated-during-recovery"]);
  let classic = actor.to_classic().expect("classic");
  assert!(kit.system().classic().is_actor_terminated(&classic));

  // Permit was returned immediately so second entity starts recovery!
  assert_eq!(journal.read_gate.pending(), 2);
  journal.read_gate.release(OpReply::Ok); // stale call from stopped first actor
  journal.read_gate.release(OpReply::Ok); // second actor's read
  run_until_idle(&kit);
  assert_eq!(*second_log.lock().expect("second"), ["recovered:[]"]);
}

/// `#2674` (`EventSourcedBehaviorRecoveryTimeoutSpec.scala`): recovery times out when snapshot
/// loading or event replay exceeds `recovery-event-timeout`, emitting `RecoveryFailed`.
#[test]
fn should_timeout_stalled_snapshot_load_and_event_replay() {
  let timeout = Duration::from_secs(2);
  let cases = [
    // `ReplayingSnapshot.scala:139-140`.
    (true, RecoveryTimedOutError::Snapshot { timeout }, "Recovery timed out, didn't get snapshot within 2s"),
    // `ReplayingEvents.scala:244-246`.
    (
      false,
      RecoveryTimedOutError::Replay { timeout, highest_sequence_nr: 0 },
      "Replay timed out, didn't get event within [2s], highest sequence number seen [0]",
    ),
  ];
  for (stall_snapshot, expected, text) in cases {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    if stall_snapshot {
      snaps.load_gate.set_hold(true);
    } else {
      journal.read_gate.set_hold(true);
    }
    let j_settings = JournalSettings::new().with_recovery_event_timeout(timeout);
    let kit = build_kit("RecTimeout", &journal, &snaps, j_settings, SnapshotStoreSettings::new(), 10, true);
    let time = ManualTime::from_system(kit.system());
    let failures = Arc::new(Mutex::new(Vec::new()));
    let f_ref = Arc::clone(&failures);
    let cfg = base_config("timeout-entity").with_signal_handler(move |_, sig| {
      if let EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) = sig {
        f_ref.lock().expect("failed").push(cause.clone());
      }
      Ok(true)
    });
    let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
    run_until_idle(&kit);
    assert!(failures.lock().expect("failed").is_empty());

    time.time_passes(Duration::from_secs(3));
    run_until_idle(&kit);
    let causes = failures.lock().expect("failed");
    let [cause] = causes.as_slice() else { panic!("stall_snapshot={stall_snapshot}: {causes:?}") };
    assert_eq!(cause.downcast_ref::<RecoveryTimedOutError>(), Some(&expected));
    assert_eq!(cause.to_string(), text);
    assert!(FailureCause::from(cause.clone()).leaves_out_stack_trace(), "stall_snapshot={stall_snapshot}");
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic));
  }
}

/// `Recovery::Disabled` skips snapshot loading and event replay completely, and `with_tagger`
/// applies stateless tags.
#[test]
fn should_skip_recovery_when_disabled_and_support_stateless_tagger() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("RecDisabled", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  seed_events(&kit, "disabled-rec", &[99]);
  let cfg = base_config("disabled-rec").with_recovery(Recovery::None).with_tagger(|ev| vec![format!("t:{}", ev.0)]);
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[]"]);
  actor.tell(Cmd::Add(5));
  run_until_idle(&kit);
  assert_eq!(journal.rows().last().expect("row").tags, ["t:5"]);
}

/// `EventSourcedBehaviorRetentionOnlyOneSnapshotSpec.scala`: `only_one_snapshot = true` deletes
/// all events up to the snapshot sequence number and skips snapshot deletion calls.
#[test]
fn should_delete_events_up_to_snapshot_when_only_one_snapshot_is_enabled() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let snap_settings = SnapshotStoreSettings::new().with_only_one_snapshot(true);
  let kit = build_kit("OnlyOneSnap", &journal, &snaps, JournalSettings::new(), snap_settings, 10, false);
  let cfg = base_config("one-snap").with_retention(RetentionCriteria::snapshot_every(2, 2, true).expect("valid"));
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  for v in 1..=4 {
    actor.tell(Cmd::Add(v));
  }
  run_until_idle(&kit);
  assert_eq!(journal.deleted_to(), [2, 4]);
  assert!(snaps.deleted_criteria().is_empty(), "only_one_snapshot delegates snapshot cleanup to store");
}

/// `EventSourcedBehaviorSignalSpec.scala`: a failure from `RecoveryCompleted` fails recovery and
/// emits `RecoveryFailed`.
#[test]
fn should_fail_recovery_when_recovery_completed_handler_fails() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("RecCompFail", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let seen_ref = Arc::clone(&seen);
  let cfg = base_config("rc-fail").with_signal_handler(move |_, sig| match sig {
    | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
      seen_ref.lock().expect("seen").push("completed");
      Err(ActorError::message("recovery completed rejected"))
    },
    | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => {
      seen_ref.lock().expect("seen").push("failed");
      Ok(true)
    },
    | _ => Ok(true),
  });
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  assert_eq!(*seen.lock().expect("seen"), ["completed", "failed"]);
  let classic = actor.to_classic().expect("classic");
  assert!(kit.system().classic().is_actor_terminated(&classic));
}
