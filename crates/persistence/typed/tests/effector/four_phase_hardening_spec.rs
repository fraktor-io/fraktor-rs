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

//! Real-path regression tests for PR #2899 hardening fixes (unexpected recovery permit return,
//! persist panic state safety, bare replay rejection, snapshot clock timestamp, snapshot signal
//! failure continuation/stash drain, filtered replay progress, and snapshot incarnation correlation).

use std::{
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed::{
  adapter::typed::TypedActorRefOps,
  behavior::{Behaviors, SupervisorStrategy},
};
use fraktor_persistence_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{protocol::ReplayResponse, AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  permitter::RequestRecoveryPermit,
  replay::ReplayFilterMode,
  snapshot::{
    protocol::{SaveSnapshotSuccess, SnapshotMetadata as KernelSnapshotMetadata},
    SnapshotStore, SnapshotStoreSettings,
  },
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_persistence_typed::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventAdapter, EventSourcedEffectorConfig,
};
use fraktor_testkit_typed::ManualTime;

use crate::{
  aggregate_fixture::{run_until_idle, test_kit_with_setup, Event, IdAdapter, State},
  four_phase_pekko_spec::{
    base_config, build_kit, seed_events, simple_behavior, Cmd, CsvStateAdapter, MemJournal, MemSnapshotStore, OpReply,
  },
};

/// Regression #1: an unexpected `RecoveryPermitGranted` arriving after Phase 1 must be returned
/// to `/system/recoveryPermitter` so recovery slots never leak.
#[test]
fn should_return_unexpected_recovery_permit_granted_without_leaking_slots() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("PermitReturn", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  let log_a = Arc::new(Mutex::new(Vec::new()));
  let actor_a = kit.spawn(simple_behavior(base_config("permit-a"), Arc::clone(&log_a)));
  run_until_idle(&kit);
  assert_eq!(*log_a.lock().expect("log_a"), ["recovered:[]"]);

  // Request a second permit on behalf of `actor_a` while it is already `Running`.
  // `RecoveryPermitter` grants the single slot (`used_permits = 1`) and sends
  // `RecoveryPermitGranted` to `actor_a`, which must immediately return it.
  let persistence = Persistence::get(&kit.system().classic().downgrade()).expect("persistence");
  let actor_a_classic = actor_a.to_classic().expect("classic");
  persistence.recovery_permitter().tell(RequestRecoveryPermit, actor_a_classic);
  run_until_idle(&kit);

  // If the unexpected grant leaked, `actor_b` would stay stuck in `RequestingRecoveryPermit`.
  let log_b = Arc::new(Mutex::new(Vec::new()));
  let _actor_b = kit.spawn(simple_behavior(base_config("permit-b"), Arc::clone(&log_b)));
  run_until_idle(&kit);
  assert_eq!(*log_b.lock().expect("log_b"), ["recovered:[]"]);
}

/// Regression #2: a panic in a persist callback (tagger/adapter) must restore `S` so a resuming
/// supervisor keeps valid state, and an `apply_event` panic that consumes `S` must fail the cell
/// rather than leaving `HandlingCommands` with an empty state slot.
#[test]
fn should_preserve_or_fail_state_cleanly_on_persist_callback_panic() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("PersistPanic", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);

  // Case A: tagger panics -> StateBorrow restores state under SupervisorStrategy::resume().
  let cfg_tagger = base_config("panic-tagger").with_tagger(|ev: &Event| {
    assert!(ev.0 != 99, "tagger boom");
    vec!["ok".to_owned()]
  });
  let supervised_tagger = Behaviors::supervise(simple_behavior(cfg_tagger, Arc::new(Mutex::new(Vec::new()))))
    .on_failure_any(SupervisorStrategy::resume());
  let actor_a = kit.spawn(supervised_tagger);
  run_until_idle(&kit);
  actor_a.tell(Cmd::Add(1));
  run_until_idle(&kit);
  actor_a.tell(Cmd::Add(99));
  run_until_idle(&kit);
  let out = Arc::new(Mutex::new(Vec::new()));
  actor_a.tell(Cmd::Read(Arc::clone(&out)));
  run_until_idle(&kit);
  assert!(!out.lock().expect("out").is_empty(), "state must remain accessible after tagger panic");

  // Case B: apply_event panics (consuming non-Clone S) -> cell transitions to Stopped instead of
  // remaining in HandlingCommands with an empty state slot.
  let cfg_apply = EventSourcedEffectorConfig::new(
    "panic-apply",
    || State(Vec::new(), PhantomData),
    |mut state: State, event: &Event| {
      assert!(event.0 != 77, "apply_event boom");
      state.0.push(event.0);
      state
    },
    IdAdapter,
  )
  .with_snapshot_adapter(CsvStateAdapter);
  let supervised_apply = Behaviors::supervise(simple_behavior(cfg_apply, Arc::new(Mutex::new(Vec::new()))))
    .on_failure_any(SupervisorStrategy::resume());
  let actor_b = kit.spawn(supervised_apply);
  run_until_idle(&kit);
  actor_b.tell(Cmd::Add(77));
  run_until_idle(&kit);
  let out_b = Arc::new(Mutex::new(Vec::new()));
  actor_b.tell(Cmd::Read(Arc::clone(&out_b)));
  run_until_idle(&kit);
  assert!(out_b.lock().expect("out_b").is_empty(), "cell failed cleanly once S was consumed by apply_event panic");
}

/// Regression #3: bare `ReplayResponse` messages lack `actor_instance_id` and must be ignored
/// while waiting for incarnation-correlated `ReplayBatchResponse` messages.
#[test]
fn should_ignore_bare_replay_response_without_actor_instance_id() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("BareReplay", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
  seed_events(&kit, "bare-replay", &[10, 20]);

  journal.replay_gate.set_hold(true);
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor = kit.spawn(simple_behavior(base_config("bare-replay"), Arc::clone(&log)));
  run_until_idle(&kit);
  assert_eq!(journal.replay_gate.pending(), 1);

  // Inject a bare `ReplayResponse::RecoverySuccess` directly to the persistent actor.
  let classic = actor.to_classic().expect("classic");
  classic.tell(ReplayResponse::RecoverySuccess { highest_sequence_nr: 99 }, classic.no_sender());
  run_until_idle(&kit);
  assert!(log.lock().expect("log").is_empty(), "bare ReplayResponse must not complete recovery");

  // Release the real batched replay and verify recovery finishes with the actual events.
  journal.replay_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[10, 20]"]);
}

/// Regression #4: `save_snapshot` must use the configured clock for snapshot timestamps.
#[test]
fn should_stamp_saved_snapshots_with_configured_clock() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("SnapClock", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
  let observed_ts = Arc::new(Mutex::new(Vec::new()));
  let observed_ref = Arc::clone(&observed_ts);
  let cfg = base_config("snap-clock")
    .with_clock(|| 1_700_000_123_456)
    .with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"))
    .with_signal_handler(move |_, sig| {
      if let EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(meta)) = sig {
        observed_ref.lock().expect("ts").push(meta.timestamp_millis);
      }
      Ok(true)
    });
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  actor.tell(Cmd::Add(5));
  run_until_idle(&kit);

  let stored = snaps.snapshots();
  assert_eq!(stored.len(), 1);
  assert_eq!(stored[0].timestamp_millis, 1_700_000_123_456);
  assert_eq!(*observed_ts.lock().expect("ts"), [1_700_000_123_456]);
}

/// Regression #5: if `SnapshotCompleted` or `SnapshotFailed` signal handler fails under a
/// resuming supervisor, the post-persist continuation and internal stash drain must still execute.
#[test]
fn should_run_continuation_and_drain_stash_when_snapshot_signal_handler_fails() {
  for reply in [OpReply::Ok, OpReply::Fail] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("SnapSigFail", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
    let cfg = base_config("snap-sig-fail")
      .with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"))
      .with_signal_handler(|_, sig| match sig {
        | EffectorSignal::Persistence(
          EventSourcedSignal::SnapshotCompleted(_) | EventSourcedSignal::SnapshotFailed { .. },
        ) => Err(ActorError::message("snapshot signal handler failed")),
        | _ => Ok(true),
      });
    let log = Arc::new(Mutex::new(Vec::new()));
    let supervised =
      Behaviors::supervise(simple_behavior(cfg, Arc::clone(&log))).on_failure_any(SupervisorStrategy::resume());
    let actor = kit.spawn(supervised);
    run_until_idle(&kit);

    snaps.save_gate.set_hold(true);
    actor.tell(Cmd::Add(42));
    let stashed_read = Arc::new(Mutex::new(Vec::new()));
    actor.tell(Cmd::Read(Arc::clone(&stashed_read)));
    run_until_idle(&kit);
    assert_eq!(snaps.save_gate.pending(), 1);
    assert!(stashed_read.lock().expect("read").is_empty(), "Read is stashed during snapshot save");

    snaps.save_gate.release(reply);
    run_until_idle(&kit);
    assert!(
      log.lock().expect("log").iter().any(|entry| entry == "persisted:42"),
      "post-persist continuation must still run for reply {reply:?}"
    );
    assert_eq!(*stashed_read.lock().expect("read"), [42], "stashed command must be drained for reply {reply:?}");
  }
}

/// Filtering adapter that drops event `1` (returns empty `Vec`) and keeps all other events.
struct DropOneAdapter;

impl EventAdapter<Event> for DropOneAdapter {
  fn adapt_to_journal(&self, event: &Event) -> Message {
    IdAdapter.adapt_to_journal(event)
  }

  fn manifest(&self, event: &Event) -> String {
    IdAdapter.manifest(event)
  }

  fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<Event>, ActorError> {
    let events = IdAdapter.adapt_from_journal(payload, manifest)?;
    Ok(events.into_iter().filter(|e| e.0 != 1).collect())
  }
}

#[derive(Default)]
struct PauseSlot {
  released: bool,
  waker: Option<Waker>,
}

/// Journal that emits the first replayed record, then pauses on a gate before emitting the rest.
#[derive(Clone, Default)]
struct SteppingReplayJournal {
  rows: Arc<Mutex<Vec<JournalRecord>>>,
  pause: Arc<Mutex<PauseSlot>>,
}

impl SteppingReplayJournal {
  fn release_second_half(&self) {
    let mut slot = self.pause.lock().expect("pause");
    slot.released = true;
    if let Some(waker) = slot.waker.take() {
      waker.wake();
    }
  }
}

impl JournalPort for SteppingReplayJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let results = batches
      .into_iter()
      .map(|batch| {
        self.rows.lock().expect("rows").extend(batch.into_records());
        Ok(())
      })
      .collect();
    ready(Ok(results))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let mut matching: Vec<_> = self
      .rows
      .lock()
      .expect("rows")
      .iter()
      .filter(|r| r.persistence_id == persistence_id && (from_sequence_nr..=to_sequence_nr).contains(&r.sequence_nr))
      .take(max as usize)
      .cloned()
      .collect();
    let pause = Arc::clone(&self.pause);
    Box::pin(async move {
      let mut iter = matching.drain(..);
      if let Some(first) = iter.next() {
        recovery_callback(first)?;
      }
      poll_fn(|cx| {
        let mut slot = pause.lock().expect("pause");
        if slot.released {
          Poll::Ready(())
        } else {
          slot.waker = Some(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
      for record in iter {
        recovery_callback(record)?;
      }
      Ok(())
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    let highest = self
      .rows
      .lock()
      .expect("rows")
      .iter()
      .filter(|r| r.persistence_id == persistence_id)
      .map(|r| r.sequence_nr)
      .max()
      .unwrap_or(0);
    ready(Ok(highest))
  }
}

/// Regression #6: a replayed message filtered out by `EventAdapter::adapt_from_journal` (empty
/// list) must still count as replay progress so `recovery-event-timeout` does not fire.
#[test]
fn should_count_filtered_replay_events_as_recovery_progress() {
  let journal = SteppingReplayJournal::default();
  let snaps = MemSnapshotStore::default();
  let j = journal.clone();
  let s = snaps;
  let j_settings = JournalSettings::new()
    .with_recovery_event_timeout(Duration::from_secs(2))
    .with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off));
  let persistence = PersistenceSetup::new()
    .with_plugin(
      "pekko.test.journal",
      PluginSettings::new(move |_, _| {
        let j = j.clone();
        Ok(AsyncWriteJournal::props(move || j.clone()))
      })
      .with_journal(j_settings),
    )
    .with_default_journal("pekko.test.journal")
    .with_plugin(
      "pekko.test.snapshot",
      PluginSettings::new(move |_, _| {
        let s = s.clone();
        Ok(SnapshotStore::props(move || s.clone()))
      })
      .with_snapshot_store(SnapshotStoreSettings::new()),
    );
  let kit = test_kit_with_setup("FilteredProgress", ManualTime::config().with_setup(persistence));

  // Seed 2 events: event `1` (will be filtered out on replay) and event `2` (kept).
  seed_events(&kit, "filtered-rec", &[1, 2]);

  let cfg = EventSourcedEffectorConfig::new(
    "filtered-rec",
    || State(Vec::new(), PhantomData),
    |mut state: State, event: &Event| {
      state.0.push(event.0);
      state
    },
    DropOneAdapter,
  )
  .with_snapshot_adapter(CsvStateAdapter);
  let log = Arc::new(Mutex::new(Vec::new()));
  let _actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);

  // Event `1` was delivered and filtered to `vec![]`. Advancing by 2s fires the first replay
  // timeout tick, which must observe progress and NOT fail recovery.
  ManualTime::from_system(kit.system()).time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  assert!(log.lock().expect("log").is_empty(), "still waiting for event 2, not timed out");

  journal.release_second_half();
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[2]"]);
}

/// Regression #7: delayed `LoadSnapshotResult` and `SaveSnapshotSuccess` replies from prior
/// incarnations (or bare uncorrelated replies) must be ignored across restarts.
#[test]
fn should_ignore_stale_snapshot_load_and_save_replies_across_restarts() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let j_settings = JournalSettings::new()
    .with_recovery_event_timeout(Duration::from_secs(2))
    .with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off));
  let kit = build_kit("StaleSnap", &journal, &snaps, j_settings, SnapshotStoreSettings::new(), 4, true);

  // Seed a real snapshot at seq_nr 1 with state `[42]`.
  let seeder_cfg =
    base_config("stale-snap").with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"));
  let seeder = kit.spawn(simple_behavior(seeder_cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  seeder.tell(Cmd::Add(42));
  run_until_idle(&kit);
  kit.stop(&seeder);
  run_until_idle(&kit);

  // Hold snapshot load so incarnation 1 times out and enters backoff.
  snaps.load_gate.set_hold(true);
  let backoff = SupervisorStrategy::restart_with_backoff(Duration::from_secs(1), Duration::from_secs(1), 0.0);
  let cfg = base_config("stale-snap")
    .with_on_persist_failure(backoff)
    .with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"));
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);
  assert_eq!(snaps.load_gate.pending(), 1, "incarnation 1 LoadSnapshot is in flight");

  // Time out incarnation 1, then elapse backoff so incarnation 2 sends LoadSnapshot #2.
  let time = ManualTime::from_system(kit.system());
  time.time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  time.time_passes(Duration::from_secs(1));
  run_until_idle(&kit);
  assert_eq!(snaps.load_gate.pending(), 2, "incarnation 2 LoadSnapshot is also in flight");

  // Release incarnation 1's stale load with Fail: incarnation 2 must ignore it and stay in LoadSnap.
  snaps.load_gate.release(OpReply::Fail);
  run_until_idle(&kit);
  assert!(log.lock().expect("log").is_empty(), "stale LoadSnapshotFailed from incarnation 1 must be ignored");

  // Release incarnation 2's load with Ok: incarnation 2 recovers cleanly with `[42]`.
  snaps.load_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[42]"]);

  // Now test stale/bare SaveSnapshotSuccess while saving seq_nr 2.
  snaps.save_gate.set_hold(true);
  actor.tell(Cmd::Add(99));
  let stashed_read = Arc::new(Mutex::new(Vec::new()));
  actor.tell(Cmd::Read(Arc::clone(&stashed_read)));
  run_until_idle(&kit);
  assert_eq!(snaps.save_gate.pending(), 1);

  // Inject a bare uncorrelated SaveSnapshotSuccess directly to the actor: must be ignored.
  let classic = actor.to_classic().expect("classic");
  classic.tell(
    SaveSnapshotSuccess {
      metadata: KernelSnapshotMetadata { persistence_id: "stale-snap".into(), sequence_nr: 2, timestamp_millis: 1 },
    },
    classic.no_sender(),
  );
  run_until_idle(&kit);
  assert!(stashed_read.lock().expect("read").is_empty(), "bare SaveSnapshotSuccess must not finish StoringSnapshot");

  // Release the real correlated save and verify continuation + stash drain complete.
  snaps.save_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*stashed_read.lock().expect("read"), [42, 99]);
}
