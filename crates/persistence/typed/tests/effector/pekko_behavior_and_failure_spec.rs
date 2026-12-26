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

//! Ported Apache Pekko v2.0.0 `persistence-typed-tests` specifications covering
//! `OptionalSnapshotStoreSpec`, `EventSourcedBehaviorSpec`, `EventSourcedBehaviorFailureSpec`,
//! `EventSourcedBehaviorRecoverySignalSpec`, and `EventSourcedBehaviorReplayBatchingSpec`.

use std::{
  error::Error,
  fmt::{self, Display, Formatter},
  marker::PhantomData,
  mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed::{
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{ReplayBatchResponse, ReplayResponse},
    AsyncWriteJournal, JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode,
  snapshot::{SnapshotStore, SnapshotStoreSettings},
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventAdapter, EventRejectedError, EventSourcedEffector, EventSourcedEffectorConfig, JournalFailureError,
};
use fraktor_testkit_typed::{logging_test_kit::LoggingTestKit, ManualTime};

use crate::{
  aggregate_fixture::{run_until_idle, test_kit_with_setup, Event, IdAdapter, State, TestKit},
  four_phase_pekko_spec::{
    base_config, build_kit, seed_events, simple_behavior, Cmd, CsvStateAdapter, MemJournal, MemSnapshotStore, OpReply,
  },
};

const TEST_JOURNAL: &str = "pekko.test.journal";
const EXPLICIT_SNAPSHOT: &str = "pekko.test.explicit.snapshot";

fn kit_without_default_snapshot(
  name: &str,
  journal: &MemJournal,
  explicit_snapshot: Option<&MemSnapshotStore>,
) -> TestKit {
  let j = journal.clone();
  let journal_plugin = PluginSettings::new(move |_, _| {
    let j = j.clone();
    Ok(AsyncWriteJournal::props(move || j.clone()))
  });
  let mut persistence =
    PersistenceSetup::new().with_plugin(TEST_JOURNAL, journal_plugin).with_default_journal(TEST_JOURNAL);
  if let Some(snaps) = explicit_snapshot {
    let s = snaps.clone();
    let snap_plugin = PluginSettings::new(move |_, _| {
      let s = s.clone();
      Ok(SnapshotStore::props(move || s.clone()))
    });
    persistence = persistence.with_plugin(EXPLICIT_SNAPSHOT, snap_plugin);
  }
  test_kit_with_setup(name, ActorSystemSetup::empty().with_setup(persistence))
}

/// `OptionalSnapshotStoreSpec.scala:67-73`, `EventSourcedBehaviorSpec.scala:767-788`:
/// initializes properly and logs a warning when no default snapshot store is configured.
#[test]
fn should_initialize_properly_without_default_snapshot_store_and_log_warning() {
  let journal = MemJournal::default();
  let kit = kit_without_default_snapshot("NoDefaultSnapInit", &journal, None);
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor = LoggingTestKit::warn("No default snapshot store configured").expect(kit.system(), || {
    let actor = kit.spawn(simple_behavior(base_config("no-snap-init"), Arc::clone(&log)));
    run_until_idle(&kit);
    actor
  });
  let out = Arc::new(Mutex::new(vec![99]));
  actor.tell(Cmd::Read(Arc::clone(&out)));
  run_until_idle(&kit);
  assert_eq!(*out.lock().expect("out"), Vec::<u64>::new());
  assert_eq!(*log.lock().expect("log"), ["recovered:[]"]);
}

/// `OptionalSnapshotStoreSpec.scala:75-84`, `Running.scala:948`,
/// `EventSourcedBehaviorImpl.scala:163-165`: saving a snapshot without a snapshot store logs both a
/// warning (`Failed to save snapshot`) and an error (`No snapshot store configured`), while still
/// running the post-persist callback.
#[test]
fn should_warn_and_error_when_saving_snapshot_without_snapshot_store_available() {
  let journal = MemJournal::default();
  let kit = kit_without_default_snapshot("NoDefaultSnapSave", &journal, None);
  let log = Arc::new(Mutex::new(Vec::new()));
  let cfg = base_config("no-snap-save").with_snapshot_when(|_, _, _| true);
  let actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);

  LoggingTestKit::error("No snapshot store configured").expect(kit.system(), || {
    LoggingTestKit::warn("Failed to save snapshot").expect(kit.system(), || {
      actor.tell(Cmd::Add(1));
      run_until_idle(&kit);
    });
  });

  assert_eq!(*log.lock().expect("log"), ["recovered:[]", "persisted:1"]);
}

/// `OptionalSnapshotStoreSpec.scala:86-91`:
/// saves a snapshot when no default snapshot store is configured but the aggregate picks one
/// explicitly.
#[test]
fn should_save_snapshot_when_explicit_snapshot_plugin_picked_without_default() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = kit_without_default_snapshot("ExplicitSnap", &journal, Some(&snaps));
  let log = Arc::new(Mutex::new(Vec::new()));
  let cfg = base_config("explicit-snap")
    .with_snapshot_plugin(PersistencePluginId::new(EXPLICIT_SNAPSHOT).expect("valid plugin id"))
    .with_snapshot_when(|_, _, _| true);
  let actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);

  actor.tell(Cmd::Add(7));
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[]", "persisted:7"]);
  assert_eq!(snaps.snapshots().len(), 1);
  assert_eq!(snaps.snapshots()[0].sequence_nr, 1);
}

/// `EventSourcedBehaviorSpec.scala:733-765,789-808`:
/// fails fast when the default journal, a named journal, or a named snapshot plugin is missing.
#[test]
fn should_fail_fast_when_default_or_named_journal_or_named_snapshot_plugin_missing() {
  // Missing default journal plugin
  {
    let kit =
      test_kit_with_setup("MissingDefaultJournal", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
    let actor = LoggingTestKit::error("Default journal plugin is not configured").expect(kit.system(), || {
      let actor = kit.spawn(simple_behavior(base_config("missing-default-j"), Arc::new(Mutex::new(Vec::new()))));
      run_until_idle(&kit);
      actor
    });
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic));
  }

  // Missing named journal plugin
  {
    let kit = test_kit_with_setup("MissingNamedJournal", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
    let cfg =
      base_config("missing-named-j").with_journal_plugin(PersistencePluginId::new("missing").expect("valid id"));
    let actor =
      LoggingTestKit::error("Journal plugin [missing] configuration doesn't exist").expect(kit.system(), || {
        let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
        run_until_idle(&kit);
        actor
      });
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic));
  }

  // Missing named snapshot plugin (default journal is configured)
  {
    let journal = MemJournal::default();
    let kit = kit_without_default_snapshot("MissingNamedSnap", &journal, None);
    let cfg =
      base_config("missing-named-s").with_snapshot_plugin(PersistencePluginId::new("missing").expect("valid id"));
    let actor =
      LoggingTestKit::error("Snapshot store plugin [missing] configuration doesn't exist").expect(kit.system(), || {
        let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
        run_until_idle(&kit);
        actor
      });
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic));
  }
}

/// `EventSourcedBehaviorSpec.scala:446-490`:
/// `Recovery::Custom` with `SnapshotSelectionCriteria::NONE` replays all events ignoring snapshots,
/// while `SnapshotSelectionCriteria::LATEST` recovers from the latest snapshot without replaying
/// events.
#[test]
fn should_adhere_recovery_strategy_with_snapshot_selection_criteria() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit =
    build_kit("SnapCriteria", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);

  let first = kit.spawn(simple_behavior(
    base_config("snap-criteria").with_snapshot_when(|_, _, _| true),
    Arc::new(Mutex::new(Vec::new())),
  ));
  run_until_idle(&kit);
  for v in [10, 20, 30] {
    first.tell(Cmd::Add(v));
  }
  run_until_idle(&kit);
  assert_eq!(snaps.snapshots().len(), 3);

  // Recover with SnapshotSelectionCriteria::NONE -> replays all 3 events from the journal.
  let replayed_none = Arc::new(Mutex::new(Vec::new()));
  let r1 = Arc::clone(&replayed_none);
  let cfg_none = EventSourcedEffectorConfig::new(
    "snap-criteria",
    || State(Vec::new(), PhantomData),
    move |mut state: State, event: &Event| {
      r1.lock().expect("replayed").push(event.0);
      state.0.push(event.0);
      state
    },
    IdAdapter,
  )
  .with_snapshot_adapter(CsvStateAdapter)
  .with_recovery(Recovery::Custom {
    from_snapshot: SnapshotSelectionCriteria::NONE,
    to_sequence_nr: u64::MAX,
    replay_max: u64::MAX,
  });
  let log_none = Arc::new(Mutex::new(Vec::new()));
  let _a1 = kit.spawn(simple_behavior(cfg_none, Arc::clone(&log_none)));
  run_until_idle(&kit);
  assert_eq!(*replayed_none.lock().expect("replayed"), [10, 20, 30]);
  assert_eq!(*log_none.lock().expect("log"), ["recovered:[10, 20, 30]"]);

  // Recover with SnapshotSelectionCriteria::LATEST -> loads latest snapshot, replays 0 events.
  let replayed_latest = Arc::new(Mutex::new(Vec::new()));
  let r2 = Arc::clone(&replayed_latest);
  let cfg_latest = EventSourcedEffectorConfig::new(
    "snap-criteria",
    || State(Vec::new(), PhantomData),
    move |mut state: State, event: &Event| {
      r2.lock().expect("replayed").push(event.0);
      state.0.push(event.0);
      state
    },
    IdAdapter,
  )
  .with_snapshot_adapter(CsvStateAdapter)
  .with_recovery(Recovery::Custom {
    from_snapshot: SnapshotSelectionCriteria::LATEST,
    to_sequence_nr: u64::MAX,
    replay_max: u64::MAX,
  });
  let log_latest = Arc::new(Mutex::new(Vec::new()));
  let _a2 = kit.spawn(simple_behavior(cfg_latest, Arc::clone(&log_latest)));
  run_until_idle(&kit);
  assert!(replayed_latest.lock().expect("replayed").is_empty(), "latest snapshot should skip event replay");
  assert_eq!(*log_latest.lock().expect("log"), ["recovered:[10, 20, 30]"]);
}

/// `EventSourcedBehaviorSpec.scala:643-671`:
/// scheduled messages arriving both before and after recovery completes are processed in order.
#[test]
fn should_handle_scheduled_messages_arriving_before_and_after_recovery_completed() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.read_gate.set_hold(true);
  let kit =
    build_kit("ScheduledRecovery", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, true);
  let time = ManualTime::from_system(kit.system());
  let log = Arc::new(Mutex::new(Vec::new()));
  let inner = simple_behavior(base_config("sched-entity"), Arc::clone(&log));
  let behavior = Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
    let self_ref = ctx.self_ref();
    ctx.schedule_once(Duration::from_millis(10), &self_ref, Cmd::Add(1));
    ctx.schedule_once(Duration::from_millis(200), &self_ref, Cmd::Add(2));
    inner.clone()
  });

  let actor = kit.spawn(behavior);
  run_until_idle(&kit);

  // First scheduled message arrives while still recovering -> stashed until recovery finishes.
  time.time_passes(Duration::from_millis(50));
  run_until_idle(&kit);
  assert!(log.lock().expect("log").is_empty());

  journal.read_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[]", "persisted:1"]);

  // Second scheduled message arrives after recovery completed.
  time.time_passes(Duration::from_millis(200));
  run_until_idle(&kit);
  let out = Arc::new(Mutex::new(Vec::new()));
  actor.tell(Cmd::Read(Arc::clone(&out)));
  run_until_idle(&kit);
  assert_eq!(*out.lock().expect("out"), [1, 2]);
}

/// `EventSourcedBehaviorSpec.scala:687-705`:
/// a failure caused by a command stashed during recovery is NOT wrapped in `JournalFailureError`,
/// so `on_persist_failure` does not catch it and the actor stops.
#[test]
fn should_not_wrap_failure_of_command_stashed_during_recovery_in_journal_failure() {
  #[derive(Debug)]
  enum FailCmd {
    FailNow,
  }

  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit =
    build_kit("StashedCmdFail", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, true);
  seed_events(&kit, "stashed-fail", &[1, 2, 3]);

  journal.replay_gate.set_hold(true);
  let cfg = base_config("stashed-fail").with_on_persist_failure(SupervisorStrategy::restart_with_backoff(
    Duration::from_millis(10),
    Duration::from_millis(10),
    0.0,
  ));
  let actor = kit.spawn(EventSourcedEffector::behavior(cfg, |_, _, _| {
    Ok(Behaviors::try_receive(|_: &mut dyn ActorContext<FailCmd>, FailCmd::FailNow| {
      Err(ActorError::message("user command failed"))
    }))
  }));
  run_until_idle(&kit);

  actor.tell(FailCmd::FailNow); // stashed while replaying
  run_until_idle(&kit);
  journal.replay_gate.release(OpReply::Ok);
  run_until_idle(&kit);

  let classic = actor.to_classic().expect("classic");
  assert!(
    kit.system().classic().is_actor_terminated(&classic),
    "stashed command failure must not be wrapped in JournalFailureError or caught by on_persist_failure"
  );
}

/// `EventSourcedBehaviorFailureSpec.scala:133-146,162-185`:
/// signals `RecoveryFailed` and `PostStop` when journal replay fails or `apply_event` panics during
/// replay.
#[test]
fn should_signal_recovery_failed_when_replay_fails_and_when_event_handler_panics_during_replay() {
  // Case 1: journal replay failure
  {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("ReplayFail", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
    seed_events(&kit, "replay-fail", &[1]);
    journal.replay_gate.set_hold(true);

    let events = Arc::new(Mutex::new(Vec::new()));
    let ev_ref = Arc::clone(&events);
    let cfg = base_config("replay-fail").with_signal_handler(move |_, sig| {
      match sig {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) => {
          ev_ref.lock().expect("ev").push(format!("failed:{cause}"));
        },
        | EffectorSignal::Actor(Signal::PostStop) => {
          ev_ref.lock().expect("ev").push("stopped".to_string());
        },
        | _ => {},
      }
      Ok(true)
    });
    let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
    run_until_idle(&kit);
    LoggingTestKit::error_cause::<JournalFailureError>().expect(kit.system(), || {
      journal.replay_gate.release(OpReply::Fail);
      run_until_idle(&kit);
    });
    let observed = events.lock().expect("ev").clone();
    assert_eq!(observed.len(), 2);
    assert!(observed[0].starts_with("failed:"), "{observed:?}");
    assert_eq!(observed[1], "stopped");
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic));
  }

  // Case 2: apply_event panics during replay
  {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("ReplayPanic", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
    seed_events(&kit, "replay-panic", &[42]);

    let events = Arc::new(Mutex::new(Vec::new()));
    let ev_ref = Arc::clone(&events);
    let cfg = EventSourcedEffectorConfig::new(
      "replay-panic",
      || State(Vec::new(), PhantomData),
      |mut state: State, event: &Event| {
        assert_ne!(event.0, 42, "wrong event during replay");
        state.0.push(event.0);
        state
      },
      IdAdapter,
    )
    .with_signal_handler(move |_, sig| {
      match sig {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) => {
          ev_ref.lock().expect("ev").push(format!("failed:{cause}"));
        },
        | EffectorSignal::Actor(Signal::PostStop) => {
          ev_ref.lock().expect("ev").push("stopped".to_string());
        },
        | _ => {},
      }
      Ok(true)
    });

    let actor = LoggingTestKit::error_cause::<JournalFailureError>().expect(kit.system(), || {
      let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
      run_until_idle(&kit);
      actor
    });
    let observed = events.lock().expect("ev").clone();
    assert_eq!(observed.len(), 2);
    assert!(observed[0].contains("wrong event during replay"), "{observed:?}");
    assert_eq!(observed[1], "stopped");
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic));
  }
}

/// `EventSourcedBehaviorFailureSpec.scala:148-160,234-243`:
/// errors from a `RecoveryFailed` signal handler are caught and logged, and `on_persist_failure`
/// restarts recovery with backoff until recovery succeeds.
#[test]
fn should_handle_errors_from_recovery_failed_signal_handler_and_restart_with_backoff() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.read_gate.set_hold(true);
  let kit = build_kit("RecFailedErr", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, true);
  let time = ManualTime::from_system(kit.system());

  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let log = Arc::new(Mutex::new(Vec::new()));
  let cfg = base_config("rec-failed-err")
    .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(
      Duration::from_secs(1),
      Duration::from_secs(1),
      0.0,
    ))
    .with_signal_handler(move |_, sig| match sig {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => {
        sigs.lock().expect("sigs").push("recovery-failed");
        Err(ActorError::message("recovery callback failure"))
      },
      | EffectorSignal::Actor(Signal::PreRestart) => {
        sigs.lock().expect("sigs").push("pre-restart");
        Ok(true)
      },
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        sigs.lock().expect("sigs").push("recovery-completed");
        Ok(true)
      },
      | _ => Ok(true),
    });

  let actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  actor.tell(Cmd::Add(9));
  run_until_idle(&kit);

  // First recovery fails; RecoveryFailed handler itself returns Err, which is caught & logged.
  journal.read_gate.release(OpReply::Fail);
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["recovery-failed", "pre-restart"]);

  // Advance past backoff; second recovery succeeds and drains stashed Cmd::Add(9).
  journal.read_gate.set_hold(false);
  time.time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["recovery-failed", "pre-restart", "recovery-completed"]);
  assert_eq!(*log.lock().expect("log"), ["recovered:[]", "persisted:9"]);
}

/// `EventSourcedBehaviorFailureSpec.scala:245-266`:
/// an outer supervisor targeting `EventRejectedError` restarts after a rejected write while normal
/// commands succeed afterwards.
#[test]
fn should_restart_with_backoff_on_event_rejected_error_under_outer_supervisor() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.write_gate.set_hold(true);
  let kit =
    build_kit("RejectOuterSup", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, true);
  let time = ManualTime::from_system(kit.system());

  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let log = Arc::new(Mutex::new(Vec::new()));
  let cfg = base_config("reject-outer").with_signal_handler(move |_, sig| {
    match sig {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        sigs.lock().expect("sigs").push("recovered")
      },
      | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistRejected(_)) => {
        sigs.lock().expect("sigs").push("rejected");
      },
      | EffectorSignal::Actor(Signal::PreRestart) => sigs.lock().expect("sigs").push("restarting"),
      | _ => {},
    }
    Ok(true)
  });

  let supervised = Behaviors::supervise(simple_behavior(cfg, Arc::clone(&log))).on_failure::<EventRejectedError>(
    SupervisorStrategy::restart_with_backoff(Duration::from_secs(1), Duration::from_secs(1), 0.0),
  );
  let actor = kit.spawn(supervised);
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["recovered"]);

  actor.tell(Cmd::Add(1));
  run_until_idle(&kit);
  journal.write_gate.release(OpReply::Reject);
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["recovered", "rejected", "restarting"]);

  time.time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["recovered", "rejected", "restarting", "recovered"]);

  journal.write_gate.set_hold(false);
  actor.tell(Cmd::Add(2));
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["recovered:[]", "recovered:[]", "persisted:2"]);
}

/// `EventSourcedBehaviorFailureSpec.scala:321-333`, `Running.scala:541-550`:
/// when `apply_event` rejects a wrong event by panicking, `adapt_to_journal` is never called,
/// nothing is written to the journal, and the actor stops.
#[test]
fn should_not_adapt_wrong_event_when_event_handler_panics_before_persisting() {
  struct CountingAdapter(Arc<AtomicUsize>);

  impl EventAdapter<Event> for CountingAdapter {
    fn adapt_to_journal(&self, event: &Event) -> Message {
      self.0.fetch_add(1, Ordering::SeqCst);
      IdAdapter.adapt_to_journal(event)
    }

    fn manifest(&self, event: &Event) -> String {
      IdAdapter.manifest(event)
    }

    fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<Event>, ActorError> {
      IdAdapter.adapt_from_journal(payload, manifest)
    }
  }

  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("WrongEvent", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  let adapted = Arc::new(AtomicUsize::new(0));
  let cfg = EventSourcedEffectorConfig::new(
    "wrong-event",
    || State(Vec::new(), PhantomData),
    |mut state: State, event: &Event| {
      assert_ne!(event.0, 999, "wrong event rejected by event handler");
      state.0.push(event.0);
      state
    },
    CountingAdapter(Arc::clone(&adapted)),
  );
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);

  actor.tell(Cmd::Add(999));
  run_until_idle(&kit);

  assert_eq!(adapted.load(Ordering::SeqCst), 0, "adapt_to_journal must not run when apply_event panics");
  assert!(journal.rows.lock().expect("rows").is_empty());
  let classic = actor.to_classic().expect("classic");
  assert!(kit.system().classic().is_actor_terminated(&classic));
}

/// `Running.scala:548-550,620,634-636`: a batch takes the manifest of each event before the event
/// handler sees it, and a single event after the event handler and the adapter.
#[test]
fn should_take_manifest_before_event_handler_only_in_a_batch() {
  struct NotingAdapter(Arc<Mutex<Vec<String>>>);

  impl EventAdapter<Event> for NotingAdapter {
    fn adapt_to_journal(&self, event: &Event) -> Message {
      self.0.lock().expect("calls").push(format!("adapt:{}", event.0));
      IdAdapter.adapt_to_journal(event)
    }

    fn manifest(&self, event: &Event) -> String {
      self.0.lock().expect("calls").push(format!("manifest:{}", event.0));
      IdAdapter.manifest(event)
    }

    fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<Event>, ActorError> {
      IdAdapter.adapt_from_journal(payload, manifest)
    }
  }

  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit =
    build_kit("ManifestOrder", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
  let calls = Arc::new(Mutex::new(Vec::new()));
  let applied = Arc::clone(&calls);
  let cfg = EventSourcedEffectorConfig::new(
    "manifest-order",
    || State(Vec::new(), PhantomData),
    move |mut state: State, event: &Event| {
      applied.lock().expect("calls").push(format!("apply:{}", event.0));
      state.0.push(event.0);
      state
    },
    NotingAdapter(Arc::clone(&calls)),
  );
  let actor = kit.spawn(EventSourcedEffector::behavior(cfg, |_, _, effector| {
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Vec<u64>>, ids: Vec<u64>| {
      let mut events: Vec<_> = ids.into_iter().map(|id| Event(id, PhantomData)).collect();
      if events.len() == 1 {
        effector.persist_event(ctx, events.remove(0), |_, _| Ok(Behaviors::same()))
      } else {
        effector.persist_events(ctx, events, |_, _| Ok(Behaviors::same()))
      }
    }))
  }));
  run_until_idle(&kit);

  actor.tell(vec![1]);
  run_until_idle(&kit);
  assert_eq!(mem::take(&mut *calls.lock().expect("calls")), ["apply:1", "adapt:1", "manifest:1"]);

  actor.tell(vec![2, 3]);
  run_until_idle(&kit);
  assert_eq!(*calls.lock().expect("calls"), ["manifest:2", "apply:2", "adapt:2", "manifest:3", "apply:3", "adapt:3"]);
}

/// `EventSourcedBehaviorRecoverySignalSpec.scala:130-149`:
/// stopping an entity while blocked in `ReplayingSnapshot` invokes `PostStop` and returns its
/// recovery permit so a queued entity completes recovery.
#[test]
fn should_invoke_post_stop_and_return_recovery_permit_when_stopped_during_snapshot_load() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  snaps.load_gate.set_hold(true);
  let kit = build_kit("SnapPostStop", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);

  let blocked_signals = Arc::new(Mutex::new(Vec::new()));
  let bs = Arc::clone(&blocked_signals);
  let blocked_cfg = base_config("blocked-snap").with_signal_handler(move |_, sig| {
    if matches!(sig, EffectorSignal::Actor(Signal::PostStop)) {
      bs.lock().expect("bs").push("post-stop");
    }
    Ok(true)
  });
  let blocked = kit.spawn(simple_behavior(blocked_cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  assert_eq!(snaps.load_gate.pending(), 1);

  let queued_signals = Arc::new(Mutex::new(Vec::new()));
  let qs = Arc::clone(&queued_signals);
  let queued_cfg = base_config("queued-snap").with_signal_handler(move |_, sig| {
    if matches!(sig, EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted)) {
      qs.lock().expect("qs").push("recovery-completed");
    }
    Ok(true)
  });
  let _queued = kit.spawn(simple_behavior(queued_cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  assert!(queued_signals.lock().expect("qs").is_empty());

  kit.stop(&blocked);
  run_until_idle(&kit);
  assert_eq!(*blocked_signals.lock().expect("bs"), ["post-stop"]);
  assert_eq!(snaps.load_gate.pending(), 2, "returned permit must let queued entity start snapshot load");

  snaps.load_gate.release(OpReply::Ok); // stale reply for stopped blocked entity
  snaps.load_gate.release(OpReply::Ok); // reply for queued entity
  run_until_idle(&kit);
  assert_eq!(*queued_signals.lock().expect("qs"), ["recovery-completed"]);
}

/// `EventSourcedBehaviorRecoverySignalSpec.scala:151-167`, `ReplayingSnapshot.scala:95-98`:
/// snapshot recovery timeout under `on_persist_failure` invokes `PreRestart` with `catch_and_log =
/// true`, so even a failing `PreRestart` signal handler is logged and does not prevent recovery
/// restart.
#[test]
fn should_invoke_and_catch_pre_restart_error_when_snapshot_recovery_restarts() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  snaps.load_gate.set_hold(true);
  let j_settings = JournalSettings::new().with_recovery_event_timeout(Duration::from_millis(100));
  let kit = build_kit("SnapPreRestart", &journal, &snaps, j_settings, SnapshotStoreSettings::new(), 1, true);
  let time = ManualTime::from_system(kit.system());

  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let cfg = base_config("snap-pre-restart")
    .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(
      Duration::from_millis(50),
      Duration::from_millis(50),
      0.0,
    ))
    .with_signal_handler(move |_, sig| match sig {
      | EffectorSignal::Actor(Signal::PreRestart) => {
        sigs.lock().expect("sigs").push("pre-restart");
        Err(ActorError::message("pre-restart error during recovery"))
      },
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        sigs.lock().expect("sigs").push("recovery-completed");
        Ok(true)
      },
      | _ => Ok(true),
    });

  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);

  LoggingTestKit::error("Error while processing signal").expect(kit.system(), || {
    time.time_passes(Duration::from_millis(150));
    run_until_idle(&kit);
  });
  assert_eq!(*signals.lock().expect("sigs"), ["pre-restart"]);

  // Release snapshot loads and advance past backoff so the restarted incarnation completes recovery.
  snaps.load_gate.set_hold(false);
  time.time_passes(Duration::from_millis(100));
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("sigs"), ["pre-restart", "recovery-completed"]);
  let classic = actor.to_classic().expect("classic");
  assert!(!kit.system().classic().is_actor_terminated(&classic));
}

/// `ReplayingEvents.scala:127-128,310-329`, `Running.scala:291-293`:
/// recovery that ends in a stopped or failed first behavior has still entered `Running`, so a failing
/// `PostStop` handler fails the actor instead of being caught and logged as during recovery.
#[test]
fn should_propagate_post_stop_error_when_first_behavior_has_already_ended() {
  #[derive(Debug)]
  struct TeardownFailure;

  impl Display for TeardownFailure {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
      formatter.write_str("post-stop error in running")
    }
  }

  impl Error for TeardownFailure {}

  let stopped: fn() -> Behavior<Cmd> = Behaviors::stopped;
  let failed: fn() -> Behavior<Cmd> = || {
    Behaviors::supervise(Behaviors::try_setup(|_: &mut dyn ActorContext<Cmd>| Err(ActorError::message("first failed"))))
      .on_failure_any(SupervisorStrategy::stop())
  };
  for (name, first) in [("FirstStopped", stopped), ("FirstFailed", failed)] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit = build_kit(name, &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
    let signals = Arc::new(Mutex::new(Vec::new()));
    let sigs = Arc::clone(&signals);
    let cfg = base_config(name).with_signal_handler(move |_, sig| match sig {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        sigs.lock().expect("sigs").push("recovery-completed");
        Ok(true)
      },
      | EffectorSignal::Actor(Signal::PostStop) => {
        sigs.lock().expect("sigs").push("post-stop");
        Err(ActorError::from(TeardownFailure))
      },
      | _ => Ok(true),
    });

    let actor = LoggingTestKit::error_cause::<TeardownFailure>().expect(kit.system(), || {
      let actor = kit.spawn(EventSourcedEffector::behavior(cfg, move |_, _, _| Ok(first())));
      run_until_idle(&kit);
      actor
    });
    assert_eq!(*signals.lock().expect("sigs"), ["recovery-completed", "post-stop"], "{name}");
    let classic = actor.to_classic().expect("classic");
    assert!(kit.system().classic().is_actor_terminated(&classic), "{name}");
  }
}

/// `EventSourcedBehaviorReplayBatchingSpec.scala:173-243`:
/// replays bounded batches (batch size 2 over 5 events) and ignores stale `ReplayBatchResponse`
/// messages from a previous timed-out incarnation after backoff restart.
#[test]
fn should_replay_bounded_batches_and_isolate_timed_out_replay_across_restart() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  // The replay filter holds events back, so the ported spec turns it off as well.
  let j_settings = JournalSettings::new()
    .with_replay_batch_size(2)
    .with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off))
    .with_recovery_event_timeout(Duration::from_millis(100));
  let kit = build_kit("ReplayBatching", &journal, &snaps, j_settings, SnapshotStoreSettings::new(), 10, true);
  let time = ManualTime::from_system(kit.system());

  seed_events(&kit, "batched-entity", &[1, 2, 3, 4, 5]);

  // First test: bounded replay batching recovers all 5 events cleanly across 3 batches (2+2+1).
  // The journal produces a batch only after the effector has acknowledged the one before it.
  journal.replay_gate.set_hold(true);
  let log1 = Arc::new(Mutex::new(Vec::new()));
  let applied = Arc::new(Mutex::new(Vec::new()));
  let applied_by_handler = Arc::clone(&applied);
  let stepping = EventSourcedEffectorConfig::new(
    "batched-entity",
    || State(Vec::new(), PhantomData),
    move |mut state: State, event: &Event| {
      applied_by_handler.lock().expect("applied").push(event.0);
      state.0.push(event.0);
      state
    },
    IdAdapter,
  );
  let _a1 = kit.spawn(simple_behavior(stepping, Arc::clone(&log1)));
  run_until_idle(&kit);
  assert!(applied.lock().expect("applied").is_empty());
  for progress in [&[1, 2][..], &[1, 2, 3, 4]] {
    assert_eq!(journal.replay_gate.pending(), 1);
    journal.replay_gate.release(OpReply::Ok);
    run_until_idle(&kit);
    assert_eq!(*applied.lock().expect("applied"), progress);
    assert!(log1.lock().expect("log1").is_empty(), "recovery ended after {progress:?}");
  }
  assert_eq!(journal.replay_gate.pending(), 1);
  journal.replay_gate.release(OpReply::Ok);
  run_until_idle(&kit);
  assert_eq!(*applied.lock().expect("applied"), [1, 2, 3, 4, 5]);
  assert_eq!(*log1.lock().expect("log1"), ["recovered:[1, 2, 3, 4, 5]"]);
  assert_eq!(journal.replay_gate.pending(), 0);

  // Second test: replay times out, restarts with backoff, and ignores stale ReplayBatchResponse.
  let log2 = Arc::new(Mutex::new(Vec::new()));
  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let cfg = base_config("batched-entity")
    .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(
      Duration::from_millis(50),
      Duration::from_millis(50),
      0.0,
    ))
    .with_signal_handler(move |_, sig| {
      match sig {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => sigs.lock().expect("s").push("failed"),
        | EffectorSignal::Actor(Signal::PreRestart) => sigs.lock().expect("s").push("restarting"),
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
          sigs.lock().expect("s").push("recovered");
        },
        | _ => {},
      }
      Ok(true)
    });

  let actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log2)));
  run_until_idle(&kit);

  // Trigger replay timeout and backoff restart.
  time.time_passes(Duration::from_millis(150));
  run_until_idle(&kit);
  assert_eq!(*signals.lock().expect("s"), ["failed", "restarting"]);

  // Advance past backoff so the new incarnation starts its own replay.
  time.time_passes(Duration::from_millis(100));
  run_until_idle(&kit);

  // Inject a stale ReplayBatchResponse with a bogus old actor_instance_id (-1) while replaying.
  let stale = ReplayBatchResponse {
    actor_instance_id: -1,
    response: ReplayResponse::ReplayedMessage(
      PersistentRepr {
        persistence_id: "batched-entity".to_string(),
        sequence_nr: 1,
        writer_uuid: "stale-writer".to_string(),
        timestamp_millis: 0,
        manifest: "id".to_string(),
        tags: Vec::new(),
        deleted: false,
        payload: Message::new(999_u64),
        sender: None,
      }
      .into(),
    ),
  };
  let classic = actor.to_classic().expect("classic");
  classic.tell(stale, classic.no_sender());
  run_until_idle(&kit);

  // Release the timed-out first replay and allow all batches of the active second replay to finish.
  journal.replay_gate.set_hold(false);
  journal.replay_gate.release(OpReply::Ok);
  journal.replay_gate.release(OpReply::Ok);
  run_until_idle(&kit);

  assert_eq!(*signals.lock().expect("s"), ["failed", "restarting", "recovered"]);
  assert_eq!(*log2.lock().expect("log2"), ["recovered:[1, 2, 3, 4, 5]"]);
}
