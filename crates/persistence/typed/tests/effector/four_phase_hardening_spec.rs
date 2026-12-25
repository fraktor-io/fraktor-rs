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
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{scheduler::ScheduleError, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed::{
  adapter::typed::TypedActorRefOps,
  behavior::{Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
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
  EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig,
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

/// Regression #2: when `apply_event`, the tagger, or the snapshot predicate fails, nothing is written
/// and a resumed aggregate goes on with the state before the event (`Running.scala:548,634`).
#[test]
fn should_keep_the_state_before_an_event_whose_callback_fails() {
  for failing in ["apply_event", "tagger", "snapshot_when"] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("PersistPanic", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
    let cfg = EventSourcedEffectorConfig::new(
      "persist-panic",
      || State(Vec::new(), PhantomData),
      move |mut state: State, event: &Event| {
        state.0.push(event.0);
        assert!(failing != "apply_event" || event.0 != 99, "apply_event boom");
        state
      },
      IdAdapter,
    )
    .with_tagger(move |event| {
      assert!(failing != "tagger" || event.0 != 99, "tagger boom");
      Vec::new()
    })
    .with_snapshot_when(move |_, event, _| {
      assert!(failing != "snapshot_when" || event.0 != 99, "snapshot_when boom");
      false
    });
    let log = Arc::new(Mutex::new(Vec::new()));
    let actor = kit
      .spawn(Behaviors::supervise(simple_behavior(cfg, Arc::clone(&log))).on_failure_any(SupervisorStrategy::resume()));
    let (held, seq_nr) = (Arc::new(Mutex::new(vec![u64::MAX])), Arc::new(Mutex::new(u64::MAX)));
    for command in [Cmd::Add(1), Cmd::Add(99), Cmd::Read(Arc::clone(&held)), Cmd::SeqNr(Arc::clone(&seq_nr))] {
      actor.tell(command);
      run_until_idle(&kit);
    }
    assert_eq!(*held.lock().expect("held"), [1], "{failing}: the unwritten event is not visible");
    assert_eq!(*seq_nr.lock().expect("seq nr"), 1, "{failing}");
    actor.tell(Cmd::Add(2));
    run_until_idle(&kit);
    assert_eq!(*log.lock().expect("log"), ["recovered:[]", "persisted:1", "persisted:2"], "{failing}");
    let written: Vec<_> = journal.rows.lock().expect("rows").iter().map(|row| row.sequence_nr).collect();
    assert_eq!(written, [1, 2], "{failing}");
  }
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

/// Regression #4: the snapshot store stamps snapshots itself, whatever clock the aggregate uses for
/// its events (`SnapshotStore.scala:65-70`).
#[test]
fn should_leave_the_snapshot_timestamp_to_the_store() {
  const EVENT_CLOCK: u64 = 123;
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("SnapClock", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
  let cfg = base_config("snap-clock")
    .with_clock(|| EVENT_CLOCK)
    .with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"));
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  actor.tell(Cmd::Add(5));
  run_until_idle(&kit);

  let stored = snaps.snapshots();
  assert_eq!(stored.len(), 1);
  assert_ne!(stored[0].timestamp_millis, EVENT_CLOCK);
  assert_eq!(journal.rows.lock().expect("rows")[0].timestamp_millis, EVENT_CLOCK);
}

/// Regression #5: if the handler of `SnapshotCompleted` or `SnapshotFailed` fails, the side effects of
/// the command do not run. A resumed aggregate keeps storing the snapshot (`Running.scala:958-980`).
#[test]
fn should_hold_the_effects_when_the_snapshot_signal_handler_fails() {
  for reply in [OpReply::Ok, OpReply::Fail] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("SnapSigFail", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
    let failures = Arc::new(Mutex::new(0));
    let failed = Arc::clone(&failures);
    let cfg = base_config("snap-sig-fail")
      .with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"))
      .with_signal_handler(move |_, sig| match sig {
        | EffectorSignal::Persistence(
          EventSourcedSignal::SnapshotCompleted(_) | EventSourcedSignal::SnapshotFailed { .. },
        ) => {
          *failed.lock().expect("failures") += 1;
          Err(ActorError::message("snapshot signal handler failed"))
        },
        | _ => Ok(true),
      });
    let log = Arc::new(Mutex::new(Vec::new()));
    let supervised =
      Behaviors::supervise(simple_behavior(cfg, Arc::clone(&log))).on_failure_any(SupervisorStrategy::resume());
    let actor = kit.spawn(supervised);
    run_until_idle(&kit);

    snaps.save_gate.set_hold(true);
    actor.tell(Cmd::Add(42));
    let read = Arc::new(Mutex::new(Vec::new()));
    actor.tell(Cmd::Read(Arc::clone(&read)));
    run_until_idle(&kit);
    snaps.save_gate.release(reply);
    run_until_idle(&kit);
    assert_eq!(*failures.lock().expect("failures"), 1, "{reply:?}");
    assert_eq!(*log.lock().expect("log"), ["recovered:[]"], "{reply:?}: the callback must not run");
    assert!(read.lock().expect("read").is_empty(), "{reply:?}: the command stays in the stash");
  }
}

/// A signal during a write sees the state before it, and only `JournalPersistFailed` sees the event
/// that was refused (`Running.scala:731-734,853,863,878-889`).
#[test]
fn should_show_signals_the_committed_state_until_the_write_succeeds() {
  let during = ("terminated", vec![1]);
  for (reply, seen) in [(OpReply::Ok, vec![during.clone()]), (OpReply::Fail, vec![during, ("failed", vec![1, 2])])] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit = build_kit("Visible", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
    let watched = kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped()));
    let states = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&states);
    let cfg = base_config("visible").with_signal_handler(move |state, signal| {
      let name = match signal {
        | EffectorSignal::Actor(Signal::Terminated(_)) => "terminated",
        | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistFailed(_)) => "failed",
        | _ => return Ok(true),
      };
      noted.lock().expect("states").push((name, state.0.clone()));
      Ok(true)
    });
    let inner = simple_behavior(cfg, Arc::new(Mutex::new(Vec::new())));
    let target = watched.clone();
    let actor = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
      ctx.watch(&target);
      inner.clone()
    }));
    actor.tell(Cmd::Add(1));
    run_until_idle(&kit);
    journal.write_gate.set_hold(true);
    actor.tell(Cmd::Add(2));
    run_until_idle(&kit);
    watched.tell(());
    run_until_idle(&kit);
    journal.write_gate.release(reply);
    run_until_idle(&kit);
    assert_eq!(*states.lock().expect("states"), seen, "{reply:?}");
  }
}

/// `NoOpSnapshotAdapter.scala:24-26`: without an adapter, the snapshot is the state itself.
#[test]
fn should_store_and_load_the_state_itself_without_a_snapshot_adapter() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("Identity", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
  let recovered = Arc::new(Mutex::new(Vec::new()));
  let spawn = || {
    let cfg = EventSourcedEffectorConfig::new(
      "identity",
      String::new,
      |state: String, event: &Event| format!("{state}{}", event.0),
      IdAdapter,
    )
    .with_retention(RetentionCriteria::snapshot_every(2, 1, false).expect("valid"));
    let recovered = Arc::clone(&recovered);
    kit.spawn(EventSourcedEffector::behavior(cfg, move |_, state: &String, effector| {
      recovered.lock().expect("recovered").push(state.clone());
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u64>, id| {
        effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))
      }))
    }))
  };
  let first = spawn();
  first.tell(4);
  first.tell(2);
  run_until_idle(&kit);
  assert_eq!(snaps.snapshots().len(), 1);
  journal.rows.lock().expect("rows").clear();
  kit.stop(&first);
  let _second = spawn();
  run_until_idle(&kit);
  assert_eq!(*recovered.lock().expect("recovered"), ["", "42"]);
}

/// A reader does not take the state away: a write and a snapshot that finish while it reads neither
/// lose their state nor skip the signal handler.
#[test]
fn should_keep_the_committed_state_available_while_it_is_read() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  journal.write_gate.set_hold(true);
  snaps.save_gate.set_hold(true);
  let kit = build_kit("Reader", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&seen);
  let cfg = base_config("reader")
    .with_retention(RetentionCriteria::snapshot_every(1, 2, false).expect("valid"))
    .with_signal_handler(move |state, signal| {
      if matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(_))) {
        noted.lock().expect("seen").push(state.0.clone());
      }
      Ok(true)
    });
  let handle = Arc::new(Mutex::new(None));
  let handed_out = Arc::clone(&handle);
  let actor = kit.spawn(EventSourcedEffector::behavior(cfg, move |_, _, effector| {
    *handed_out.lock().expect("handle") = Some(effector.clone());
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u64>, id| {
      effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))
    }))
  }));
  actor.tell(1);
  run_until_idle(&kit);
  let effector = handle.lock().expect("handle").take().expect("an effector");
  let read_during = |gate: &dyn Fn()| {
    effector.with_state(|state| {
      gate();
      run_until_idle(&kit);
      state.0.clone()
    })
  };
  assert_eq!(read_during(&|| journal.write_gate.release(OpReply::Ok)), Ok(vec![]), "the reader keeps what it read");
  assert_eq!(effector.with_state(|state| state.0.clone()), Ok(vec![1]), "the confirmed event stays");
  assert_eq!(read_during(&|| snaps.save_gate.release(OpReply::Ok)), Ok(vec![1]));
  assert_eq!(*seen.lock().expect("seen"), [vec![1]], "the handler sees the finished snapshot");
}

/// A state whose copy panics once after `fails` is set.
struct Fragile {
  ids: Vec<u64>,
  fails: Arc<AtomicBool>,
}

impl Clone for Fragile {
  fn clone(&self) -> Self {
    assert!(!self.fails.swap(false, Ordering::SeqCst), "clone boom");
    Self { ids: self.ids.clone(), fails: Arc::clone(&self.fails) }
  }
}

/// A `Clone` that panics during the replay fails the recovery as `apply_event` does, so the backoff
/// recovers again (`ReplayingEvents.scala:195-198,268-291`). During a persist, nothing is written.
#[test]
fn should_handle_a_state_that_fails_to_clone() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("Fragile", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, true);
  seed_events(&kit, "fragile", &[1]);
  let fails = Arc::new(AtomicBool::new(true));
  let (initial, log) = (Arc::clone(&fails), Arc::new(Mutex::new(Vec::new())));
  let (signals, recovered) = (Arc::clone(&log), Arc::clone(&log));
  let cfg = EventSourcedEffectorConfig::new(
    "fragile",
    move || Fragile { ids: Vec::new(), fails: Arc::clone(&initial) },
    |mut state: Fragile, event: &Event| {
      state.ids.push(event.0);
      state
    },
    IdAdapter,
  )
  .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(
    Duration::from_secs(1),
    Duration::from_secs(1),
    0.0,
  ))
  .with_signal_handler(move |_, signal| {
    if let EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) = signal {
      signals.lock().expect("log").push(format!("failed: {cause}"));
    }
    Ok(true)
  });
  let inner = EventSourcedEffector::behavior(cfg, move |_, state: &Fragile, effector| {
    recovered.lock().expect("log").push(format!("recovered: {:?}", state.ids));
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<u64>, id| {
      effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))
    }))
  });
  let actor = kit.spawn(Behaviors::supervise(inner).on_failure_any(SupervisorStrategy::resume()));
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["failed: clone boom"]);
  ManualTime::from_system(kit.system()).time_passes(Duration::from_secs(1));
  run_until_idle(&kit);
  assert_eq!(*log.lock().expect("log"), ["failed: clone boom", "recovered: [1]"]);

  fails.store(true, Ordering::SeqCst);
  actor.tell(2);
  actor.tell(3);
  run_until_idle(&kit);
  let rows = journal.rows.lock().expect("rows");
  let written: Vec<_> = rows.iter().map(|row| (row.sequence_nr, row.payload.as_slice())).collect();
  assert_eq!(written, [(1, b"1".as_slice()), (2, b"3".as_slice())]);
}

/// Pekko asks the predicate with the state after a single event, but with the state before each event
/// of a batch (`Running.scala:579,618-619`), and not at all when retention already asks for a snapshot
/// (`BehaviorSetup.scala:193-196`).
#[test]
fn should_ask_the_snapshot_predicate_as_pekko_does() {
  for (batch, every, asked) in
    [(vec![7], None, vec![vec![7]]), (vec![7, 8], None, vec![vec![], vec![7]]), (vec![7, 8], Some(2), vec![vec![]])]
  {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit = build_kit("Predicate", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
    let states = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&states);
    let mut cfg = base_config("predicate").with_snapshot_when(move |state, _, _| {
      noted.lock().expect("states").push(state.0.clone());
      false
    });
    if let Some(every) = every {
      cfg = cfg.with_retention(RetentionCriteria::snapshot_every(every, 1, false).expect("valid"));
    }
    let actor = kit.spawn(EventSourcedEffector::behavior(cfg, |_, _, effector| {
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Vec<u64>>, ids: Vec<u64>| match *ids.as_slice() {
        | [id] => effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same())),
        | _ => {
          let events = ids.into_iter().map(|id| Event(id, PhantomData)).collect();
          effector.persist_events(ctx, events, |_, _| Ok(Behaviors::same()))
        },
      }))
    }));
    actor.tell(batch.clone());
    run_until_idle(&kit);
    assert_eq!(*states.lock().expect("states"), asked, "{batch:?}, {every:?}");
    assert_eq!(snaps.snapshots().len(), usize::from(every.is_some()));
  }
}

/// The failure that a parent sees leads to what the journal reported
/// (`JournalFailureException.scala:26-30`).
#[test]
fn should_attach_the_cause_of_a_failed_write() {
  for reply in [OpReply::Fail, OpReply::Reject] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    journal.write_gate.set_hold(true);
    let kit = build_kit("Cause", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 4, false);
    let causes = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&causes);
    let _parent = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let child = ctx.spawn_anonymous(simple_behavior(base_config("cause"), Arc::new(Mutex::new(Vec::new()))));
      ctx.watch(&child);
      child.tell(Cmd::Add(1));
      let noted = Arc::clone(&noted);
      Behaviors::receive_signal(move |_: &mut dyn ActorContext<()>, signal: &Signal| {
        if let Signal::ChildFailed(failed) = signal {
          noted
            .lock()
            .expect("causes")
            .push(failed.cause().cause().and_then(|cause| cause.message().map(str::to_owned)));
        }
        Behaviors::same()
      })
    }));
    run_until_idle(&kit);
    journal.write_gate.release(reply);
    run_until_idle(&kit);
    let causes = causes.lock().expect("causes");
    let [Some(cause)] = causes.as_slice() else { panic!("{reply:?}: one failure with a cause: {causes:?}") };
    assert!(cause.contains(if matches!(reply, OpReply::Fail) { "write failed" } else { "rejected" }), "{cause}");
  }
}

/// A recovery without its timer could wait for ever, so a delay that the scheduler refuses fails it.
#[test]
fn should_fail_recovery_when_the_timer_cannot_start() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  snaps.load_gate.set_hold(true);
  let settings = JournalSettings::new().with_recovery_event_timeout(Duration::from_secs(u64::from(u32::MAX)));
  let kit = build_kit("NoTimer", &journal, &snaps, settings, SnapshotStoreSettings::new(), 4, false);
  let causes = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&causes);
  let cfg = base_config("no-timer").with_signal_handler(move |_, signal| {
    if let EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) = signal {
      noted.lock().expect("causes").push(cause.is::<ScheduleError>());
    }
    Ok(true)
  });
  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);
  assert_eq!(*causes.lock().expect("causes"), [true]);
  assert_eq!(snaps.load_gate.pending(), 0, "nothing is asked of the store without a timer");
  assert!(kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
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

/// Regression #6: a replayed message that the event adapter filters out is no progress. Only an
/// applied event or the end of a batch renews the timeout (`ReplayingEvents.scala:176-202`).
#[test]
fn should_not_count_a_filtered_replay_event_as_recovery_progress() {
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

  let failures = Arc::new(Mutex::new(0));
  let noted = Arc::clone(&failures);
  let cfg = EventSourcedEffectorConfig::new(
    "filtered-rec",
    || State(Vec::new(), PhantomData),
    |mut state: State, event: &Event| {
      state.0.push(event.0);
      state
    },
    DropOneAdapter,
  )
  .with_snapshot_adapter(CsvStateAdapter)
  .with_signal_handler(move |_, signal| {
    let failed = matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)));
    *noted.lock().expect("failures") += usize::from(failed);
    Ok(true)
  });
  let log = Arc::new(Mutex::new(Vec::new()));
  let _actor = kit.spawn(simple_behavior(cfg, Arc::clone(&log)));
  run_until_idle(&kit);

  // Event `1` was delivered and filtered to nothing, and the batch has not ended: no progress.
  ManualTime::from_system(kit.system()).time_passes(Duration::from_secs(2));
  run_until_idle(&kit);
  assert_eq!(*failures.lock().expect("failures"), 1, "the filtered event does not renew the timeout");

  journal.release_second_half();
  run_until_idle(&kit);
  assert!(log.lock().expect("log").is_empty(), "the failed recovery does not complete later");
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
