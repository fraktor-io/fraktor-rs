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

//! `quint-connect` model-based test replays and negative controls for
//! `persistence_typed_four_phase_contract.qnt` against real `EventSourcedEffector`,
//! `/system/recoveryPermitter`, `AsyncWriteJournal`, `SnapshotStore`, and `ManualTime`.

use std::{
  any::TypeId,
  collections::VecDeque,
  error::Error,
  fmt,
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  num::NonZeroU64,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error as ErrorEvent, LogEvent},
    supervision::ActorError,
  },
  event::EventClass,
  message::Message,
  pattern::circuit_breaker::config::CircuitBreakerSettings,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_kernel::{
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
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State as QuintState, Step};
use serde::{Deserialize, Serialize};

use crate::{
  aggregate_fixture::{Event, IdAdapter, State},
  four_phase_host::Host,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver},
};

pub(crate) const SPEC: &str = "specs/interface/persistence_typed_four_phase_contract.qnt";
const JOURNAL_ID: &str = "mbt.journal";
const SNAPSHOT_ID: &str = "mbt.snapshot";
const PIDS: [&str; 2] = ["entity-0", "entity-1"];
const BACKOFF_DELAY: Duration = Duration::from_secs(1);
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than any replay holds a plugin call. The model has no circuit breaker, and a rejected replay
/// on a real clock waits long enough for the default breaker to fail the call.
const NO_CALL_TIMEOUT: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, Debug)]
enum Reply {
  Ok,
  Fail,
  Reject,
}

#[derive(Default)]
struct TaggedSlot {
  pid: String,
  reply: Option<Reply>,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct TaggedGate {
  hold: Arc<Mutex<bool>>,
  queue: Arc<Mutex<VecDeque<Arc<Mutex<TaggedSlot>>>>>,
}

impl TaggedGate {
  fn set_hold(&self, hold: bool) {
    *self.hold.lock().expect("hold") = hold;
  }

  fn has_pending_for(&self, pid: &str) -> bool {
    self.queue.lock().expect("queue").iter().any(|slot| slot.lock().expect("slot").pid == pid)
  }

  fn release_for(&self, pid: &str, reply: Reply) {
    let slot = {
      let mut q = self.queue.lock().expect("queue");
      let idx = q
        .iter()
        .position(|s| s.lock().expect("slot").pid == pid)
        .unwrap_or_else(|| panic!("no gated call waiting for {pid}"));
      q.remove(idx).expect("slot")
    };
    let waker = {
      let mut guard = slot.lock().expect("slot");
      guard.reply = Some(reply);
      guard.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn discard_for(&self, pid: &str) {
    self.queue.lock().expect("queue").retain(|s| s.lock().expect("slot").pid != pid);
  }

  fn gate<T: Send + 'static>(
    &self,
    pid: &str,
    finish: impl FnOnce(Reply) -> T + Send + 'static,
  ) -> Pin<Box<dyn Future<Output = T> + Send>> {
    if !*self.hold.lock().expect("hold") {
      return Box::pin(ready(finish(Reply::Ok)));
    }
    let slot = Arc::new(Mutex::new(TaggedSlot { pid: pid.to_owned(), reply: None, waker: None }));
    self.queue.lock().expect("queue").push_back(Arc::clone(&slot));
    Box::pin(async move {
      let reply = poll_fn(|cx| {
        let mut guard = slot.lock().expect("slot");
        match guard.reply.take() {
          | Some(r) => Poll::Ready(r),
          | None => {
            guard.waker = Some(cx.waker().clone());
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
struct MbtJournal {
  rows: Arc<Mutex<Vec<JournalRecord>>>,
  deleted_to: Arc<Mutex<[u64; 2]>>,
  /// The sequence number after which the last replay of each entity started.
  replayed_after: Arc<Mutex<[u64; 2]>>,
  read_gate: TaggedGate,
  write_gate: TaggedGate,
}

impl JournalPort for MbtJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Pin<Box<dyn Future<Output = Result<u64, JournalError>> + Send>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Pin<Box<dyn Future<Output = WriteResult> + Send>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let pid = batches.first().map_or_else(String::new, |b| b.persistence_id().to_owned());
    let rows = Arc::clone(&self.rows);
    self.write_gate.gate(&pid, move |reply| match reply {
      | Reply::Ok => {
        let out = batches
          .into_iter()
          .map(|batch| {
            rows.lock().expect("rows").extend(batch.into_records());
            Ok(())
          })
          .collect();
        Ok(out)
      },
      | Reply::Reject => Ok(vec![Err(JournalError::Rejected("rejected".into()))]),
      | Reply::Fail => Err(JournalError::IoFailure("write io failure".into())),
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
      .rows
      .lock()
      .expect("rows")
      .iter()
      .filter(|r| {
        r.persistence_id.as_ref() == persistence_id && (from_sequence_nr..=to_sequence_nr).contains(&r.sequence_nr)
      })
      .take(max as usize)
      .cloned()
      .collect();
    ready(matching.into_iter().try_for_each(recovery_callback))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    if let Some(idx) = PIDS.iter().position(|p| *p == persistence_id) {
      let mut guard = self.deleted_to.lock().expect("deleted");
      guard[idx] = guard[idx].max(to_sequence_nr);
    }
    self
      .rows
      .lock()
      .expect("rows")
      .retain(|r| r.persistence_id.as_ref() != persistence_id || r.sequence_nr > to_sequence_nr);
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    if let Some(idx) = PIDS.iter().position(|p| *p == persistence_id) {
      self.replayed_after.lock().expect("replayed after")[idx] = from;
    }
    let rows = Arc::clone(&self.rows);
    let pid = persistence_id.to_owned();
    self.read_gate.gate(persistence_id, move |reply| match reply {
      | Reply::Ok => {
        let max_seq =
          rows.lock().expect("rows").iter().filter(|r| r.persistence_id.as_ref() == pid).map(|r| r.sequence_nr).max();
        Ok(max_seq.unwrap_or(0))
      },
      | Reply::Fail | Reply::Reject => Err(JournalError::IoFailure("read io failure".into())),
    })
  }
}

#[derive(Clone, Default)]
struct MbtSnapshotStore {
  snapshots: Arc<Mutex<Vec<SnapshotRecord>>>,
  deleted_to: Arc<Mutex<[u64; 2]>>,
  load_gate: TaggedGate,
  save_gate: TaggedGate,
}

impl SnapshotStorePort for MbtSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<SnapshotRecord>, SnapshotError>> + Send>>;
  type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let snaps = Arc::clone(&self.snapshots);
    let pid = persistence_id.to_owned();
    self.load_gate.gate(persistence_id, move |reply| match reply {
      | Reply::Ok => {
        let found = snaps
          .lock()
          .expect("snaps")
          .iter()
          .filter(|s| s.persistence_id == pid && s.sequence_nr <= criteria.max_sequence_nr)
          .max_by_key(|s| s.sequence_nr)
          .cloned();
        Ok(found)
      },
      | Reply::Fail | Reply::Reject => Err(SnapshotError::IoFailure("snap load failure".into())),
    })
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let pid = snapshot.persistence_id.clone();
    let snaps = Arc::clone(&self.snapshots);
    self.save_gate.gate(&pid, move |reply| match reply {
      | Reply::Ok => {
        snaps.lock().expect("snaps").push(snapshot);
        Ok(())
      },
      | Reply::Fail | Reply::Reject => Err(SnapshotError::IoFailure("snap save failure".into())),
    })
  }

  fn delete_snapshot<'a>(&'a self, pid: &'a str, seq: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    self.snapshots.lock().expect("snaps").retain(|s| !(s.persistence_id == pid && s.sequence_nr == seq));
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, pid: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    if let Some(idx) = PIDS.iter().position(|p| *p == pid) {
      self.deleted_to.lock().expect("deleted")[idx] = criteria.max_sequence_nr;
    }
    self
      .snapshots
      .lock()
      .expect("snaps")
      .retain(|s| !(s.persistence_id == pid && s.sequence_nr <= criteria.max_sequence_nr));
    ready(Ok(()))
  }
}

/// Records the length of each state that it turns into a snapshot.
struct CsvAdapter(Arc<AtomicUsize>);

/// The failure of the snapshot signal handler, which the supervisor resumes after.
#[derive(Debug)]
struct SignalHandlerFailed;

impl fmt::Display for SignalHandlerFailed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the snapshot signal handler failed")
  }
}

impl Error for SignalHandlerFailed {}

/// The failure of the `PreRestart` and `PostStop` handlers of an entity.
#[derive(Debug)]
struct TeardownHandlerFailed {
  signal: &'static str,
  id: usize,
}

impl fmt::Display for TeardownHandlerFailed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "the {} handler of {} failed", self.signal, PIDS[self.id])
  }
}

impl Error for TeardownHandlerFailed {}

/// What became of the errors of the failing teardown handlers, for each entity in the order of the log.
type TeardownLog = Arc<Mutex<[Vec<String>; 2]>>;

/// Notes a logged error of a teardown handler. The effector logs a caught error as text. An error that
/// left the behavior is logged by the supervisor or by the actor cell, with the error as the cause.
fn note_teardown_error(log: &TeardownLog, event: &ErrorEvent) {
  let propagated = event.cause_type_id() == Some(TypeId::of::<TeardownHandlerFailed>());
  let message = event.message().unwrap_or_default();
  if !propagated && !message.starts_with("Error while processing signal") {
    return;
  }
  let text = if propagated { event.cause_message().unwrap_or_default() } else { message };
  let result = if propagated { "Propagated" } else { "Caught" };
  for signal in ["PreRestart", "PostStop"] {
    for id in 0..PIDS.len() {
      if text.contains(&TeardownHandlerFailed { signal, id }.to_string()) {
        log.lock().expect("teardown")[id].push(format!("{signal}{result}"));
      }
    }
  }
}

/// The first behavior of a recovered aggregate that has already ended.
fn ended_first_behavior(first: &str) -> Behavior<Cmd> {
  match first {
    | "Stopped" => Behaviors::stopped(),
    | "Failed" => Behaviors::supervise(Behaviors::try_setup(|_: &mut dyn ActorContext<Cmd>| {
      Err(ActorError::message("the first behavior failed"))
    }))
    .on_failure_any(SupervisorStrategy::stop()),
    | other => panic!("unknown first behavior {other}"),
  }
}

impl SnapshotAdapter<State> for CsvAdapter {
  fn adapt_to_journal(&self, state: &State) -> Message {
    self.0.store(state.0.len(), Ordering::SeqCst);
    Message::new(state.0.iter().map(u64::to_string).collect::<Vec<_>>().join(","))
  }

  fn adapt_from_journal(&self, from: &Message) -> Result<State, ActorError> {
    let text = from.downcast_ref::<String>().ok_or_else(|| ActorError::message("not string"))?;
    if text.is_empty() {
      return Ok(State(Vec::new(), PhantomData));
    }
    let vals = text
      .split(',')
      .map(|s| s.parse::<u64>().map_err(|_| ActorError::message("bad u64")))
      .collect::<Result<Vec<_>, _>>()?;
    Ok(State(vals, PhantomData))
  }
}

enum Cmd {
  Add(u64),
  /// Persists a batch of one event.
  AddBatch(u64),
  Read,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Observed {
  optional_snap: bool,
  backoff: bool,
  seeded: usize,
  delete_events: bool,
  phase: [String; 2],
  permit_holder: i64,
  state_len: [usize; 2],
  snap_seq: [u64; 2],
  deleted_events_to: [u64; 2],
  stashed_count: [usize; 2],
  post_rec_snap: [bool; 2],
  loaded_snap: [u64; 2],
  deleted_snaps_to: [u64; 2],
  signal_len: [usize; 2],
  predicate_len: [usize; 2],
  signals: Vec<String>,
  teardown_fails: bool,
  first_behavior: String,
  reached_running: [bool; 2],
  teardown: [String; 2],
}

pub(crate) struct FourPhaseWorld {
  start_host: fn(PersistenceSetup) -> Host,
  recovery_timeout: Duration,
  host: Option<Host>,
  journal: MbtJournal,
  snaps: MbtSnapshotStore,
  optional_snap: bool,
  backoff: bool,
  seeded: usize,
  delete_events: bool,
  actors: [Option<ActorRef<Cmd>>; 2],
  watched: [Option<ActorRef<()>>; 2],
  /// Watched too, but the signal handler handles its end and notes the state it saw.
  noted: [Option<ActorRef<()>>; 2],
  signal_len: [Arc<AtomicUsize>; 2],
  predicate_len: [Arc<AtomicUsize>; 2],
  recovered_once: [Arc<AtomicUsize>; 2],
  state_len: [Arc<AtomicUsize>; 2],
  sent_reads: [usize; 2],
  handled_reads: [Arc<AtomicUsize>; 2],
  backing_off: [bool; 2],
  /// Whether an entity persisted an event and its callback has not run yet.
  callback_due: [Arc<AtomicBool>; 2],
  fail_snapshot_signal: [Arc<AtomicBool>; 2],
  signals: Arc<Mutex<Vec<String>>>,
  teardown_fails: bool,
  first_behavior: String,
  teardown: TeardownLog,
  next_val: u64,
}

impl FourPhaseWorld {
  fn new() -> Self {
    Self::on(Host::driven, RECOVERY_TIMEOUT)
  }

  pub(crate) fn on(start_host: fn(PersistenceSetup) -> Host, recovery_timeout: Duration) -> Self {
    Self {
      start_host,
      recovery_timeout,
      host: None,
      journal: MbtJournal::default(),
      snaps: MbtSnapshotStore::default(),
      optional_snap: false,
      backoff: false,
      seeded: 0,
      delete_events: false,
      actors: [None, None],
      watched: [None, None],
      noted: [None, None],
      predicate_len: [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))],
      signal_len: [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))],
      recovered_once: [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))],
      state_len: [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))],
      sent_reads: [0, 0],
      handled_reads: [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))],
      backing_off: [false, false],
      callback_due: [Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false))],
      fail_snapshot_signal: [Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false))],
      signals: Arc::new(Mutex::new(Vec::new())),
      teardown_fails: false,
      first_behavior: String::new(),
      teardown: TeardownLog::default(),
      next_val: 1,
    }
  }

  fn setup_world(&mut self, optional_snap: bool, backoff: bool, seeded: usize, delete_events: bool) {
    self.optional_snap = optional_snap;
    self.backoff = backoff;
    self.seeded = seeded;
    self.delete_events = delete_events;
    let j = self.journal.clone();
    let s = self.snaps.clone();
    let breaker = CircuitBreakerSettings::new(10, NO_CALL_TIMEOUT, NO_CALL_TIMEOUT);
    let journal_plugin = PluginSettings::new(move |_, _| {
      let j = j.clone();
      Ok(AsyncWriteJournal::props(move || j.clone()))
    })
    .with_journal(
      JournalSettings::new().with_recovery_event_timeout(self.recovery_timeout).with_circuit_breaker(breaker),
    );
    let snapshot_plugin = PluginSettings::new(move |_, _| {
      let s = s.clone();
      Ok(SnapshotStore::props(move || s.clone()))
    })
    .with_snapshot_store(
      SnapshotStoreSettings::new().with_snapshot_is_optional(optional_snap).with_circuit_breaker(breaker),
    );
    let persistence = PersistenceSetup::new()
      .with_plugin(JOURNAL_ID, journal_plugin)
      .with_default_journal(JOURNAL_ID)
      .with_plugin(SNAPSHOT_ID, snapshot_plugin)
      .with_default_snapshot_store(SNAPSHOT_ID)
      .with_max_concurrent_recoveries(1);
    let host = (self.start_host)(persistence);

    // Seed entity 0 before enabling gates so recovery observes seeded events cleanly.
    if seeded > 0 {
      let seed_cfg = EventSourcedEffectorConfig::new(
        PIDS[0],
        || State(Vec::new(), PhantomData),
        |mut st: State, ev: &Event| {
          st.0.push(ev.0);
          st
        },
        IdAdapter,
      )
      .with_recovery(Recovery::None);
      let last = seeded as u64;
      let seeding = EventSourcedEffector::behavior(seed_cfg, move |_, _, eff| {
        Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Cmd>, cmd: Cmd| match cmd {
          | Cmd::Add(v) => eff.persist_event(ctx, Event(v, PhantomData), move |_, event| {
            Ok(if event.0 == last { Behaviors::stopped() } else { Behaviors::same() })
          }),
          | Cmd::AddBatch(_) | Cmd::Read => Ok(Behaviors::same()),
        }))
      });
      let seeder = host.spawn(seeding, "seeder");
      for v in 1..=last {
        seeder.tell(Cmd::Add(v));
      }
      host.wait_for_end(&seeder);
    }

    self.journal.read_gate.set_hold(true);
    self.journal.write_gate.set_hold(true);
    self.snaps.load_gate.set_hold(true);
    self.snaps.save_gate.set_hold(true);
    self.host = Some(host);
    self.listen_to_teardown_errors();
  }

  fn host(&self) -> &Host {
    self.host.as_ref().expect("Init comes first")
  }

  /// Notes the errors of the teardown handlers that the system logs.
  fn listen_to_teardown_errors(&self) {
    let system = self.host().system().classic().downgrade();
    let log = Arc::clone(&self.teardown);
    let listener = system.function_ref("teardown-errors", move |_: Option<&ClassicActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<ErrorEvent>() {
        note_teardown_error(&log, event);
      }
    });
    let system = self.host().system().classic();
    system.event_stream().subscribe(Some(listener), EventClass::of::<ErrorEvent>());
  }

  fn spawn_entity(&mut self, id: usize) {
    let host = self.host.as_ref().expect("Init comes first");
    let watched = host.spawn(Behaviors::receive_message(|()| Behaviors::stopped()), &format!("watched-{id}"));
    let watched_ref = watched.clone();
    self.watched[id] = Some(watched);
    let noted = host.spawn(Behaviors::receive_message(|()| Behaviors::stopped()), &format!("noted-{id}"));
    let (noted_ref, noted_in_handler) = (noted.clone(), noted.clone());
    self.noted[id] = Some(noted);
    let signal_len = Arc::clone(&self.signal_len[id]);

    let predicate_len = Arc::clone(&self.predicate_len[id]);
    let sigs = Arc::clone(&self.signals);
    let fail_snapshot_signal = Arc::clone(&self.fail_snapshot_signal[id]);
    let teardown_fails = self.teardown_fails;
    let mut cfg = EventSourcedEffectorConfig::new(
      PIDS[id],
      || State(Vec::new(), PhantomData),
      |mut st: State, ev: &Event| {
        st.0.push(ev.0);
        st
      },
      IdAdapter,
    )
    .with_stash_capacity(NonZeroU64::new(3).expect("non-zero"))
    .with_snapshot_adapter(CsvAdapter(Arc::clone(&self.state_len[id])))
    .with_retention(RetentionCriteria::snapshot_every(2, 1, self.delete_events).expect("valid"))
    .with_snapshot_when(move |state, _, _| {
      predicate_len.store(state.0.len(), Ordering::SeqCst);
      false
    })
    .with_signal_handler(move |state, sig| match sig {
      | EffectorSignal::Actor(Signal::Terminated(terminated)) if *terminated.actor_ref() == noted_in_handler => {
        signal_len.store(state.0.len(), Ordering::SeqCst);
        Ok(true)
      },
      | EffectorSignal::Actor(Signal::Terminated(_)) => {
        sigs.lock().expect("sigs").push("TerminatedDeathPact".into());
        Ok(false)
      },
      | EffectorSignal::Actor(Signal::PreRestart) if teardown_fails => {
        Err(TeardownHandlerFailed { signal: "PreRestart", id }.into())
      },
      | EffectorSignal::Actor(Signal::PostStop) if teardown_fails => {
        Err(TeardownHandlerFailed { signal: "PostStop", id }.into())
      },
      | EffectorSignal::Persistence(es) => {
        let name = match es {
          | EventSourcedSignal::RecoveryCompleted => "RecoveryCompleted",
          | EventSourcedSignal::RecoveryFailed(_) => "RecoveryFailed",
          | EventSourcedSignal::JournalPersistFailed(_) => "JournalPersistFailed",
          | EventSourcedSignal::JournalPersistRejected(_) => "JournalPersistRejected",
          | EventSourcedSignal::SnapshotCompleted(_) => "SnapshotCompleted",
          | EventSourcedSignal::DeleteEventsCompleted { .. } => "DeleteEventsCompleted",
          | EventSourcedSignal::DeleteSnapshotsCompleted(_) => "DeleteSnapshotsCompleted",
          | _ => return Ok(true),
        };
        sigs.lock().expect("sigs").push(name.into());
        if matches!(es, EventSourcedSignal::SnapshotCompleted(_)) && fail_snapshot_signal.swap(false, Ordering::SeqCst)
        {
          return Err(SignalHandlerFailed.into());
        }
        Ok(true)
      },
      | _ => Ok(true),
    });
    if self.backoff {
      cfg = cfg.with_on_persist_failure(SupervisorStrategy::restart_with_backoff(BACKOFF_DELAY, BACKOFF_DELAY, 0.0));
    }
    let rec_flag = Arc::clone(&self.recovered_once[id]);
    let st_len = Arc::clone(&self.state_len[id]);
    let reads = Arc::clone(&self.handled_reads[id]);
    let callback_due = Arc::clone(&self.callback_due[id]);
    let first_behavior = self.first_behavior.clone();
    let inner = EventSourcedEffector::behavior(cfg, move |_, state: &State, eff| {
      rec_flag.fetch_add(1, Ordering::SeqCst);
      st_len.store(state.0.len(), Ordering::SeqCst);
      let st_len = Arc::clone(&st_len);
      let reads = Arc::clone(&reads);
      callback_due.store(false, Ordering::SeqCst);
      if first_behavior != "Alive" {
        return Ok(ended_first_behavior(&first_behavior));
      }
      let callback_due = Arc::clone(&callback_due);
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Cmd>, cmd: Cmd| match cmd {
        | Cmd::Add(v) | Cmd::AddBatch(v) => {
          let is_batch = matches!(cmd, Cmd::AddBatch(_));
          let st_len = Arc::clone(&st_len);
          let eff_for_cb = eff.clone();
          let callback_due = Arc::clone(&callback_due);
          callback_due.store(true, Ordering::SeqCst);
          let on_persisted = move || {
            let len = eff_for_cb.with_state(|s| s.0.len())?;
            st_len.store(len, Ordering::SeqCst);
            callback_due.store(false, Ordering::SeqCst);
            Ok(Behaviors::same())
          };
          let event = Event(v, PhantomData);
          if is_batch {
            eff.persist_events(ctx, vec![event], move |_, _| on_persisted())
          } else {
            eff.persist_event(ctx, event, move |_, _| on_persisted())
          }
        },
        | Cmd::Read => {
          reads.fetch_add(1, Ordering::SeqCst);
          Ok(Behaviors::same())
        },
      }))
    });
    let inner = Behaviors::supervise(inner).on_failure::<SignalHandlerFailed>(SupervisorStrategy::resume());
    let entity = Behaviors::setup(move |ctx: &mut dyn ActorContext<Cmd>| {
      ctx.watch(&watched_ref);
      ctx.watch(&noted_ref);
      inner.clone()
    });
    self.actors[id] = Some(host.spawn(entity, PIDS[id]));
    host.settle();
  }

  fn is_terminated(&self, id: usize) -> bool {
    self.actors[id].as_ref().is_some_and(|actor| self.host().is_terminated(actor))
  }

  fn entity_phase(&self, id: usize) -> String {
    if self.actors[id].is_none() {
      return "NotStarted".into();
    }
    if self.is_terminated(id) {
      return "Stopped".into();
    }
    // Until the model lets the delay pass, also when a real clock was faster.
    if self.backing_off[id] {
      return "BackingOff".into();
    }
    let pid = PIDS[id];
    if self.snaps.load_gate.has_pending_for(pid) {
      return "LoadSnap".into();
    }
    if self.journal.read_gate.has_pending_for(pid) {
      return "Replay".into();
    }
    if self.snaps.save_gate.has_pending_for(pid) {
      return "StoringSnap".into();
    }
    if self.journal.write_gate.has_pending_for(pid) {
      return "Persisting".into();
    }
    if self.callback_due[id].load(Ordering::SeqCst) {
      return "HeldSnap".into();
    }
    if self.recovered_once[id].load(Ordering::SeqCst) > 0 {
      return "Running".into();
    }
    "WaitPermit".into()
  }
}

impl ItfReplayDriver for FourPhaseWorld {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        let opt = pick::<bool>(step, "optionalSnap");
        let bo = pick::<bool>(step, "backoff");
        let seeded = pick::<usize>(step, "seeded");
        let del = pick::<bool>(step, "deleteEvents");
        self.teardown_fails = pick::<bool>(step, "teardownFails");
        self.first_behavior = pick::<String>(step, "firstBehavior");
        self.setup_world(opt, bo, seeded, del);
      },
      | "Start" => self.spawn_entity(pick::<usize>(step, "id")),
      | "SnapLoadOk" => {
        let id = pick::<usize>(step, "id");
        self.snaps.load_gate.release_for(PIDS[id], Reply::Ok);
        self.host().settle();
      },
      | "SnapLoadFail" => {
        let id = pick::<usize>(step, "id");
        self.snaps.load_gate.release_for(PIDS[id], Reply::Fail);
        self.host().settle();
        self.backing_off[id] = self.backoff && !self.optional_snap;
      },
      | "ReplayOk" => {
        let id = pick::<usize>(step, "id");
        self.journal.read_gate.release_for(PIDS[id], Reply::Ok);
        self.host().settle();
      },
      | "RecoveryTimeout" => {
        let id = pick::<usize>(step, "id");
        self.host().time_passes(self.recovery_timeout + Duration::from_secs(1));
        self.snaps.load_gate.discard_for(PIDS[id]);
        self.journal.read_gate.discard_for(PIDS[id]);
        self.backing_off[id] = self.backoff;
      },
      | "RecoveryTerminated" => {
        let id = pick::<usize>(step, "id");
        self.watched[id].as_ref().expect("watched").tell(());
        self.host().settle();
        self.snaps.load_gate.discard_for(PIDS[id]);
        self.journal.read_gate.discard_for(PIDS[id]);
      },
      | "SendCmd" => {
        let id = pick::<usize>(step, "id");
        let kind = pick::<String>(step, "kind");
        let actor = self.actors[id].as_ref().expect("actor");
        match kind.as_str() {
          | "Add" => {
            let v = self.next_val;
            self.next_val += 1;
            actor.tell(Cmd::Add(v));
          },
          | "AddBatch" => {
            actor.tell(Cmd::AddBatch(self.next_val));
            self.next_val += 1;
          },
          | "Read" => {
            self.sent_reads[id] += 1;
            actor.tell(Cmd::Read);
          },
          | other => panic!("unknown cmd kind {other}"),
        }
        self.host().settle();
      },
      | "SignalDuringWrite" => {
        let id = pick::<usize>(step, "id");
        self.noted[id].take().expect("an actor that still runs").tell(());
        self.host().settle();
      },
      | "WriteOk" => {
        let id = pick::<usize>(step, "id");
        self.journal.write_gate.release_for(PIDS[id], Reply::Ok);
        self.host().settle();
      },
      | "WriteFail" => {
        let id = pick::<usize>(step, "id");
        self.journal.write_gate.release_for(PIDS[id], Reply::Fail);
        self.host().settle();
        self.backing_off[id] = self.backoff;
      },
      | "WriteReject" => {
        let id = pick::<usize>(step, "id");
        self.journal.write_gate.release_for(PIDS[id], Reply::Reject);
        self.host().settle();
      },
      | "SnapSaveOk" => {
        let id = pick::<usize>(step, "id");
        self.snaps.save_gate.release_for(PIDS[id], Reply::Ok);
        self.host().settle();
      },
      | "SnapSignalFail" => {
        let id = pick::<usize>(step, "id");
        self.fail_snapshot_signal[id].store(true, Ordering::SeqCst);
        self.snaps.save_gate.release_for(PIDS[id], Reply::Ok);
        self.host().settle();
      },
      | "BackoffElapsed" => {
        let id = pick::<usize>(step, "id");
        self.backing_off[id] = false;
        self.recovered_once[id].store(0, Ordering::SeqCst);
        self.teardown.lock().expect("teardown")[id].clear();
        self.host().time_passes(BACKOFF_DELAY + Duration::from_secs(1));
      },
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let phase = [self.entity_phase(0), self.entity_phase(1)];
    let permit_holder = if matches!(phase[0].as_str(), "LoadSnap" | "Replay") {
      0
    } else if matches!(phase[1].as_str(), "LoadSnap" | "Replay") {
      1
    } else {
      -1
    };
    let snap_seq = [0, 1].map(|i| {
      self
        .snaps
        .snapshots
        .lock()
        .expect("snaps")
        .iter()
        .filter(|s| s.persistence_id == PIDS[i])
        .map(|s| s.sequence_nr)
        .max()
        .unwrap_or(0)
    });
    let stashed_count = [0, 1].map(|i| {
      if phase[i] == "Stopped" {
        0
      } else {
        self.sent_reads[i].saturating_sub(self.handled_reads[i].load(Ordering::SeqCst))
      }
    });
    Ok(Observed {
      optional_snap: self.optional_snap,
      backoff: self.backoff,
      seeded: self.seeded,
      delete_events: self.delete_events,
      phase,
      permit_holder,
      state_len: [self.state_len[0].load(Ordering::SeqCst), self.state_len[1].load(Ordering::SeqCst)],
      snap_seq,
      deleted_events_to: *self.journal.deleted_to.lock().expect("deleted"),
      stashed_count,
      // A snapshot after a write leaves the callback of the write waiting.
      post_rec_snap: [0, 1]
        .map(|i| self.snaps.save_gate.has_pending_for(PIDS[i]) && !self.callback_due[i].load(Ordering::SeqCst)),
      loaded_snap: *self.journal.replayed_after.lock().expect("replayed after"),
      predicate_len: [0, 1].map(|i| self.predicate_len[i].load(Ordering::SeqCst)),
      signal_len: [0, 1].map(|i| self.signal_len[i].load(Ordering::SeqCst)),
      deleted_snaps_to: *self.snaps.deleted_to.lock().expect("deleted"),
      signals: self.signals.lock().expect("sigs").clone(),
      teardown_fails: self.teardown_fails,
      first_behavior: self.first_behavior.clone(),
      reached_running: [0, 1].map(|i| self.recovered_once[i].load(Ordering::SeqCst) > 0),
      teardown: self.teardown.lock().expect("teardown").each_ref().map(|errors| match errors.as_slice() {
        | [] => "None".into(),
        | errors => errors.join("+"),
      }),
    })
  }
}

impl ReplayDriver for FourPhaseWorld {}

impl Driver for FourPhaseWorld {
  type State = Observed;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl QuintState<FourPhaseWorld> for Observed {
  fn from_driver(d: &FourPhaseWorld) -> QuintResult<Self> {
    d.observe_state()
  }
}

/// The error of a failing `PreRestart` handler is caught although the entity was in `Running`.
pub(crate) fn catches_teardown_error_in_running() -> Mutant<'static> {
  Mutant {
    name: "BugCatchesTeardownErrorInRunning",
    run: "runningTeardownErrorPropagatesTest",
    edits: &[(
      "JournalPersistFailed\"),\n      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,\n      teardown' = setAt(teardown, id, failedTeardown(teardownFails, nextPhase, true)",
      "JournalPersistFailed\"),\n      teardownFails' = teardownFails, firstBehavior' = firstBehavior, reachedRunning' = reachedRunning,\n      teardown' = setAt(teardown, id, failedTeardown(teardownFails, nextPhase, false)",
    )],
    violates: ("teardownErrorFollowsRecovery", "writeFail"),
    diverges: "runningTeardownErrorPropagatesTest step 5 WriteFail.teardown: expected [\"PreRestartCaught\",\"None\"], got [\"PreRestartPropagated\",\"None\"]",
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn four_phase_replays_all_runs() {
  let runs = [
    ("permitQueueAndTransferTest", 7),
    ("optionalSnapshotFallbackTest", 4),
    ("postRecoverySnapshotNoDeleteTest", 5),
    ("retentionSnapshotAndDeleteTest", 14),
    ("snapshotDeletionWithoutEventDeletionTest", 14),
    ("restartFromSnapshotReplaysNothingTest", 10),
    ("failedSnapshotSignalHoldsEffectsTest", 11),
    ("signalDuringWriteSeesCommittedStateTest", 9),
    ("predicateSeesStateAfterEventOrBeforeBatchTest", 11),
    ("backoffPreservesStashAndRejectStopsTest", 12),
    ("recoveryTimeoutReturnsPermitTest", 4),
    ("recoveryTimeoutAndSignalDeathPactTest", 6),
    ("recoveryTeardownErrorIsCaughtTest", 9),
    ("recoveryStopTeardownErrorIsCaughtTest", 6),
    ("runningTeardownErrorPropagatesTest", 11),
    ("firstStoppedTeardownErrorPropagatesTest", 8),
    ("firstFailedTeardownErrorPropagatesTest", 8),
  ];
  replay_mbt(SPEC, &runs, FourPhaseWorld::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn four_phase_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugTwoConcurrentPermits",
      run: "permitQueueAndTransferTest",
      edits: &[(
        "lastAction' = Start({ id: id }),\n    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,\n    phase' = setAt(phase, id, if (permitHolder == -1) \"LoadSnap\" else \"WaitPermit\"),",
        "lastAction' = Start({ id: id }),\n    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,\n    phase' = setAt(phase, id, \"LoadSnap\"),",
      )],
      violates: ("permitBound", "startEntity"),
      diverges: "permitQueueAndTransferTest step 2 Start.phase: expected [\"LoadSnap\",\"LoadSnap\"], got [\"LoadSnap\",\"WaitPermit\"]",
    },
    Mutant {
      name: "BugPermitLeakOnTimeout",
      run: "recoveryTimeoutReturnsPermitTest",
      edits: &[(
        "val released = grantIfWaiting(setAt(phase, id, nextPhase), id)\n    all {\n      ENTITIES.contains(id),\n      isRecovering(phase[id]),\n      lastAction' = RecoveryTimeout({ id: id }),",
        "val released = { phases: setAt(phase, id, nextPhase), holder: -1 }\n    all {\n      ENTITIES.contains(id),\n      isRecovering(phase[id]),\n      lastAction' = RecoveryTimeout({ id: id }),",
      )],
      violates: ("noStarvedWaiter", "recoveryTimeout"),
      diverges: "recoveryTimeoutReturnsPermitTest step 3 RecoveryTimeout.permitHolder: expected -1, got 1",
    },
    Mutant {
      name: "BugRejectBacksOff",
      run: "backoffPreservesStashAndRejectStopsTest",
      edits: &[(
        "lastAction' = WriteReject({ id: id }),\n    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,\n    phase' = setAt(phase, id, \"Stopped\"),",
        "lastAction' = WriteReject({ id: id }),\n    optionalSnap' = optionalSnap, backoff' = backoff, seeded' = seeded, deleteEvents' = deleteEvents,\n    phase' = setAt(phase, id, if (backoff) \"BackingOff\" else \"Stopped\"),",
      )],
      violates: ("rejectionStops", "writeReject"),
      diverges: "backoffPreservesStashAndRejectStopsTest step 11 WriteReject.phase: expected [\"BackingOff\",\"NotStarted\"], got [\"Stopped\",\"NotStarted\"]",
    },
    Mutant {
      name: "BugDeleteExceedsSnapshot",
      run: "retentionSnapshotAndDeleteTest",
      edits: &[(
        "deletedEventsTo' = if (delUpper > 0) setAt(deletedEventsTo, id, delUpper) else deletedEventsTo,",
        "deletedEventsTo' = setAt(deletedEventsTo, id, seq + 1),",
      )],
      violates: ("deletedWithinSnapshot", "snapSaveOk"),
      diverges: "retentionSnapshotAndDeleteTest step 8 SnapSaveOk.deletedEventsTo: expected [3,0], got [0,0]",
    },
    Mutant {
      name: "BugDeletesKeptSnapshot",
      run: "snapshotDeletionWithoutEventDeletionTest",
      edits: &[("if (withEvents) upper - 1 else upper\n", "if (withEvents) upper - 1 else upper + 1\n")],
      violates: ("keptSnapshotsStay", "snapSaveOk"),
      diverges: "snapshotDeletionWithoutEventDeletionTest step 8 SnapSaveOk.deletedSnapsTo: expected [1,0], got [0,0]",
    },
    Mutant {
      name: "BugCountsEventsBeforeSnapshot",
      run: "restartFromSnapshotReplaysNothingTest",
      edits: &[("val replayed = newLen - loadedSnap[id]\n", "val replayed = newLen\n")],
      violates: ("postRecoverySnapshotNeeded", "replayOk"),
      diverges: "restartFromSnapshotReplaysNothingTest step 9 ReplayOk.phase: expected [\"StoringSnap\",\"NotStarted\"], got [\"Running\",\"NotStarted\"]",
    },
    Mutant {
      name: "BugSignalSeesUnwrittenEvent",
      run: "signalDuringWriteSeesCommittedStateTest",
      edits: &[("setAt(signalLen, id, stateLen[id]),", "setAt(signalLen, id, stateLen[id] + 1),")],
      violates: ("signalSeesCommitted", "signalDuringWrite"),
      diverges: "signalDuringWriteSeesCommittedStateTest step 7 SignalDuringWrite.signalLen: expected [2,0], got [1,0]",
    },
    Mutant {
      name: "BugBatchPredicateSeesEvent",
      run: "predicateSeesStateAfterEventOrBeforeBatchTest",
      edits: &[("stateLen[id] + 1 else stateLen[id]\n", "stateLen[id] + 1 else stateLen[id] + 1\n")],
      violates: ("predicateSeesItsState", "sendCmd"),
      diverges: "predicateSeesStateAfterEventOrBeforeBatchTest step 9 SendCmd.predicateLen: expected [3,0], got [2,0]",
    },
    Mutant {
      name: "BugSingleEventPredicateMissesEvent",
      run: "predicateSeesStateAfterEventOrBeforeBatchTest",
      edits: &[("stateLen[id] + 1 else stateLen[id]\n", "stateLen[id] else stateLen[id]\n")],
      violates: ("predicateSeesItsState", "sendCmd"),
      diverges: "predicateSeesStateAfterEventOrBeforeBatchTest step 4 SendCmd.predicateLen: expected [0,0], got [1,0]",
    },
    Mutant {
      name: "BugRunsEffectsAfterFailedSignal",
      run: "failedSnapshotSignalHoldsEffectsTest",
      edits: &[("phase' = setAt(phase, id, \"HeldSnap\"),", "phase' = setAt(phase, id, \"Running\"),")],
      violates: ("failedSignalHolds", "snapSignalFail"),
      diverges: "failedSnapshotSignalHoldsEffectsTest step 9 SnapSignalFail.phase: expected [\"Running\",\"NotStarted\"], got [\"HeldSnap\",\"NotStarted\"]",
    },
    Mutant {
      name: "BugCatchesTeardownErrorOfEndedFirstBehavior",
      run: "firstStoppedTeardownErrorPropagatesTest",
      edits: &[(
        "failedTeardown(teardownFails, myPhase, true)",
        "failedTeardown(teardownFails, myPhase, false)",
      )],
      violates: ("teardownErrorFollowsRecovery", "replayOk"),
      diverges: "firstStoppedTeardownErrorPropagatesTest step 4 ReplayOk.teardown: expected [\"None\",\"PostStopCaught\"], got [\"None\",\"PostStopPropagated\"]",
    },
    catches_teardown_error_in_running(),
    Mutant {
      name: "BugPropagatesTeardownErrorInRecovery",
      run: "recoveryTeardownErrorIsCaughtTest",
      edits: &[(
        "failedTeardown(teardownFails, \"Stopped\", false)",
        "failedTeardown(teardownFails, \"Stopped\", true)",
      )],
      violates: ("teardownErrorFollowsRecovery", "recoveryTerminated"),
      diverges: "recoveryTeardownErrorIsCaughtTest step 5 RecoveryTerminated.teardown: expected [\"PreRestartCaught\",\"PostStopPropagated\"], got [\"PreRestartCaught\",\"PostStopCaught\"]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, FourPhaseWorld::new);
}
