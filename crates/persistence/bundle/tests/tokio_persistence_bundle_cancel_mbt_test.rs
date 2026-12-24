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

//! 1:1 `quint-connect` MBT replay of `specs/interface/tokio_persistence_bundle_cancel_contract.qnt`
//! over real `TokioPersistenceBundle::recover_actor`, `TokioPersistenceBundle::persist_events`,
//! `TokioTaskSupervisor`, and `PersistentActor`, exercising in-flight future cancellation via
//! `tokio::select!` and outer `tokio::time::timeout`, verifying that two-step store writes keep
//! running to completion in the store after caller cancellation (#946, #2511), with named-divergence
//! negative controls.

use std::{
  cell::RefCell,
  collections::VecDeque,
  fmt,
  future::Future,
  io,
  num::NonZeroU32,
  path::Path,
  pin::Pin,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll},
  time::Duration,
};

use fraktor_persistence::{BundleError, StdPersistenceBundle, TokioPersistenceBundle};
use fraktor_persistence_adaptor_tokio::{
  driver::TokioDriverError, supervisor::TokioTaskSupervisor, TokioPluginRegistry,
};
use fraktor_persistence_domain::{
  effector::EffectorPhase,
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy},
};
use fraktor_persistence_kernel::lifecycle::{PersistenceConfig, PersistenceOutcome, PersistentActor};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult, WriterUuid},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Deserializer};
use tokio::{
  runtime::{Builder, Runtime},
  sync::oneshot,
  task::yield_now,
  time::timeout,
};

mod mbt_support_test;
mod persistence_bundle_stop_mbt_test;

const SPEC: &str = "specs/interface/tokio_persistence_bundle_cancel_contract.qnt";
const SEED: &str = "0x946c";
const SAMPLES: usize = 60;
const STEPS: usize = 12;

#[derive(Clone, Copy)]
enum RecoveryCancelStage {
  Snapshot,
  Highest,
  Replay,
}

enum ToggleFuture<T> {
  Ready(Option<T>),
  Pending,
}

impl<T> Unpin for ToggleFuture<T> {}

impl<T> Future for ToggleFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match this {
      | Self::Ready(val) => Poll::Ready(val.take().expect("ready once")),
      | Self::Pending => Poll::Pending,
    }
  }
}

struct TwoStepWriteArm {
  started_tx: Option<oneshot::Sender<()>>,
  release_rx: oneshot::Receiver<()>,
  done_tx: Option<oneshot::Sender<()>>,
}

struct TwoStepWriteFuture {
  inner: Arc<InMemoryJournal>,
  batches: Option<Vec<JournalWriteBatch>>,
  arm: TwoStepWriteArm,
}

impl Unpin for TwoStepWriteFuture {}

impl Future for TwoStepWriteFuture {
  type Output = WriteResult;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if let Some(tx) = this.arm.started_tx.take() {
      tx.send(()).ok();
    }
    match Pin::new(&mut this.arm.release_rx).poll(cx) {
      | Poll::Pending => Poll::Pending,
      | Poll::Ready(_) => {
        let batches = this.batches.take().expect("write batches polled once");
        let out =
          StdPersistenceBundle::sync_driver().drive(this.inner.write_messages(batches)).expect("in-memory write");
        if let Some(done) = this.arm.done_tx.take() {
          done.send(()).ok();
        }
        Poll::Ready(out)
      },
    }
  }
}

enum JournalWriteFuture {
  Ready(Option<WriteResult>),
  Pending,
  TwoStep(TwoStepWriteFuture),
}

impl Unpin for JournalWriteFuture {}

impl Future for JournalWriteFuture {
  type Output = WriteResult;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    match self.get_mut() {
      | Self::Ready(val) => Poll::Ready(val.take().expect("ready once")),
      | Self::Pending => Poll::Pending,
      | Self::TwoStep(fut) => Pin::new(fut).poll(cx),
    }
  }
}

#[derive(Clone, Default)]
struct FaultFlags {
  stall_snapshot: Arc<AtomicBool>,
  stall_highest: Arc<AtomicBool>,
  stall_replay: Arc<AtomicBool>,
  commit_then_stall_write: Arc<AtomicBool>,
  next_two_step_write: Arc<Mutex<Option<TwoStepWriteArm>>>,
}

impl FaultFlags {
  fn clear_all(&self) {
    self.stall_snapshot.store(false, Ordering::SeqCst);
    self.stall_highest.store(false, Ordering::SeqCst);
    self.stall_replay.store(false, Ordering::SeqCst);
    self.commit_then_stall_write.store(false, Ordering::SeqCst);
    *self.next_two_step_write.lock().expect("lock") = None;
  }

  fn arm_two_step_write(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>, oneshot::Receiver<()>) {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    *self.next_two_step_write.lock().expect("lock") =
      Some(TwoStepWriteArm { started_tx: Some(started_tx), release_rx, done_tx: Some(done_tx) });
    (started_rx, release_tx, done_rx)
  }
}

struct ControllableJournal {
  inner: Arc<InMemoryJournal>,
  flags: FaultFlags,
}

impl ControllableJournal {
  fn new(inner: Arc<InMemoryJournal>, flags: FaultFlags) -> Self {
    Self { inner, flags }
  }
}

impl JournalPort for ControllableJournal {
  type DeleteFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = ToggleFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = ToggleFuture<Result<(), JournalError>>;
  type WriteFuture<'a> = JournalWriteFuture;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    if let Some(arm) = self.flags.next_two_step_write.lock().expect("lock").take() {
      return JournalWriteFuture::TwoStep(TwoStepWriteFuture {
        inner: Arc::clone(&self.inner),
        batches: Some(batches),
        arm,
      });
    }
    let out = StdPersistenceBundle::sync_driver().drive(self.inner.write_messages(batches)).expect("in-memory write");
    if self.flags.commit_then_stall_write.load(Ordering::SeqCst) {
      return JournalWriteFuture::Pending;
    }
    JournalWriteFuture::Ready(Some(out))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    if self.flags.stall_replay.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
      .expect("in-memory replay");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_messages_to(persistence_id, to_sequence_nr))
      .expect("in-memory delete");
    ToggleFuture::Ready(Some(out))
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    if self.flags.stall_highest.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr))
      .expect("in-memory highest");
    ToggleFuture::Ready(Some(out))
  }
}

struct ControllableSnapshotStore {
  inner: InMemorySnapshotStore,
  flags: FaultFlags,
}

impl ControllableSnapshotStore {
  fn new(flags: FaultFlags) -> Self {
    Self { inner: InMemorySnapshotStore::new(), flags }
  }
}

impl SnapshotStorePort for ControllableSnapshotStore {
  type DeleteFuture<'a> = ToggleFuture<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = ToggleFuture<Result<(), SnapshotError>>;
  type LoadFuture<'a> = ToggleFuture<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = ToggleFuture<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    if self.flags.stall_snapshot.load(Ordering::SeqCst) {
      return ToggleFuture::Pending;
    }
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.load_snapshot(persistence_id, criteria))
      .expect("in-memory snapshot load");
    ToggleFuture::Ready(Some(out))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let out =
      StdPersistenceBundle::sync_driver().drive(self.inner.save_snapshot(snapshot)).expect("in-memory snapshot save");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_snapshot(persistence_id, sequence_nr, timestamp_millis))
      .expect("in-memory snapshot delete");
    ToggleFuture::Ready(Some(out))
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let out = StdPersistenceBundle::sync_driver()
      .drive(self.inner.delete_snapshots(persistence_id, criteria))
      .expect("in-memory snapshot delete many");
    ToggleFuture::Ready(Some(out))
  }
}

fn event_rec(payload: &[u8]) -> JournalRecord {
  JournalRecord {
    persistence_id: "bundle-cancel".into(),
    sequence_nr: 0,
    payload: payload.to_vec(),
    serializer_id: 1,
    manifest: "evt".into(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 100,
    tags: Vec::new(),
    deleted: false,
  }
}

fn writer(number: u64) -> WriterUuid {
  WriterUuid::new(format!("writer-{number}")).expect("not empty")
}

/// Restarts the actor as `writer` if there is one, and starts it otherwise.
async fn recover_or_restart(
  supervisor: &mut TokioTaskSupervisor<TokioPluginRegistry>,
  config: &PersistenceConfig,
  actor: &mut PersistentActor<String>,
  writer: Option<WriterUuid>,
) -> Result<Vec<PersistenceOutcome<String>>, BundleError<String, TokioDriverError>> {
  let Some(writer) = writer else {
    return TokioPersistenceBundle::recover_actor(supervisor, config, actor).await;
  };
  let restarted = TokioPersistenceBundle::restart_actor(supervisor, config, actor, writer).await?;
  Ok(restarted.expect("a pending restart"))
}

fn phase_name(phase: EffectorPhase) -> &'static str {
  match phase {
    | EffectorPhase::Recovering { .. } => "recovering",
    | EffectorPhase::Ready => "ready",
    | EffectorPhase::Persisting { .. } => "persisting",
    | EffectorPhase::Stopping => "stopping",
    | EffectorPhase::Stopped => "stopped",
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokioBundleCancelState {
  phase: String,
  session_id: i64,
  last_seq_nr: i64,
  journal_high: i64,
  store_pending_writes: i64,
  dropped_store_writes: i64,
  write_retries: i64,
  awaiting_backoff: bool,
  late_replies_rejected: i64,
  rejected_persists: i64,
  interrupted_unresolved: bool,
}

struct TokioBundleCancelMbt {
  runtime: Runtime,
  config: PersistenceConfig,
  flags: FaultFlags,
  journal: Arc<InMemoryJournal>,
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  actor: PersistentActor<String>,
  pending_writes: VecDeque<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
  write_retries: i64,
  awaiting_backoff: bool,
  late_replies_rejected: i64,
  rejected_persists: i64,
}

impl TokioBundleCancelMbt {
  fn new() -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("tokio runtime");
    let mut mbt = Self::build_fresh(runtime);
    mbt.reset();
    mbt
  }

  fn build_fresh(runtime: Runtime) -> Self {
    let mut config = PersistenceConfig::new("bundle-cancel".into());
    let backoff = JournalFailureBackoff::new(Duration::from_millis(1), Duration::from_millis(1)).expect("valid delays");
    let backoff = backoff.with_max_restarts(NonZeroU32::new(2).expect("positive"));
    config.journal_failure_policy = JournalFailurePolicy::RestartWithBackoff(backoff);
    config.replay_page_size = 1;
    let flags = FaultFlags::default();
    let journal = Arc::new(InMemoryJournal::new());
    let supervisor = Self::make_supervisor(&runtime, Arc::clone(&journal), flags.clone());
    let actor = TokioPersistenceBundle::persistent_actor::<String>(config.clone(), writer(1));
    Self {
      runtime,
      config,
      flags,
      journal,
      supervisor,
      actor,
      pending_writes: VecDeque::new(),
      write_retries: 0,
      awaiting_backoff: false,
      late_replies_rejected: 0,
      rejected_persists: 0,
    }
  }

  fn make_supervisor(
    runtime: &Runtime,
    journal: Arc<InMemoryJournal>,
    flags: FaultFlags,
  ) -> TokioTaskSupervisor<TokioPluginRegistry> {
    let j_id = PersistencePluginId::new("tokio.cancel.journal").expect("journal id");
    let s_id = PersistencePluginId::new("tokio.cancel.snapshot").expect("snapshot id");
    let mut registry = TokioPersistenceBundle::plugin_registry();
    registry.register_journal(j_id.clone(), ControllableJournal::new(journal, flags.clone()));
    registry.set_default_journal(j_id);
    registry.register_snapshot_store(s_id.clone(), ControllableSnapshotStore::new(flags));
    registry.set_default_snapshot_store(s_id);
    let driver = TokioPersistenceBundle::tokio_driver_with_timeout(dilated(Duration::from_secs(5)));
    let _guard = runtime.enter();
    TokioPersistenceBundle::task_supervisor(registry, driver)
  }

  fn reset(&mut self) {
    self.pending_writes.clear();
    self.flags = FaultFlags::default();
    self.journal = Arc::new(InMemoryJournal::new());
    self.supervisor = Self::make_supervisor(&self.runtime, Arc::clone(&self.journal), self.flags.clone());
    self.actor = TokioPersistenceBundle::persistent_actor::<String>(self.config.clone(), writer(1));
    self.write_retries = 0;
    self.awaiting_backoff = false;
    self.late_replies_rejected = 0;
    self.rejected_persists = 0;
  }

  fn read_journal_high(&self) -> i64 {
    StdPersistenceBundle::sync_driver()
      .drive(self.journal.read_highest_sequence_nr("bundle-cancel", 0))
      .expect("driver")
      .expect("highest") as i64
  }

  fn snapshot(&self) -> TokioBundleCancelState {
    TokioBundleCancelState {
      phase: phase_name(self.actor.phase()).into(),
      session_id: self.actor.session_id() as i64,
      last_seq_nr: self.actor.last_sequence_nr() as i64,
      journal_high: self.read_journal_high(),
      store_pending_writes: self.pending_writes.len() as i64,
      dropped_store_writes: 0,
      write_retries: self.write_retries,
      awaiting_backoff: self.awaiting_backoff,
      late_replies_rejected: self.late_replies_rejected,
      rejected_persists: self.rejected_persists,
      interrupted_unresolved: false,
    }
  }

  /// Each write session gets its own writer.
  fn next_writer(&self) -> u64 {
    self.actor.session_id() + 1
  }

  fn do_recover_complete(&mut self) {
    self.flags.clear_all();
    let restarts = self.actor.pending_restart().is_some();
    let writer = writer(self.next_writer());
    let (supervisor, config, actor) = (&mut self.supervisor, &self.config, &mut self.actor);
    self
      .runtime
      .block_on(recover_or_restart(supervisor, config, actor, restarts.then_some(writer)))
      .expect("the recovery should succeed");
    self.awaiting_backoff = false;
  }

  fn do_recover_cancel(&mut self, stage: RecoveryCancelStage) {
    self.flags.clear_all();
    match stage {
      | RecoveryCancelStage::Snapshot => self.flags.stall_snapshot.store(true, Ordering::SeqCst),
      | RecoveryCancelStage::Highest => self.flags.stall_highest.store(true, Ordering::SeqCst),
      | RecoveryCancelStage::Replay => self.flags.stall_replay.store(true, Ordering::SeqCst),
    }
    let old_session = self.actor.session_id();
    let restarts = self.actor.pending_restart().is_some();
    let writer = writer(self.next_writer());
    let supervisor = &mut self.supervisor;
    let config = &self.config;
    let actor = &mut self.actor;
    self.runtime.block_on(async {
      tokio::select! {
        biased;
        res = recover_or_restart(supervisor, config, actor, restarts.then_some(writer)) => {
          panic!("stalled recovery unexpectedly completed: {res:?}");
        }
        () = yield_now() => {}
      }
    });
    self.flags.clear_all();
    self.awaiting_backoff = false;
    let journal_high = self.read_journal_high() as u64;
    let (late_out, late_cmds) = match stage {
      | RecoveryCancelStage::Snapshot => self.actor.on_snapshot_loaded(old_session, Ok(None)),
      | RecoveryCancelStage::Highest => self.actor.on_highest_sequence_nr(old_session, Ok(journal_high)),
      | RecoveryCancelStage::Replay => self.actor.on_replay_page(old_session, 1, Ok(Vec::new())),
    };
    if late_out.is_empty() && late_cmds.is_empty() {
      self.late_replies_rejected += 1;
    }
  }

  fn do_persist_ok(&mut self) {
    self.flags.clear_all();
    let outcome = self
      .runtime
      .block_on(TokioPersistenceBundle::persist_events(
        &mut self.supervisor,
        &self.config,
        &mut self.actor,
        vec![event_rec(b"ok")],
      ))
      .expect("driver ok")
      .expect("persist ok");
    assert_eq!(outcome.outcomes.len(), 1);
    self.write_retries = 0;
  }

  fn do_persist_cancel(&mut self, committed: bool) {
    self.flags.clear_all();
    let old_session = self.actor.session_id();
    if committed {
      self.flags.commit_then_stall_write.store(true, Ordering::SeqCst);
      let supervisor = &mut self.supervisor;
      let config = &self.config;
      let actor = &mut self.actor;
      self.runtime.block_on(async {
        let elapsed = timeout(
          dilated(Duration::from_millis(15)),
          TokioPersistenceBundle::persist_events(supervisor, config, actor, vec![event_rec(b"cancelled-commit")]),
        )
        .await;
        assert!(elapsed.is_err(), "outer timeout should cancel stalled write");
      });
    } else {
      let (started_rx, release_tx, done_rx) = self.flags.arm_two_step_write();
      let supervisor = &mut self.supervisor;
      let config = &self.config;
      let actor = &mut self.actor;
      self.runtime.block_on(async {
        tokio::select! {
          biased;
          res = TokioPersistenceBundle::persist_events(
            supervisor,
            config,
            actor,
            vec![event_rec(b"cancelled-uncommitted")],
          ) => {
            panic!("stalled persist_events unexpectedly completed: {res:?}");
          }
          started = started_rx => {
            started.expect("two-step write must enter the store before caller cancellation");
          }
        }
      });
      self.pending_writes.push_back((release_tx, done_rx));
    }
    self.flags.clear_all();
    if self.actor.phase() == EffectorPhase::Stopping {
      self.write_retries += 1;
      self.awaiting_backoff = true;
    } else {
      self.awaiting_backoff = false;
    }
    let (late_out, late_cmds) = self.actor.on_write_result(old_session, 1, Ok(vec![Ok(())]));
    if late_out.is_empty() && late_cmds.is_empty() {
      self.late_replies_rejected += 1;
    }
  }

  fn do_store_finishes_write(&mut self) {
    let (release_tx, done_rx) = self.pending_writes.pop_front().expect("a pending store write");
    release_tx.send(()).expect("store write future must stay alive after caller cancellation");
    self.runtime.block_on(done_rx).expect("store write future must finish committing");
  }

  fn do_persist_while_not_ready_rejected(&mut self) {
    self.flags.clear_all();
    let res = self
      .runtime
      .block_on(TokioPersistenceBundle::persist_events(
        &mut self.supervisor,
        &self.config,
        &mut self.actor,
        vec![event_rec(b"rejected")],
      ))
      .expect_err("an actor that does not run refuses to persist");
    assert!(matches!(res, BundleError::RestartPending(_) | BundleError::Stopped));
    self.rejected_persists += 1;
  }

  fn do_mark_terminated(&mut self) {
    assert!(self.actor.mark_terminated().is_some());
    self.awaiting_backoff = false;
  }
}

impl ReplayDriver for TokioBundleCancelMbt {
  type State = TokioBundleCancelState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init"
      | "initStrandedPersistCancel"
      | "initStrandedRecoveryCancel"
      | "initEagerCommitOnCancel"
      | "initDropsStoreOnCancel" => self.reset(),
      | "recoverComplete" => self.do_recover_complete(),
      | "recoverCancelSnapshot" => self.do_recover_cancel(RecoveryCancelStage::Snapshot),
      | "recoverCancelHighest" => self.do_recover_cancel(RecoveryCancelStage::Highest),
      | "recoverCancelReplay" => self.do_recover_cancel(RecoveryCancelStage::Replay),
      | "persistOk" => self.do_persist_ok(),
      | "persistCancelUncommitted" => self.do_persist_cancel(false),
      | "persistCancelCommitted" => self.do_persist_cancel(true),
      | "storeFinishesWrite" => self.do_store_finishes_write(),
      | "persistWhileNotReadyRejected" => self.do_persist_while_not_ready_rejected(),
      | "markTerminated" => self.do_mark_terminated(),
      | unknown => return Err(io::Error::other(format!("unexpected Quint action `{unknown}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.snapshot())
  }
}

impl State<TokioBundleCancelMbt> for TokioBundleCancelState {
  fn from_driver(driver: &TokioBundleCancelMbt) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for TokioBundleCancelMbt {
  type State = TokioBundleCancelState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  field: &'static str,
  model: String,
  rust: String,
}

fn first_diff(action: &str, model: &TokioBundleCancelState, rust: &TokioBundleCancelState) -> Option<Divergence> {
  if model.store_pending_writes != rust.store_pending_writes {
    return Some(Divergence {
      action: action.into(),
      field: "storePendingWrites",
      model: model.store_pending_writes.to_string(),
      rust: rust.store_pending_writes.to_string(),
    });
  }
  if model.last_seq_nr != rust.last_seq_nr {
    return Some(Divergence {
      action: action.into(),
      field: "lastSeqNr",
      model: model.last_seq_nr.to_string(),
      rust: rust.last_seq_nr.to_string(),
    });
  }
  if model.phase != rust.phase {
    return Some(Divergence {
      action: action.into(),
      field: "phase",
      model: model.phase.clone(),
      rust: rust.phase.clone(),
    });
  }
  if model.session_id != rust.session_id {
    return Some(Divergence {
      action: action.into(),
      field: "sessionId",
      model: model.session_id.to_string(),
      rust: rust.session_id.to_string(),
    });
  }
  if model != rust {
    return Some(Divergence {
      action: action.into(),
      field: "state",
      model: format!("{model:?}"),
      rust: format!("{rust:?}"),
    });
  }
  None
}

#[derive(Default)]
struct Observation {
  action: String,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
}

struct ObservedState {
  state: Option<TokioBundleCancelState>,
  observation: Option<Rc<RefCell<Observation>>>,
}

impl fmt::Debug for ObservedState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.state.fmt(f)
  }
}

impl<'de> Deserialize<'de> for ObservedState {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    TokioBundleCancelState::deserialize(deserializer).map(|state| Self { state: Some(state), observation: None })
  }
}

impl PartialEq for ObservedState {
  fn eq(&self, other: &Self) -> bool {
    let (model, implementation) = if self.observation.is_some() { (other, self) } else { (self, other) };
    if let (Some(model_state), Some(impl_state), Some(observation)) =
      (&model.state, &implementation.state, implementation.observation.as_ref())
    {
      let mut obs = observation.borrow_mut();
      if !obs.trace_diverged {
        if let Some(div) = first_diff(&obs.action, model_state, impl_state) {
          obs.divergences.push(div);
          obs.trace_diverged = true;
        }
      }
    }
    true
  }
}

struct ObservingDriver {
  inner: TokioBundleCancelMbt,
  observation: Rc<RefCell<Observation>>,
}

impl ReplayDriver for ObservingDriver {
  type State = ObservedState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    let should_run = {
      let mut obs = self.observation.borrow_mut();
      if matches!(
        action,
        "init"
          | "initStrandedPersistCancel"
          | "initStrandedRecoveryCancel"
          | "initEagerCommitOnCancel"
          | "initDropsStoreOnCancel"
      ) {
        obs.trace_diverged = false;
      }
      if obs.trace_diverged {
        false
      } else {
        obs.action = action.to_owned();
        true
      }
    };
    if should_run {
      ReplayDriver::step(&mut self.inner, step)?;
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    if self.observation.borrow().trace_diverged {
      return Ok(ObservedState { state: None, observation: Some(Rc::clone(&self.observation)) });
    }
    Ok(ObservedState { state: Some(self.inner.snapshot()), observation: Some(Rc::clone(&self.observation)) })
  }
}

impl Driver for ObservingDriver {
  type State = ObservedState;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ObservingDriver> for ObservedState {
  fn from_driver(driver: &ObservingDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn replay_mutant(name: &str, init_action: &str) -> Vec<Divergence> {
  let observation = Rc::new(RefCell::new(Observation::default()));
  let observer = ObservingDriver { inner: TokioBundleCancelMbt::new(), observation: Rc::clone(&observation) };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("tokio_persistence_bundle_cancel/{init_action}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observer)
    },
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: format!("tokio_persistence_bundle_cancel_{name}"),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("tokio_persistence_bundle_cancel".into()),
          init: Some(init_action.into()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.into(),
        },
      };
      run_test(observer, cfg)
    },
  };
  outcome.unwrap_or_else(|err| panic!("mutant `{name}` runner error: {err:#}"));
  let found = observation.borrow().divergences.clone();
  assert!(!found.is_empty(), "mutant `{name}` produced zero divergences");
  found
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_persistence_bundle_cancel_matches_quint_spec() {
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_entry(
      Path::new(env!("CARGO_MANIFEST_DIR")),
      "tokio_persistence_bundle_cancel/init",
      TokioBundleCancelMbt::new(),
    ),
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: "tokio_persistence_bundle_cancel".into(),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("tokio_persistence_bundle_cancel".into()),
          init: None,
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.into(),
        },
      };
      run_test(TokioBundleCancelMbt::new(), cfg)
    },
  };
  outcome.unwrap_or_else(|err| panic!("positive quint-connect replay failed: {err:#}"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_persistence_bundle_cancel_rejects_mutants() {
  for stranded_persist in replay_mutant("stranded-persist-cancel", "initStrandedPersistCancel") {
    assert!(
      matches!(stranded_persist.action.as_str(), "persistCancelUncommitted" | "persistCancelCommitted"),
      "unexpected action for stranded-persist mutant: {stranded_persist:?}"
    );
    assert_eq!(
      (stranded_persist.field, stranded_persist.model.as_str(), stranded_persist.rust.as_str()),
      ("phase", "persisting", "stopping"),
      "stranded-persist mutant mismatch: {stranded_persist:?}"
    );
  }

  for stranded_recovery in replay_mutant("stranded-recovery-cancel", "initStrandedRecoveryCancel") {
    assert!(
      matches!(
        stranded_recovery.action.as_str(),
        "recoverCancelSnapshot" | "recoverCancelHighest" | "recoverCancelReplay"
      ),
      "unexpected action for stranded-recovery mutant: {stranded_recovery:?}"
    );
    assert_eq!(
      (stranded_recovery.field, stranded_recovery.model.as_str(), stranded_recovery.rust.as_str()),
      ("phase", "recovering", "stopped"),
      "stranded-recovery mutant mismatch: {stranded_recovery:?}"
    );
  }

  for eager_commit in replay_mutant("eager-commit-on-cancel", "initEagerCommitOnCancel") {
    assert!(
      matches!(eager_commit.action.as_str(), "persistCancelUncommitted" | "persistCancelCommitted"),
      "unexpected action for eager-commit mutant: {eager_commit:?}"
    );
    assert_eq!(eager_commit.field, "lastSeqNr", "eager-commit mutant should diverge on lastSeqNr: {eager_commit:?}");
    assert_ne!(
      eager_commit.model, eager_commit.rust,
      "eager-commit mutant model and rust lastSeqNr must differ: {eager_commit:?}"
    );
  }

  for drops_store in replay_mutant("drops-store-on-cancel", "initDropsStoreOnCancel") {
    assert_eq!(
      drops_store.action, "persistCancelUncommitted",
      "unexpected action for drops-store mutant: {drops_store:?}"
    );
    assert_eq!(
      (drops_store.field, drops_store.model.as_str(), drops_store.rust.as_str()),
      ("storePendingWrites", "0", "1"),
      "drops-store mutant mismatch: {drops_store:?}"
    );
  }
}
