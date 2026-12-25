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

//! 1:1 `quint-connect` MBT replay of `specs/interface/persistence_tokio_driver_contract.qnt` over real
//! `TokioDriver`, `TokioPluginRegistry`, and `TokioTaskSupervisor` across direct and
//! registry routes, with named-divergence negative controls (#946).

use std::{
  cell::RefCell,
  collections::BTreeMap,
  fmt,
  future::{ready, Future, Ready},
  io,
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

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskReply, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_kernel::replay::collect_replay;
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  registry::ErasedJournal,
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Deserializer};
use tokio::{
  runtime::{Builder, Handle, Runtime},
  sync::{oneshot, Notify},
  task::yield_now,
  time::timeout,
};

const SPEC: &str = "specs/interface/persistence_tokio_driver_contract.qnt";
const SEED: &str = "0x946";
const SAMPLES: usize = 60;
const STEPS: usize = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
  Direct,
  Registry,
}

enum GatedFuture<T: Send + 'static> {
  Lazy {
    handle: Handle,
    gate: Option<Arc<Notify>>,
    panic_flag: Arc<AtomicBool>,
    work: Option<Box<dyn FnOnce() -> T + Send + 'static>>,
  },
  Running(oneshot::Receiver<T>),
  Done,
}

impl<T: Send + 'static> Unpin for GatedFuture<T> {}

impl<T: Send + 'static> Future for GatedFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if let Self::Lazy { handle, gate, panic_flag, work } = this {
      let job = work.take().expect("job once");
      let gate_opt = gate.take();
      let panic_ref = Arc::clone(panic_flag);
      let (tx, rx) = oneshot::channel();
      drop(handle.spawn(async move {
        yield_now().await;
        if let Some(notify) = gate_opt {
          notify.notified().await;
        }
        assert!(!panic_ref.swap(false, Ordering::SeqCst), "mbt injected worker panic");
        drop(tx.send(job()));
      }));
      *this = Self::Running(rx);
    }
    match this {
      | Self::Running(rx) => match Pin::new(rx).poll(cx) {
        | Poll::Ready(Ok(val)) => {
          *this = Self::Done;
          Poll::Ready(val)
        },
        | Poll::Ready(Err(_)) => {
          *this = Self::Done;
          panic!("gated worker aborted");
        },
        | Poll::Pending => Poll::Pending,
      },
      | Self::Done => panic!("polled after completion"),
      | Self::Lazy { .. } => panic!("invalid lazy poll"),
    }
  }
}

struct GateControl {
  notify: Arc<Notify>,
  panic: Arc<AtomicBool>,
}

type ControlSlot = Arc<Mutex<Option<GateControl>>>;

/// Writes and highest-sequence reads take their control from separate slots, so a timed-out read
/// that reaches the journal late cannot take the control armed for the next write.
#[derive(Clone)]
struct MbtJournal {
  handle: Handle,
  rows: Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>,
  write_control: ControlSlot,
  read_control: ControlSlot,
  write_control_taken: Arc<Notify>,
}

impl MbtJournal {
  fn seeded(handle: Handle) -> Self {
    let rows = vec![record(1, "A"), record(2, "A"), record(2, "B"), record(3, "B")];
    let mut map = BTreeMap::new();
    map.insert("orders".to_owned(), rows);
    Self {
      handle,
      rows: Arc::new(Mutex::new(map)),
      write_control: ControlSlot::default(),
      read_control: ControlSlot::default(),
      write_control_taken: Arc::new(Notify::new()),
    }
  }

  fn arm_control(slot: &ControlSlot) -> (Arc<Notify>, Arc<AtomicBool>) {
    let notify = Arc::new(Notify::new());
    let panic = Arc::new(AtomicBool::new(false));
    *slot.lock().expect("control") = Some(GateControl { notify: Arc::clone(&notify), panic: Arc::clone(&panic) });
    (notify, panic)
  }

  fn clear_read_control(&self) {
    if let Some(ctrl) = self.read_control.lock().expect("control").take() {
      ctrl.notify.notify_one();
    }
  }

  fn take_control(slot: &ControlSlot) -> (Option<Arc<Notify>>, Arc<AtomicBool>) {
    match slot.lock().expect("control").take() {
      | Some(ctrl) => (Some(ctrl.notify), ctrl.panic),
      | None => (None, Arc::new(AtomicBool::new(false))),
    }
  }
}

impl JournalPort for MbtJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = GatedFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = GatedFuture<Result<(), JournalError>>;
  type WriteFuture<'a> = GatedFuture<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let (gate, panic_flag) = Self::take_control(&self.write_control);
    if gate.is_some() {
      self.write_control_taken.notify_one();
    }
    let count = batches.len();
    GatedFuture::Lazy {
      handle: self.handle.clone(),
      gate,
      panic_flag,
      work: Some(Box::new(move || Ok(vec![Ok(()); count]))),
    }
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let pid = persistence_id.to_owned();
    let rows = Arc::clone(&self.rows);
    GatedFuture::Lazy {
      handle: self.handle.clone(),
      gate: None,
      panic_flag: Arc::new(AtomicBool::new(false)),
      work: Some(Box::new(move || {
        let mut events = rows.lock().expect("rows").get(&pid).cloned().unwrap_or_default();
        events.retain(|r| (from_sequence_nr..=to_sequence_nr).contains(&r.sequence_nr));
        events.into_iter().take(max as usize).try_for_each(recovery_callback)
      })),
    }
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    let (gate, panic_flag) = Self::take_control(&self.read_control);
    GatedFuture::Lazy { handle: self.handle.clone(), gate, panic_flag, work: Some(Box::new(|| Ok(3))) }
  }
}

fn record(seq: u64, writer: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: "orders".into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "mbt".into(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 10,
    tags: Vec::new(),
    deleted: false,
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokioDriverState {
  session_id: i64,
  task_phase: String,
  active_session: i64,
  deliveries: i64,
  has_stale_write: bool,
  accepted_late_writes: i64,
  rejected_late_writes: i64,
  next_number: i64,
  delivered_rows: i64,
  last_batch: String,
  saw_boundary_writer: bool,
}

struct TokioDriverMbt {
  route: Route,
  runtime: Runtime,
  plugin_id: PersistencePluginId,
  journal: MbtJournal,
  direct_driver: TokioDriver,
  registry: TokioPluginRegistry,
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  active_gate: Option<(Arc<Notify>, Arc<AtomicBool>)>,
  active_request_id: Option<u64>,
  pending_stale_reply: Option<TokioTaskReply>,
  task_phase: String,
  active_session: i64,
  deliveries: i64,
  has_stale_write: bool,
  accepted_late_writes: i64,
  rejected_late_writes: i64,
  next_number: i64,
  delivered_rows: i64,
  last_batch: String,
  saw_boundary_writer: bool,
}

impl TokioDriverMbt {
  fn new(route: Route) -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("tokio runtime");
    let mut mbt = Self::build_fresh(route, runtime);
    mbt.reset();
    mbt
  }

  fn build_fresh(route: Route, runtime: Runtime) -> Self {
    let handle = runtime.handle().clone();
    let plugin_id = PersistencePluginId::new("tokio.mbt.journal").expect("plugin id");
    let journal = MbtJournal::seeded(handle);
    let direct_driver = TokioDriver::new().with_timeout(dilated(Duration::from_secs(5)));
    let mut registry = TokioPluginRegistry::new();
    registry.register_journal(plugin_id.clone(), journal.clone());
    registry.set_default_journal(plugin_id.clone());
    let mut sup_reg = TokioPluginRegistry::new();
    sup_reg.register_journal(plugin_id.clone(), journal.clone());
    sup_reg.set_default_journal(plugin_id.clone());
    let sup_driver =
      TokioDriver::new().with_shutdown(TokioDriverShutdown::new()).with_timeout(dilated(Duration::from_secs(5)));
    let supervisor = TokioTaskSupervisor::new(sup_reg, sup_driver);
    Self {
      route,
      runtime,
      plugin_id,
      journal,
      direct_driver,
      registry,
      supervisor,
      active_gate: None,
      active_request_id: None,
      pending_stale_reply: None,
      task_phase: "idle".into(),
      active_session: 0,
      deliveries: 0,
      has_stale_write: false,
      accepted_late_writes: 0,
      rejected_late_writes: 0,
      next_number: 1,
      delivered_rows: 0,
      last_batch: String::new(),
      saw_boundary_writer: false,
    }
  }

  fn reset(&mut self) {
    let handle = self.runtime.handle().clone();
    self.journal = MbtJournal::seeded(handle);
    self.direct_driver = TokioDriver::new().with_timeout(dilated(Duration::from_secs(5)));
    let mut registry = TokioPluginRegistry::new();
    registry.register_journal(self.plugin_id.clone(), self.journal.clone());
    registry.set_default_journal(self.plugin_id.clone());
    self.registry = registry;
    let mut sup_reg = TokioPluginRegistry::new();
    sup_reg.register_journal(self.plugin_id.clone(), self.journal.clone());
    sup_reg.set_default_journal(self.plugin_id.clone());
    let sup_driver =
      TokioDriver::new().with_shutdown(TokioDriverShutdown::new()).with_timeout(dilated(Duration::from_secs(5)));
    self.supervisor = TokioTaskSupervisor::new(sup_reg, sup_driver);
    self.active_gate = None;
    self.active_request_id = None;
    self.pending_stale_reply = None;
    self.task_phase = "idle".into();
    self.active_session = 0;
    self.deliveries = 0;
    self.has_stale_write = false;
    self.accepted_late_writes = 0;
    self.rejected_late_writes = 0;
    self.next_number = 1;
    self.delivered_rows = 0;
    self.last_batch = String::new();
    self.saw_boundary_writer = false;
  }

  fn snapshot(&self) -> TokioDriverState {
    TokioDriverState {
      session_id: self.supervisor.session_id() as i64,
      task_phase: self.task_phase.clone(),
      active_session: self.active_session,
      deliveries: self.deliveries,
      has_stale_write: self.has_stale_write,
      accepted_late_writes: self.accepted_late_writes,
      rejected_late_writes: self.rejected_late_writes,
      next_number: self.next_number,
      delivered_rows: self.delivered_rows,
      last_batch: self.last_batch.clone(),
      saw_boundary_writer: self.saw_boundary_writer,
    }
  }

  fn wait_limit() -> Duration {
    dilated(Duration::from_secs(5))
  }

  fn do_start_task(&mut self) {
    let control = MbtJournal::arm_control(&self.journal.write_control);
    let batch = JournalWriteBatch::new("orders".into(), vec![record(1, "A")]).expect("batch");
    let (session_id, req_id) = {
      let _enter = self.runtime.enter();
      self.supervisor.spawn_request(TokioPersistenceRequest::WriteMessages { plugin_id: None, batches: vec![batch] })
    };
    // Stopping a task does not wait for its worker, so every later step must find that the worker
    // has already taken this control and cannot take the next one.
    self
      .runtime
      .block_on(async { timeout(Self::wait_limit(), self.journal.write_control_taken.notified()).await })
      .expect("the write took its control");
    self.active_gate = Some(control);
    self.active_request_id = Some(req_id);
    self.active_session = session_id as i64;
    self.task_phase = "running".into();
    self.deliveries = 0;
  }

  fn block_recv_reply(&mut self) -> TokioTaskReply {
    let limit = Self::wait_limit();
    self.runtime.block_on(async { timeout(limit, self.supervisor.recv_reply()).await }).expect("wait").expect("reply")
  }

  fn block_recv_raw(&mut self) -> TokioTaskReply {
    let limit = Self::wait_limit();
    self.runtime.block_on(async { timeout(limit, self.supervisor.recv_raw()).await }).expect("wait").expect("raw")
  }

  fn do_complete_task(&mut self) {
    if let Some((gate, _)) = self.active_gate.take() {
      gate.notify_one();
    }
    let reply = self.block_recv_reply();
    assert_eq!(reply.outcome, Ok(TokioPersistenceResponse::WriteMessages(Ok(vec![Ok(())]))));
    let duplicate_accepted = self.supervisor.accept_reply(reply).is_some();
    self.deliveries += 1 + i64::from(duplicate_accepted);
    self.active_request_id = None;
    self.task_phase = "completed".into();
  }

  fn do_cancel_task(&mut self) {
    let req_id = self.active_request_id.take().expect("active request");
    assert!(self.supervisor.cancel(req_id));
    let reply = self.block_recv_reply();
    assert_eq!(reply.outcome, Err(TokioDriverError::Cancelled));
    if let Some((gate, _)) = self.active_gate.take() {
      gate.notify_one();
    }
    self.deliveries += 1;
    self.task_phase = "cancelled".into();
  }

  fn do_panic_task(&mut self) {
    if let Some((gate, panic_flag)) = self.active_gate.take() {
      panic_flag.store(true, Ordering::SeqCst);
      gate.notify_one();
    }
    let reply = self.block_recv_reply();
    assert_eq!(reply.outcome, Err(TokioDriverError::Panicked));
    self.active_request_id = None;
    self.deliveries += 1;
    self.task_phase = "panicked".into();
  }

  fn do_timeout_task(&mut self) {
    // Cancel the long-timeout gated placeholder, then run a real short-timeout supervised task.
    let old_id = self.active_request_id.take().expect("active request");
    assert!(self.supervisor.cancel(old_id));
    let cancelled = self.block_recv_reply();
    assert_eq!(cancelled.outcome, Err(TokioDriverError::Cancelled));
    if let Some((old_gate, _)) = self.active_gate.take() {
      old_gate.notify_one();
    }
    let (gate, _) = MbtJournal::arm_control(&self.journal.read_control);
    {
      let _enter = self.runtime.enter();
      self.supervisor.spawn_request_with_timeout(
        TokioPersistenceRequest::ReadHighestSequenceNr {
          plugin_id: None,
          persistence_id: "orders".into(),
          from_sequence_nr: 0,
        },
        dilated(Duration::from_millis(12)),
      );
    }
    let reply = self.block_recv_reply();
    assert_eq!(reply.outcome, Err(TokioDriverError::TimedOut));
    self.journal.clear_read_control();
    gate.notify_one();
    self.deliveries += 1;
    self.task_phase = "timedOut".into();
  }

  fn do_shutdown_driver(&mut self) {
    self.supervisor.driver().shutdown_handle().trigger();
    let reply = self.block_recv_reply();
    assert_eq!(reply.outcome, Err(TokioDriverError::Shutdown));
    if let Some((gate, _)) = self.active_gate.take() {
      gate.notify_one();
    }
    self.active_request_id = None;
    self.deliveries += 1;
    self.task_phase = "shutdown".into();
  }

  fn do_post_shutdown_rejected(&mut self) {
    let (session_id, _) = {
      let _enter = self.runtime.enter();
      self.supervisor.spawn_request(TokioPersistenceRequest::ReadHighestSequenceNr {
        plugin_id: None,
        persistence_id: "orders".into(),
        from_sequence_nr: 0,
      })
    };
    let reply = self.block_recv_reply();
    assert_eq!(reply.outcome, Err(TokioDriverError::Shutdown));
    self.active_session = session_id as i64;
    self.deliveries = 1;
    self.task_phase = "shutdown".into();
  }

  fn do_restart_session(&mut self) {
    self.supervisor.restart();
    if let Some((gate, _)) = self.active_gate.take() {
      gate.notify_one();
    }
    self.pending_stale_reply = Some(self.block_recv_raw());
    self.active_request_id = None;
    self.task_phase = "idle".into();
    self.deliveries = 0;
    self.has_stale_write = true;
  }

  fn do_late_write_reply(&mut self) {
    let raw = self.pending_stale_reply.take().expect("pending stale reply");
    self.has_stale_write = false;
    if self.supervisor.accept_reply(raw).is_some() {
      self.accepted_late_writes += 1;
    } else {
      self.rejected_late_writes += 1;
    }
  }

  fn do_read_batch(&mut self) {
    let journal: &dyn ErasedJournal = match self.route {
      | Route::Direct => &self.journal,
      | Route::Registry => self.registry.journal(&self.plugin_id).expect("registered journal"),
    };
    let from = self.next_number as u64;
    let end = (from + 1).min(3);
    let rows = self
      .runtime
      .block_on(self.direct_driver.drive(collect_replay(journal, "orders", from, end, u64::MAX)))
      .expect("drive")
      .expect("batch");
    self.next_number = end as i64 + 1;
    self.delivered_rows += rows.len() as i64;
    self.saw_boundary_writer |= rows.iter().any(|r| r.sequence_nr == 2 && r.writer_uuid == "B");
    self.last_batch = rows.iter().map(|r| format!("{}/{}", r.sequence_nr, r.writer_uuid)).collect::<Vec<_>>().join(",");
  }
}

impl ReplayDriver for TokioDriverMbt {
  type State = TokioDriverState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" | "initLateWriteAccepted" | "initDuplicateCompletion" | "initSkippedBoundaryWriter" => self.reset(),
      | "startTask" => self.do_start_task(),
      | "completeTask" => self.do_complete_task(),
      | "cancelTask" => self.do_cancel_task(),
      | "panicTask" => self.do_panic_task(),
      | "timeoutTask" => self.do_timeout_task(),
      | "shutdownDriver" => self.do_shutdown_driver(),
      | "postShutdownRejected" => self.do_post_shutdown_rejected(),
      | "restartSession" => self.do_restart_session(),
      | "lateWriteReply" => self.do_late_write_reply(),
      | "readBatch" => self.do_read_batch(),
      | unknown => return Err(io::Error::other(format!("unexpected Quint action `{unknown}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.snapshot())
  }
}

impl State<TokioDriverMbt> for TokioDriverState {
  fn from_driver(driver: &TokioDriverMbt) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for TokioDriverMbt {
  type State = TokioDriverState;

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

fn first_diff(action: &str, model: &TokioDriverState, rust: &TokioDriverState) -> Option<Divergence> {
  if model.accepted_late_writes != rust.accepted_late_writes {
    return Some(Divergence {
      action: action.into(),
      field: "acceptedLateWrites",
      model: model.accepted_late_writes.to_string(),
      rust: rust.accepted_late_writes.to_string(),
    });
  }
  if model.deliveries != rust.deliveries {
    return Some(Divergence {
      action: action.into(),
      field: "deliveries",
      model: model.deliveries.to_string(),
      rust: rust.deliveries.to_string(),
    });
  }
  if model.delivered_rows != rust.delivered_rows {
    return Some(Divergence {
      action: action.into(),
      field: "deliveredRows",
      model: model.delivered_rows.to_string(),
      rust: rust.delivered_rows.to_string(),
    });
  }
  if model.saw_boundary_writer != rust.saw_boundary_writer {
    return Some(Divergence {
      action: action.into(),
      field: "sawBoundaryWriter",
      model: model.saw_boundary_writer.to_string(),
      rust: rust.saw_boundary_writer.to_string(),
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
  state: Option<TokioDriverState>,
  observation: Option<Rc<RefCell<Observation>>>,
}

impl fmt::Debug for ObservedState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.state.fmt(f)
  }
}

impl<'de> Deserialize<'de> for ObservedState {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    TokioDriverState::deserialize(deserializer).map(|state| Self { state: Some(state), observation: None })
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
  inner: TokioDriverMbt,
  observation: Rc<RefCell<Observation>>,
}

impl ReplayDriver for ObservingDriver {
  type State = ObservedState;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    let should_run = {
      let mut obs = self.observation.borrow_mut();
      if matches!(action, "init" | "initLateWriteAccepted" | "initDuplicateCompletion" | "initSkippedBoundaryWriter") {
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

fn replay_mutant(name: &str, init_action: &str, route: Route) -> Vec<Divergence> {
  let observation = Rc::new(RefCell::new(Observation::default()));
  let observer = ObservingDriver { inner: TokioDriverMbt::new(route), observation: Rc::clone(&observation) };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("persistence_tokio_driver/{init_action}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observer)
    },
    | ReplayMode::Live => {
      let cfg = Config {
        test_name: format!("persistence_tokio_driver_{name}"),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: Some("persistence_tokio_driver".into()),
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
  outcome.unwrap_or_else(|err| panic!("mutant `{name}` ({route:?}) runner error: {err:#}"));
  let found = observation.borrow().divergences.clone();
  assert!(!found.is_empty(), "mutant `{name}` ({route:?}) produced zero divergences");
  found
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_tokio_driver_matches_quint_spec() {
  for route in [Route::Direct, Route::Registry] {
    let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
      | ReplayMode::Cache => ItfRunner::replay_entry(
        Path::new(env!("CARGO_MANIFEST_DIR")),
        "persistence_tokio_driver/init",
        TokioDriverMbt::new(route),
      ),
      | ReplayMode::Live => {
        let cfg = Config {
          test_name: format!("persistence_tokio_driver_{route:?}"),
          gen_config: RunConfig {
            spec: SPEC.into(),
            main: Some("persistence_tokio_driver".into()),
            init: None,
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.into(),
          },
        };
        run_test(TokioDriverMbt::new(route), cfg)
      },
    };
    outcome.unwrap_or_else(|err| panic!("positive quint-connect replay failed for {route:?}: {err:#}"));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistence_tokio_driver_rejects_mutants() {
  for route in [Route::Direct, Route::Registry] {
    for late in replay_mutant("late-write", "initLateWriteAccepted", route) {
      assert_eq!(
        (late.action.as_str(), late.field, late.model.as_str(), late.rust.as_str()),
        ("lateWriteReply", "acceptedLateWrites", "1", "0"),
        "late write mutant mismatch for {route:?}"
      );
    }

    for dup in replay_mutant("duplicate-completion", "initDuplicateCompletion", route) {
      assert_eq!(
        (dup.action.as_str(), dup.field, dup.model.as_str(), dup.rust.as_str()),
        ("completeTask", "deliveries", "2", "1"),
        "duplicate completion mutant mismatch for {route:?}"
      );
    }

    for skip in replay_mutant("skipped-boundary-writer", "initSkippedBoundaryWriter", route) {
      assert_eq!(
        (skip.action.as_str(), skip.field, skip.model.as_str(), skip.rust.as_str()),
        ("readBatch", "deliveredRows", "2", "3"),
        "skipped boundary writer mutant mismatch for {route:?}"
      );
    }
  }
}

#[test]
fn started_task_has_taken_its_control_when_start_returns() {
  let mut mbt = TokioDriverMbt::new(Route::Direct);
  mbt.do_start_task();
  assert!(mbt.journal.write_control.lock().expect("control").is_none(), "startTask left its control untaken");
}

#[test]
fn late_highest_sequence_read_leaves_the_next_write_control_armed() {
  let mbt = TokioDriverMbt::new(Route::Direct);
  let _control = MbtJournal::arm_control(&mbt.journal.write_control);
  drop(mbt.journal.read_highest_sequence_nr("orders", 0));
  assert!(mbt.journal.write_control.lock().expect("control").is_some(), "a late read took the write control");
}
