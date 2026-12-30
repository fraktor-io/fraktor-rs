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

//! Model-based tests that replay `specs/impl/mailbox_scheduling_impl.qnt` traces against
//! [`MailboxStatus`] via `quint-connect` (#739).
//!
//! The traces are random `quint run` traces of the fixed mailbox (`init`).
//! Every change the model makes to the status word goes through a real
//! [`MailboxStatus`]: the senders' and the run's reservations read
//! `can_be_scheduled` and then call `set_as_scheduled`, the run applies
//! `Suspend`, `Resume`, and `Terminate`, and ends with `set_as_idle`. System
//! messages lie on the list of a real [`Mailbox`], which takes them or turns
//! them away; the run takes them into a local batch and drops the remaining
//! taken batch on unwind, matching Pekko (`Mailbox.scala:303-347`). The rest
//! of the model (the normal queue, and where each sender, controller, and
//! worker is in its steps) is kept by the driver as the model keeps it, and it
//! moves on the answers the mailbox gives: whether a reservation may go on,
//! whether its `fetch_or` won, and whether a message to the mailbox meets a
//! closed one.
//!
//! After each step the driver compares the status word, the queues, the
//! submissions, and the phase of every sender, controller, and worker with
//! the model. Once the mailbox is closed, only `closed` is compared: the other
//! bits of the word mean nothing then, as `MailboxStatus` documents.
//!
//! The steps inside one run of the real `Mailbox::run` (between `take` and
//! `finishFetchOr`) have no point where another thread can be let in from a
//! test, so the run is not replayed on a real mailbox here; the status word is
//! the part of the model that both sides share step by step.
//!
//! The status word is the one of that real [`Mailbox`], whose dispatcher runs
//! on a pool (#256): a reservation that wins its `fetch_or` hands a real
//! [`MailboxRun`] to a real [`ManualExecutor`]. The run waits in the mailbox,
//! and the pool takes the ticket that names it (#105) or, once the model
//! shuts the pool down, refuses it twice. `take` runs the ticket. The refusal
//! goes through the executor's own path (I15): the run is taken back out, the
//! scheduled bit comes down, and the refusal is reported.
//!
//! Where the actor is goes through a real [`Mailbox`] (#1281): `take` takes
//! the actor from its slot, the end of a run hands it back, a close takes it
//! out, and the driver drops what it got back when the model drops it. The
//! actor's `Drop` sends to its own mailbox, which takes the mailbox's lock; a
//! drop under that lock would never return. `Mailbox::close` lets its lock go
//! and wakes the waiting senders within one call, so `releaseGate`, `wake` and
//! `reenter` change nothing here, and whether the lock is held at a step is
//! kept by the spec's invariants alone.

use crate::kernel::tests::dilated;
use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, RejectedExecution, Runnable};

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::next_actor_ref,
  dispatch::{
    calling_thread::{ManualExecutor, ManualTask},
    mailbox::{own_queue::Seat, AcquireCell, HandledRun, Mailbox, MailboxCell, MailboxRun, MailboxStatus, Next},
    message_queue::UnboundedQueue,
    pool::{DispatcherPool, ExecutorLink, HandOverFailure, SlotRunner},
    RunLimits, SystemMessage, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory, Weak},
  tests::{assert_rejects_mutants_with_start, finishes_within, pick_value, run_mbt, TraceMutant},
};
use fraktor_actor_domain::actor::Address;

use alloc::boxed;
use alloc::vec;
use core::result;
use std::env;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/mailbox_scheduling_impl.qnt";
const SEED: &str = "0x2a07";
const SAMPLES: usize = 300;
// The default Rust backend of quint can fail on this spec past about 25
// steps (see the spec's header), so the traces stay at 20.
const STEPS: usize = 20;
// A drop under the mailbox's lock sends to the mailbox and never returns, so
// a replay that runs past this fails instead of hanging the job.
const DEADLINE: Duration = Duration::from_secs(300);

const SENDERS: [&str; 2] = ["s1", "s2"];
const WORKERS: [&str; 2] = ["w1", "w2"];
const REGISTRANTS: [&str; 3] = ["c1", "c2", "p"];
const PARENT: &str = "p";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Suspend,
  Resume,
  Terminate,
}

impl Kind {
  fn message(self) -> SystemMessage {
    match self {
      | Self::Suspend => SystemMessage::Suspend,
      | Self::Resume => SystemMessage::Resume { cause: None },
      | Self::Terminate => SystemMessage::Terminate,
    }
  }

  fn of(message: &SystemMessage) -> Self {
    match message {
      | SystemMessage::Suspend => Self::Suspend,
      | SystemMessage::Resume { .. } => Self::Resume,
      | SystemMessage::Terminate => Self::Terminate,
      | other => panic!("the model sends no {other:?}"),
    }
  }
}

/// The status word as the model sees it; `None` once the mailbox is closed.
#[derive(Clone, Debug, PartialEq, Eq)]
struct OpenStatus {
  scheduled: bool,
  suspend_count: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SchedulingState {
  closed: bool,
  open: Option<OpenStatus>,
  queue: i64,
  sys: Vec<Kind>,
  sys_batch: Vec<Kind>,
  submitted: i64,
  rejected: i64,
  senders: BTreeMap<String, String>,
  regs: BTreeMap<String, String>,
  workers: BTreeMap<String, String>,
  cell: String,
}

#[derive(Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Deserialize)]
struct Phased {
  phase: Tag,
}

#[derive(Deserialize)]
struct SysEntry {
  kind: Kind,
}

impl<'de> Deserialize<'de> for SchedulingState {
  fn deserialize<D>(deserializer: D) -> result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct St {
      closed: bool,
      scheduled: bool,
      suspend_count: i64,
      queue: i64,
      sys: Vec<SysEntry>,
      sys_batch: Vec<SysEntry>,
      submitted: i64,
      rejected: i64,
      cell: Tag,
    }
    #[derive(Deserialize)]
    struct Spec {
      st: St,
      senders: BTreeMap<String, Phased>,
      regs: BTreeMap<String, Phased>,
      workers: BTreeMap<String, Phased>,
    }
    let spec = Spec::deserialize(deserializer)?;
    let phases = |map: BTreeMap<String, Phased>| map.into_iter().map(|(name, who)| (name, who.phase.tag)).collect();
    let st = spec.st;
    Ok(Self {
      closed: st.closed,
      open: (!st.closed).then_some(OpenStatus { scheduled: st.scheduled, suspend_count: st.suspend_count }),
      queue: st.queue,
      sys: st.sys.into_iter().map(|entry| entry.kind).collect(),
      sys_batch: st.sys_batch.into_iter().map(|entry| entry.kind).collect(),
      submitted: st.submitted,
      rejected: st.rejected,
      senders: phases(spec.senders),
      regs: phases(spec.regs),
      workers: phases(spec.workers),
      cell: st.cell.tag,
    })
  }
}

/// The `op` of `outside`: a system message, or the end of the system.
enum Outside {
  System(Kind),
  Stop,
  ShutdownPool,
}

fn pick_outside(step: &dyn StepView) -> Result<Outside> {
  #[derive(Deserialize)]
  struct OSystem {
    value: Kind,
  }
  let tag: Tag = pick_value(step, "op")?;
  match tag.tag.as_str() {
    | "OSystem" => Ok(Outside::System(pick_value::<OSystem>(step, "op")?.value)),
    | "OStop" => Ok(Outside::Stop),
    | "OShutdownPool" => Ok(Outside::ShutdownPool),
    | other => Err(io::Error::other(format!("unknown outside operation {other}")).into()),
  }
}

/// What the actor's `Drop` saw. Its send to its own mailbox came back refused:
/// the call returned, so the mailbox's lock was free, and the mailbox was
/// closed.
#[derive(Default)]
struct DropLog {
  mailbox: spin::Mutex<Weak<Mailbox<Probe>>>,
  dropped: AtomicBool,
  refused: AtomicBool,
}

/// The actor of the replayed mailbox.
struct Probe {
  log: Arc<DropLog>,
}

impl MailboxCell for Probe {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

impl Drop for Probe {
  fn drop(&mut self) {
    let mailbox = self.log.mailbox.lock().upgrade();
    if let Some(mailbox) = mailbox {
      let root = RootActorPath::new(Address::new("fraktor", "mailbox-scheduling-mbt"));
      let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
      let refused = mailbox.enqueue(Envelope::new(actor.clone(), Message::new(0_u32), actor)).is_err();
      self.log.refused.store(refused, Ordering::Relaxed);
    }
    self.log.dropped.store(true, Ordering::Relaxed);
  }
}

/// The executor of the mailbox's dispatcher: it keeps the tickets it takes
/// until it is shut down, and refuses them after (`ExecutorService.shutdown`).
struct Shutter {
  open: AtomicBool,
  tickets: spin::Mutex<VecDeque<Runnable>>,
}

impl DispatcherExecutor for Shutter {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    if self.open.load(Ordering::Acquire) {
      self.tickets.lock().push_back(task);
      Ok(())
    } else {
      Err(RejectedExecution::new(task).into())
    }
  }

  fn shutdown(&self) {
    self.open.store(false, Ordering::Release);
  }
}

/// Counts the runs that the threads of the executor bring.
struct Takes(Arc<AtomicI64>);

impl SlotRunner<Probe> for Takes {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, run: MailboxRun<Probe>) -> Option<HandledRun<Probe>> {
    self.0.fetch_add(1, Ordering::Relaxed);
    drop(run);
    None
  }

  fn follow_up(&self, _again: Option<MailboxRun<Probe>>, _link: &ExecutorLink<Probe>) {
    panic!("no run is handled")
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<Probe>>> {
    Some(Arc::new(Self(Arc::clone(&self.0))))
  }
}

/// The dispatcher of the replayed mailbox: a real list of work on a pool of
/// one executor, the runs its tickets took, and the refusals it reported.
struct Pool {
  manual: Arc<ManualExecutor<Probe>>,
  executor: Arc<Shutter>,
  taken: Arc<AtomicI64>,
  rejected: Arc<AtomicI64>,
}

impl Pool {
  fn new() -> Self {
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let executor = Arc::new(Shutter { open: AtomicBool::new(true), tickets: spin::Mutex::new(VecDeque::new()) });
    let rejected = Arc::new(AtomicI64::new(0));
    let counted = Arc::clone(&rejected);
    let pool = DispatcherPool::new(
      vec![Arc::clone(&executor) as Arc<dyn DispatcherExecutor>],
      None,
      boxed::Box::new(move |refusal: Option<HandOverFailure>| {
        counted.fetch_add(i64::from(refusal.is_some()), Ordering::Relaxed);
      }),
      &SpinLockFactory,
    );
    let taken = Arc::new(AtomicI64::new(0));
    let takes = Arc::clone(&taken);
    manual.install_pool(pool, Arc::new(Takes(takes)));
    Self { manual, executor, taken, rejected }
  }

  /// Runs the ticket the executor took first, and returns whether it took the
  /// run it names out of its mailbox.
  fn run_ticket(&self) -> bool {
    let taken = self.taken.load(Ordering::Relaxed);
    let ticket = self.executor.tickets.lock().pop_front();
    if let Some(ticket) = ticket {
      ticket.run();
    }
    self.taken.load(Ordering::Relaxed) > taken
  }
}

fn probed_mailbox(pool: &Pool) -> (Arc<Mailbox<Probe>>, Arc<DropLog>) {
  let log = Arc::new(DropLog::default());
  let probe = Probe { log: Arc::clone(&log) };
  let mailbox = Arc::new(
    Mailbox::for_actor(
      Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      RunLimits::new(Throughput::new(5)),
      Arc::downgrade(&pool.manual),
      Mailbox::<Probe>::recording_refused_route(),
    )
    .with_pool_slot(Some(0)),
  );
  mailbox.install_cell(probe);
  mailbox.enter_table();
  *log.mailbox.lock() = Arc::downgrade(&mailbox);
  (mailbox, log)
}

struct SchedulingDriver {
  pool: Pool,
  queue: i64,
  submitted: i64,
  senders: BTreeMap<String, String>,
  regs: BTreeMap<String, String>,
  workers: BTreeMap<String, String>,
  mailbox: Arc<Mailbox<Probe>>,
  log: Arc<DropLog>,
  // The actor while a run holds it, once the driver owes its drop, and while
  // it is being dropped.
  run_cell: Option<Box<Seat<Probe>>>,
  owed: Option<Box<Seat<Probe>>>,
  dropping: Option<Box<Seat<Probe>>>,
  // Local system-message batch currently held by an active drain.
  draining: Vec<SystemMessage>,
  // How many reservations the status let through, so the test can tell that
  // the traces reached the status from every caller.
  wins: Arc<AtomicUsize>,
  // How many actors the traces dropped.
  drops: Arc<AtomicUsize>,
  // How many reservations the pool refused twice, so the test can tell that
  // the traces reached I15.
  refusals: Arc<AtomicUsize>,
}

impl Default for SchedulingDriver {
  fn default() -> Self {
    let pool = Pool::new();
    let (mailbox, log) = probed_mailbox(&pool);
    Self {
      pool,
      queue: 0,
      submitted: 0,
      senders: BTreeMap::new(),
      regs: BTreeMap::new(),
      workers: BTreeMap::new(),
      mailbox,
      log,
      run_cell: None,
      owed: None,
      dropping: None,
      draining: Vec::new(),
      wins: Arc::new(AtomicUsize::new(0)),
      drops: Arc::new(AtomicUsize::new(0)),
      refusals: Arc::new(AtomicUsize::new(0)),
    }
  }
}

fn phase_map(names: &[&str], phase: &str) -> BTreeMap<String, String> {
  names.iter().map(|name| (name.to_string(), phase.to_string())).collect()
}

impl SchedulingDriver {
  fn reset(&mut self) {
    self.queue = 0;
    self.submitted = 0;
    self.senders = phase_map(&SENDERS, "SReady");
    self.regs = phase_map(&REGISTRANTS, "RIdle");
    self.workers = phase_map(&WORKERS, "Free");
    self.run_cell = None;
    self.owed = None;
    self.dropping = None;
    self.draining.clear();
    self.pool = Pool::new();
    (self.mailbox, self.log) = probed_mailbox(&self.pool);
  }

  /// The status word of the replayed mailbox.
  fn status(&self) -> &MailboxStatus {
    self.mailbox.status_for_replay()
  }

  /// Where the actor is, named as the spec's `CellAt`.
  fn cell(&self) -> &'static str {
    if self.mailbox.has_cell() {
      "InSlot"
    } else if self.run_cell.is_some() {
      "WithRun"
    } else if self.owed.is_some() {
      "Owed"
    } else if self.dropping.is_some() {
      "Dropping"
    } else if self.log.dropped.load(Ordering::Relaxed) {
      "Dropped"
    } else {
      "Nowhere"
    }
  }

  /// The end of a run hands the actor back; a closed slot gives it back to drop.
  fn hand_back(&mut self) {
    if let Some(back) = self.run_cell.take().and_then(|cell| self.mailbox.release_cell(cell)) {
      self.owed = Some(back);
    }
  }

  /// `canBeScheduledForExecution`, asked of the real status, after the
  /// scheduled bit that settles a reservation without the queues (#2325).
  fn may_schedule(&self) -> bool {
    !self.status().is_scheduled()
      && self.status().can_be_scheduled(|| self.queue > 0, || self.mailbox.has_system_messages())
  }

  /// The `fetch_or` of a reservation.
  /// One that wins hands the run to the pool, which keeps it as a
  /// submission or refuses it twice (I15).
  fn fetch_or(&mut self) {
    if self.status().set_as_scheduled() {
      self.wins.fetch_add(1, Ordering::Relaxed);
      let refused = self.pool.rejected.load(Ordering::Relaxed);
      self.pool.manual.submit(ManualTask::Run(MailboxRun::new(Arc::clone(&self.mailbox))));
      if self.pool.rejected.load(Ordering::Relaxed) == refused {
        self.submitted += 1;
      } else {
        self.refusals.fetch_add(1, Ordering::Relaxed);
      }
    }
  }

  fn set(map: &mut BTreeMap<String, String>, who: &str, phase: &str) {
    map.insert(who.to_string(), phase.to_string());
  }

  /// A system message from outside or from the parent: the mailbox puts it on
  /// its list, or hands it back for dead letters once it is closed.
  fn system_send(&mut self, from: &str, kind: Kind) {
    if self.mailbox.system_enqueue(kind.message()).is_ok() {
      Self::set(&mut self.regs, from, "RReading");
    }
  }

  /// Applies one system message the run took from the queue.
  fn apply(&mut self, kind: Kind) {
    match kind {
      | Kind::Suspend => {
        self.status().suspend();
      },
      | Kind::Resume => {
        self.status().resume();
      },
      | Kind::Terminate => self.close(),
    }
  }

  /// Closing moves what the mailbox holds to dead letters, and takes the
  /// actor out of its slot when no run holds it.
  /// `Mailbox::close` turns the status word closed.
  fn close(&mut self) {
    self.queue = 0;
    self.draining.clear();
    if let Some(cell) = self.mailbox.close().cell {
      self.owed = Some(cell);
    }
  }

  /// Takes the next system message from the local drain batch, refilling from
  /// the mailbox's system list when the batch is empty.
  fn take_system(&mut self) -> Result<Kind> {
    if self.draining.is_empty() {
      self.draining = self.mailbox.system.take().reversed().collect();
    }
    if self.draining.is_empty() {
      return Err(io::Error::other("no system message waits").into());
    }
    let message = self.draining.remove(0);
    Ok(Kind::of(&message))
  }

  /// The guard of a run that unwinds: the actor goes back and the scheduled
  /// bit comes down.
  fn unwind(&mut self, worker: &str) {
    self.hand_back();
    self.status().set_as_idle();
    Self::set(&mut self.workers, worker, "Rescheduling");
  }
}

impl State<SchedulingDriver> for SchedulingState {
  fn from_driver(driver: &SchedulingDriver) -> Result<Self> {
    let closed = driver.status().is_closed();
    Ok(Self {
      closed,
      open: (!closed).then(|| OpenStatus {
        scheduled: driver.status().is_scheduled(),
        suspend_count: i64::try_from(driver.status().suspend_count()).expect("a small suspend count"),
      }),
      queue: driver.queue,
      sys: driver.mailbox.queued_system_messages().iter().map(Kind::of).collect(),
      sys_batch: driver.draining.iter().map(Kind::of).collect(),
      submitted: driver.submitted,
      rejected: driver.pool.rejected.load(Ordering::Relaxed),
      senders: driver.senders.clone(),
      regs: driver.regs.clone(),
      workers: driver.workers.clone(),
      cell: driver.cell().to_string(),
    })
  }
}

impl ReplayDriver for SchedulingDriver {
  type State = SchedulingState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let who = |name: &str| pick_value::<String>(step, name);
    match step.action_taken() {
      // quint labels the initial state of some traces `step`; a `step` later
      // in a trace would reset the driver and fail the next comparison.
      | "init" | "step" => self.reset(),
      | "send" => {
        let sender = who("s")?;
        if self.status().is_closed() {
          Self::set(&mut self.senders, &sender, "SReady");
        } else {
          self.queue += 1;
          Self::set(&mut self.senders, &sender, "SRegistering");
        }
      },
      | "register" => {
        let next = if self.may_schedule() { "SFetching" } else { "SReady" };
        Self::set(&mut self.senders, &who("s")?, next);
      },
      | "fetchOr" => {
        self.fetch_or();
        Self::set(&mut self.senders, &who("s")?, "SReady");
      },
      | "outside" => match pick_outside(step)? {
        | Outside::System(kind) => self.system_send(&who("c")?, kind),
        | Outside::Stop => {
          // The end of the system closes the mailbox outside every run and
          // takes the run that waits in it.
          self.close();
          if self.pool.run_ticket() {
            return Err(io::Error::other("a run waits in the closed mailbox").into());
          }
          self.submitted = 0;
        },
        | Outside::ShutdownPool => self.pool.executor.shutdown(),
      },
      | "decide" => self.system_send(PARENT, Kind::Resume),
      | "regRead" => {
        let next = if self.may_schedule() { "RFetching" } else { "RIdle" };
        Self::set(&mut self.regs, &who("r")?, next);
      },
      | "regFetchOr" => {
        self.fetch_or();
        Self::set(&mut self.regs, &who("r")?, "RIdle");
      },
      | "take" => {
        if !self.pool.run_ticket() {
          return Err(io::Error::other("the ticket found no run in the mailbox").into());
        }
        self.submitted -= 1;
        match self.mailbox.acquire_cell_for_run() {
          | AcquireCell::Acquired(cell) => self.run_cell = Some(cell),
          | AcquireCell::Closed => {},
          | AcquireCell::Occupied => return Err(io::Error::other("two runs took the actor").into()),
        }
        Self::set(&mut self.workers, &who("w")?, "Running");
      },
      // The run takes the waiting system-message list into its local batch,
      // and later sees both the local batch and atomic list empty.
      | "beginDrain" => {
        if !self.draining.is_empty() || !self.mailbox.has_system_messages() {
          return Err(io::Error::other("the run and the model differ on whether a system message waits").into());
        }
        self.draining = self.mailbox.system.take().reversed().collect();
      },
      | "drainDone" => {
        if !self.draining.is_empty() || self.mailbox.has_system_messages() {
          return Err(io::Error::other("the run and the model differ on whether a system message waits").into());
        }
      },
      | "processSystem" => {
        let kind = self.take_system()?;
        self.apply(kind);
      },
      | "startInvoke" => {
        if !self.status().should_process_message() {
          return Err(io::Error::other("the model takes a message the status refuses").into());
        }
        self.queue -= 1;
        Self::set(&mut self.workers, &who("w")?, "Invoking");
      },
      | "endInvoke" => Self::set(&mut self.workers, &who("w")?, "Running"),
      | "failInvoke" => {
        self.status().suspend();
        Self::set(&mut self.workers, &who("w")?, "Running");
      },
      | "decideFinish" | "yieldRun" => Self::set(&mut self.workers, &who("w")?, "Finishing"),
      | "finishIdle" => {
        self.hand_back();
        self.status().set_as_idle();
        Self::set(&mut self.workers, &who("w")?, "Rescheduling");
      },
      | "finishRegister" => {
        let next = if self.may_schedule() { "Refetching" } else { "Free" };
        Self::set(&mut self.workers, &who("w")?, next);
      },
      | "finishFetchOr" => {
        self.fetch_or();
        Self::set(&mut self.workers, &who("w")?, "Free");
      },
      | "panicInvoke" => self.unwind(&who("w")?),
      | "panicSystem" => {
        let _ = self.take_system()?;
        self.draining.clear();
        self.unwind(&who("w")?);
      },
      | "failSystem" => {
        let kind = self.take_system()?;
        self.apply(kind);
        self.status().suspend();
      },
      // Mailbox::close let its lock go and woke the waiting senders inside
      // the close; the actor's Drop sends to the mailbox at `dropDone`.
      | "releaseGate" | "wake" | "reenter" => {},
      | "dropCell" => {
        let cell = self.owed.take().ok_or_else(|| io::Error::other("no actor is owed a drop"))?;
        self.dropping = Some(cell);
      },
      | "dropDone" => {
        drop(self.dropping.take().ok_or_else(|| io::Error::other("no actor is being dropped"))?);
        if !self.log.refused.load(Ordering::Relaxed) {
          return Err(io::Error::other("the actor's Drop found its mailbox open").into());
        }
        self.drops.fetch_add(1, Ordering::Relaxed);
      },
      | other => return Err(io::Error::other(format!("unexpected mailbox scheduling action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SchedulingDriver {
  type State = SchedulingState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_scheduling_mbt() {
  finishes_within(dilated(DEADLINE), "the replay of mailbox_scheduling", || {
    let driver = SchedulingDriver::default();
    let wins = Arc::clone(&driver.wins);
    let drops = Arc::clone(&driver.drops);
    let refusals = Arc::clone(&driver.refusals);
    run_mbt("mailbox_scheduling_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    if env::var("QUINT_SEED").is_err() {
      assert!(wins.load(Ordering::Relaxed) > 0, "the traces never won a reservation");
      assert!(drops.load(Ordering::Relaxed) > 0, "the traces never dropped the actor");
      assert!(refusals.load(Ordering::Relaxed) > 0, "the traces never had the pool refuse a reservation");
    }
  });
}

type Mutant = TraceMutant<'static, SchedulingState>;

// Negative controls: each mutant changes one rule of the status part of the
// model, and the real status must reject the mutant's traces on what the rule
// decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_scheduling_mbt_rejects_each_mutant() {
  finishes_within(dilated(DEADLINE), "the mutants of mailbox_scheduling", || {
    assert_rejects_mutants_with_start(
      "mailbox_scheduling",
      SPEC,
      (SEED, SAMPLES, STEPS),
      &[
        // A fetch_or that also submits when the scheduled bit was already set.
        Mutant {
          name: "submits-twice",
          from: "if (not(s.closed) and not(s.scheduled))",
          to: "if (not(s.closed))",
          differs: |model, rust| model.submitted != rust.submitted,
        },
        // A Resume that takes the suspend count below zero.
        Mutant {
          name: "resume-below-zero",
          from: "| Resume => { ...rest, suspendCount: if (rest.suspendCount > 0) rest.suspendCount - 1 else 0 }",
          to: "| Resume => { ...rest, suspendCount: rest.suspendCount - 1 }",
          // Only an open mailbox has a suspend count; a difference in being
          // closed alone is not one in the count.
          differs: |model, rust| match (&model.open, &rust.open) {
            | (Some(model), Some(rust)) => model.suspend_count != rust.suspend_count,
            | _ => false,
          },
        },
        // A reservation the pool refused twice keeps the scheduled bit set,
        // and no later message can schedule the mailbox (I15, #256).
        Mutant {
          name: "reject-keeps-scheduled",
          from: "{ ...s, scheduled: md == RejectKeepsScheduled, rejected: s.rejected + 1 }",
          to: "{ ...s, scheduled: true, rejected: s.rejected + 1 }",
          differs: |model, rust| match (&model.open, &rust.open) {
            | (Some(model), Some(rust)) => model.scheduled && !rust.scheduled,
            | _ => false,
          },
        },
        // A reservation that goes on to its fetch_or past a set scheduled
        // bit, where the real mailbox stops at the bit (#2325).
        Mutant {
          name: "reserves-past-a-set-bit",
          from: "pure def mayReserve(s: State): bool = canBeScheduled(s) and not(s.scheduled)",
          to: "pure def mayReserve(s: State): bool = canBeScheduled(s)",
          differs: |model, rust| {
            (&model.senders, &model.regs, &model.workers) != (&rust.senders, &rust.regs, &rust.workers)
          },
        },
        // A suspended mailbox that is scheduled for normal messages too.
        Mutant {
          name: "suspended-runs-for-messages",
          from:
            "not(s.closed) and (if (s.suspendCount == 0) s.queue > 0 or s.sys.length() > 0 else s.sys.length() > 0)",
          to: "not(s.closed) and (s.queue > 0 or s.sys.length() > 0)",
          // canBeScheduled decides the next phase of the sender, registrant or
          // worker that reads it.
          differs: |model, rust| {
            (&model.senders, &model.regs, &model.workers) != (&rust.senders, &rust.regs, &rust.workers)
          },
        },
        // A run that unwinds and also loses newer system messages queued since
        // the current batch was taken.
        Mutant {
          name: "panic-loses-the-rest",
          from: "unwind(w, { ...st, sysBatch: [], sys: activeSys, sysLostToFatal: st.sysLostToFatal + activeBatch.length() })",
          to: "unwind(w, { ...st, sysBatch: [], sys: [], sysLostToFatal: st.sysLostToFatal + activeBatch.length() })",
          differs: |model, rust| model.sys.is_empty() && !rust.sys.is_empty(),
        },
        // A close that drops the actor instead of handing it out of the lock.
        Mutant {
          name: "close-drops-the-actor",
          from: "cell: if (st.cell == InSlot) Owed else st.cell,",
          to: "cell: if (st.cell == InSlot) Dropped else st.cell,",
          differs: |model, rust| model.cell != rust.cell,
        },
        // A run that puts the actor back into a slot that has closed.
        Mutant {
          name: "closed-slot-keeps-the-actor",
          from: "else if (s.closed) Owed else InSlot",
          to: "else InSlot",
          differs: |model, rust| model.cell != rust.cell,
        },
      ],
      |step| matches!(step.action_taken(), "init" | "step"),
      SchedulingDriver::default,
    );
  });
}
