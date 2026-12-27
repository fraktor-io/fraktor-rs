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

//! Observe actual storage entry, return and actor system shutdown for both plugin protocols.

use std::{
  collections::BTreeMap,
  mem::take,
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  setup::{ActorSystemSetup, ClockSetup},
  supervision::ActorError,
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput};
use fraktor_actor_kernel::kernel::{message::Message, routing::TimeoutError};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup},
  journal::protocol::{ReplayResponse, WriteResponse},
  replay::ReplayFilterMode,
  snapshot::protocol::SaveSnapshotFailure,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::batched_replay::{BatchedReplay, FIRST_BATCH, LOOKUP, SECOND_BATCH};
use crate::discarded_save::DiscardedSave;
use crate::full_mailbox::FullMailbox;
use crate::gated_store::{submit, submit_to, wait, FactoryGate, FactoryResult, GatedStore, CLEANUP};
use crate::{
  manual_system::{HandClock, ManualBoundary},
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
};

const SPEC: &str = "specs/interface/persistence_plugin_termination_contract.qnt";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  MailboxFull,
  WaitingForSpace,
  PriorityMailbox,
  MarkerAhead,
  StartingPlugin,
  WaitingForFactory,
  StoppingUser,
  DrainingPlugins,
  StoreRestarted,
  Discarding,
  Terminated,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Status {
  Idle,
  Queued,
  Started,
  TimedOut,
  Cleaning,
  Completed,
  Rejected,
  FailureQueued,
  StoreStopped,
  Discarded,
  ReadingHighest,
  FirstBatch,
  AwaitingAck,
  SecondBatch,
  ReplayFailed,
  ReplayCancelled,
  DeliveryRefused,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  calls: BTreeMap<u64, Status>,
  submitted_order: Vec<u64>,
  started_order: Vec<u64>,
}

impl Default for Observed {
  fn default() -> Self {
    Self {
      phase: Phase::Running,
      calls: BTreeMap::from([(1, Status::Idle), (2, Status::Idle)]),
      submitted_order: Vec::new(),
      started_order: Vec::new(),
    }
  }
}

struct Replies(Sender<bool>);

impl Actor for Replies {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let cause = match message.downcast_ref::<WriteResponse>() {
      | Some(WriteResponse::WriteMessagesFailed { cause, .. }) => Some(cause),
      | _ => message.downcast_ref::<SaveSnapshotFailure>().map(|failure| &failure.cause),
    };
    if let Some(cause) = cause {
      self.0.send(cause.is::<TimeoutError>()).expect("record failure");
    }
    Ok(())
  }
}

#[derive(Clone, Copy, PartialEq)]
enum Startup {
  Ready,
  InFactory,
  BeforeFactory,
}

struct Shutdown {
  worker: Option<Sender<()>>,
  factory: Option<FactoryGate>,
  clock: HandClock,
  listener: ActorRef,
  timeouts: Receiver<bool>,
  system: ActorSystem,
  plugin: ActorRef,
  snapshot: bool,
  store: GatedStore,
  entries: Receiver<u64>,
  returns: Receiver<u64>,
  seen: Observed,
}

impl Shutdown {
  fn new(snapshot: bool) -> Self {
    Self::build(snapshot, Startup::Ready)
  }

  fn build(snapshot: bool, startup: Startup) -> Self {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let clock = HandClock::default();
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let (setup, factory) = if startup != Startup::Ready {
      // Only the factory dispatcher has a worker. The replay controls every guardian turn.
      let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
      let dispatchers = Dispatchers::with_defaults().with_executor("factory-dispatcher", threads, Throughput::new(1));
      let (gate, plugin) = FactoryGate::plugin(&store, snapshot);
      let id = if snapshot { "snapshots" } else { "journal" };
      (
        setup
          .with_setup(std_dispatcher_prerequisites())
          .with_setup(dispatchers)
          .with_setup(PersistenceSetup::new().with_plugin("unused", plugin.clone()).with_plugin(id, plugin)),
        Some(gate),
      )
    } else {
      (setup.with_setup(store.setup()), None)
    };
    let mut system = ActorSystem::with_setup("PluginShutdown", Arc::new(ManualBoundary::new()), setup);
    if factory.is_some() {
      system.attach_wait_driver();
    }
    let worker = (startup == Startup::BeforeFactory).then(|| Self::occupy_worker(&system));
    let (responses, timeouts) = channel();
    let listener = system.actor_of(Props::new(move || Replies(responses.clone())));
    let plugins = Persistence::get(&system.downgrade()).expect("extension");
    if worker.is_some() {
      plugins.adapters_for("unused").expect("only adapters requested");
    }
    let plugin = if snapshot { plugins.snapshot_store_for("snapshots") } else { plugins.journal_for("journal") };
    system.run_until_idle();
    let seen = Observed::default();
    Self {
      worker,
      factory,
      clock,
      listener,
      timeouts,
      system,
      plugin: plugin.expect("plugin"),
      snapshot,
      store,
      entries,
      returns,
      seen,
    }
  }

  fn occupy_worker(system: &ActorSystem) -> Sender<()> {
    let dispatcher = system.dispatcher_execution_context("factory-dispatcher").expect("dispatcher");
    let (entered, waiting) = channel();
    let (release, gate) = channel();
    dispatcher
      .execute(Box::new(move || {
        entered.send(()).expect("observe worker");
        gate.recv_timeout(wait()).expect("release worker");
      }))
      .expect("the executor takes the task");
    waiting.recv_timeout(wait()).expect("worker occupied");
    release
  }

  fn queue_during_startup(&mut self) {
    if self.worker.is_none() {
      self.factory.as_ref().expect("pending factory").wait_for_entry();
    }
    submit(&self.plugin, 1, self.snapshot);
    self.seen.submitted_order.push(1);
    self.seen.calls.insert(1, Status::Queued);
    self.seen.phase = Phase::StartingPlugin;
  }

  fn stop_during_startup(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
    assert!(self.system.is_actor_terminated(&self.system.guardian()), "user guardian still running");
    self.seen.phase = Phase::WaitingForFactory;
  }

  fn resume_factory(&mut self, outcome: FactoryResult) {
    let factory = self.factory.as_ref().expect("pending factory");
    if let Some(worker) = self.worker.take() {
      worker.send(()).expect("worker available");
      factory.wait_for_entry();
    }
    if matches!(outcome, FactoryResult::Start) {
      factory.finish(outcome);
      let id = self.entries.recv_timeout(wait()).expect("queued operation reached storage");
      self.seen.started_order.push(id);
      self.seen.calls.insert(id, Status::Started);
      self.system.run_until_idle();
      self.seen.phase = Phase::DrainingPlugins;
    } else {
      factory.finish(outcome);
      self.system.when_terminated().await_result(wait());
      assert!(self.plugin.is_terminated(), "failed plugin stopped");
      assert!(self.entries.try_recv().is_err(), "failed start reached storage");
      self.seen.calls.insert(1, Status::Rejected);
    }
  }

  /// Waits for the end while the factory dispatcher still runs turns on its own thread.
  ///
  /// A completed save sends its result to the store, and that message can arrive behind the shutdown
  /// marker. The marker is then sent again by a timer, which only this driver's clock can fire.
  fn await_end(&self) {
    let turn = Duration::from_millis(10);
    let limit = Instant::now() + wait();
    let ended = self.system.when_terminated();
    while ended.try_await_result(TestTimeFactor::from_env().dilated(turn)).is_err() {
      assert!(Instant::now() < limit, "the system still runs after {:?}", wait());
      self.clock.pass(turn);
    }
  }

  fn observe_entry(&mut self) {
    loop {
      if let Ok(id) = self.entries.try_recv() {
        self.seen.started_order.push(id);
        self.seen.calls.insert(id, Status::Started);
        return;
      }
      assert!(self.system.run_one(), "no runnable turn for the queued request");
    }
  }

  fn timeout(&mut self) {
    self.clock.pass(Duration::from_secs(10));
    self.system.run_until_idle();
    assert_eq!(self.timeouts.try_recv(), Ok(true), "the caller saw the timeout");
    if self.snapshot {
      assert_eq!(self.entries.try_recv(), Ok(CLEANUP), "timed-out save starts cleanup");
      self.store.release(CLEANUP, true);
      self.system.run_until_idle();
      assert_eq!(self.returns.try_recv(), Ok(CLEANUP), "cleanup precedes the late save return");
    }
    assert!(self.returns.try_recv().is_err(), "storage is still pending");
    self.seen.calls.insert(1, Status::TimedOut);
  }

  fn fail_save(&mut self) {
    self.store.fail_save(1);
    self.system.run_until_idle();
    assert_eq!(self.returns.try_recv(), Ok(1), "failed save returned");
    let status = match self.entries.try_recv() {
      | Ok(CLEANUP) => Status::Cleaning,
      | Ok(other) => panic!("unexpected storage entry {other}"),
      | Err(_) => Status::Completed,
    };
    self.seen.calls.insert(1, status);
  }

  fn complete(&mut self, id: u64) {
    self.store.release(id, true);
    let ended = if self.factory.is_some() {
      self.returns.recv_timeout(wait()).expect("storage return on the factory dispatcher")
    } else {
      loop {
        if let Ok(ended) = self.returns.try_recv() {
          break ended;
        }
        assert!(self.system.run_one(), "no runnable turn for the released call");
      }
    };
    assert_eq!(ended, id, "storage return");
    self.seen.calls.insert(if ended == CLEANUP { 1 } else { ended }, Status::Completed);
  }
}

impl Drop for Shutdown {
  fn drop(&mut self) {
    // A negative control ends at the first mismatch with calls still parked.
    if !self.system.when_terminated().is_completed() {
      for &id in self.seen.calls.keys() {
        self.store.release(id, true);
      }
      self.store.release(CLEANUP, true);
      drop(self.system.terminate());
      self.system.run_until_idle();
    }
  }
}

impl ReplayDriver for Shutdown {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "QueueDuringStartup" => self.queue_during_startup(),
      | "StopDuringStartup" => self.stop_during_startup(),
      | "FactoryReady" => self.resume_factory(FactoryResult::Start),
      | "FactoryFailed" => {
        let outcome = if pick(step, "panics") { FactoryResult::Panic } else { FactoryResult::Fail };
        self.resume_factory(outcome);
      },
      | "SubmitCall" => {
        let id = pick(step, "id");
        submit_to(&self.plugin, id, self.snapshot, self.listener.clone());
        self.seen.submitted_order.push(id);
        self.seen.calls.insert(id, Status::Queued);
      },
      | "StartCall" => self.observe_entry(),
      | "RejectLateCall" => {
        submit(&self.plugin, pick(step, "id"), self.snapshot);
        self.system.run_until_idle();
        for id in self.entries.try_iter() {
          self.seen.started_order.push(id);
          self.seen.calls.insert(id, Status::Started);
        }
      },
      | "ResponseTimeout" => self.timeout(),
      | "FailSave" => self.fail_save(),
      | "FinishCleanup" => self.complete(CLEANUP),
      | "CompleteCall" => self.complete(pick(step, "id")),
      | "RequestSystemTerminate" => {
        drop(self.system.terminate());
        self.seen.phase = Phase::StoppingUser;
      },
      | "BeginPluginDrain" => {
        self.system.run_until_idle();
        assert!(self.system.is_actor_terminated(&self.system.guardian()), "user guardian still running");
        self.seen.phase = Phase::DrainingPlugins;
      },
      | "FinishSystemTerminate" => {
        if self.factory.is_some() {
          self.await_end();
        } else {
          self.system.run_until_idle();
        }
        assert!(self.system.when_terminated().is_completed(), "termination has not resolved");
        self.seen.phase = Phase::Terminated;
      },
      | action => panic!("unexpected {action}"),
    }
    if self.system.when_terminated().is_completed() {
      self.seen.phase = Phase::Terminated;
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.seen.clone())
  }
}

impl Driver for Shutdown {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Shutdown> for Observed {
  fn from_driver(driver: &Shutdown) -> QuintResult<Self> {
    driver.observe_state()
  }
}

struct BoundedReplay {
  world: FullMailbox,
  seen: Observed,
}

impl BoundedReplay {
  fn new(snapshot: bool) -> Self {
    Self { world: FullMailbox::new(snapshot), seen: Observed::default() }
  }

  fn prioritized(snapshot: bool) -> Self {
    Self { world: FullMailbox::prioritized(snapshot), seen: Observed::default() }
  }

  fn fill(&mut self, phase: Phase) {
    self.world.fill();
    self.seen.phase = phase;
    self.seen.submitted_order = vec![1, 2];
    self.seen.calls.values_mut().for_each(|status| *status = Status::Queued);
  }
}

impl ReplayDriver for BoundedReplay {
  type State = Observed;

  fn config() -> ReplayConfig {
    <Shutdown as ReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "FillMailbox" => self.fill(Phase::MailboxFull),
      | "FillPriorityMailbox" => self.fill(Phase::PriorityMailbox),
      | "StopWithPriorityMailbox" => {
        self.world.begin_shutdown();
        self.seen.phase = Phase::MarkerAhead;
      },
      | "StopWithFullMailbox" => {
        self.world.begin_shutdown();
        self.seen.phase = Phase::WaitingForSpace;
      },
      | "DispatchQueued" | "DispatchPastMarker" => {
        self.world.start();
        for _ in 0..2 {
          let id = self.world.next_entry();
          self.seen.started_order.push(id);
          self.seen.calls.insert(id, Status::Started);
        }
        self.seen.phase = Phase::DrainingPlugins;
      },
      | "CompleteCall" => {
        self.world.expect_pending();
        let ended = self.world.complete(pick(step, "id"));
        self.seen.calls.insert(ended, Status::Completed);
      },
      | "RejectFullStart" => {
        self.world.fail(if pick(step, "panics") { FactoryResult::Panic } else { FactoryResult::Fail });
        assert!(self.world.terminated(), "failed constructor held the barrier");
        self.seen.calls.values_mut().for_each(|status| *status = Status::Rejected);
        self.seen.phase = Phase::Terminated;
      },
      | "FinishSystemTerminate" => {
        if self.world.terminated() {
          self.seen.phase = Phase::Terminated;
        }
        assert!(self.world.evidence_retained(), "the overflow evidence must outlive shutdown");
      },
      | other => panic!("unexpected {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.seen.clone())
  }
}

impl Driver for BoundedReplay {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<BoundedReplay> for Observed {
  fn from_driver(driver: &BoundedReplay) -> QuintResult<Self> {
    driver.observe_state()
  }
}

struct DeadLetterReplay {
  world: DiscardedSave,
  seen: Observed,
}

impl DeadLetterReplay {
  fn bounded() -> Self {
    Self { world: DiscardedSave::bounded(), seen: Observed::default() }
  }

  fn new() -> Self {
    Self { world: DiscardedSave::new(), seen: Observed::default() }
  }

  fn restarting() -> Self {
    Self { world: DiscardedSave::unbounded(), seen: Observed::default() }
  }
}

impl ReplayDriver for DeadLetterReplay {
  type State = Observed;

  fn config() -> ReplayConfig {
    <Shutdown as ReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "SubmitCall" => {
        self.world.submit_save();
        self.seen.submitted_order.push(1);
        self.seen.calls.insert(1, Status::Queued);
      },
      | "StartCall" => {
        let id = self.world.storage_entry();
        self.seen.started_order.push(id);
        self.seen.calls.insert(id, Status::Started);
      },
      | "RestartStore" => {
        self.world.restart();
        self.seen.phase = Phase::StoreRestarted;
      },
      | "FailAfterRestart" => {
        let status = if self.world.fail_after_restart() { Status::Cleaning } else { Status::Completed };
        self.seen.phase = Phase::Discarding;
        self.seen.calls.insert(1, status);
      },
      | "RetryCleanup" => {
        self.world.overflow_failure();
        self.seen.phase = Phase::Discarding;
        self.seen.calls.insert(1, Status::Cleaning);
      },
      | "FinishCleanup" => {
        self.world.finish_cleanup();
        self.seen.calls.insert(1, Status::Completed);
      },
      | "QueueFailureBeforeStop" => {
        self.world.queue_failure();
        self.seen.phase = Phase::Discarding;
        self.seen.calls.insert(1, Status::FailureQueued);
      },
      | "StopBeforeFailure" => {
        self.world.stop_before_failure();
        self.seen.phase = Phase::Discarding;
        self.seen.calls.insert(1, Status::StoreStopped);
      },
      | "RetainDeadLetter" => {
        self.world.discard();
        assert!(self.world.retained(), "listener did not retain the failed delivery");
        self.seen.calls.insert(1, Status::Discarded);
      },
      | "EndWithRetainedLetter" => {
        self.seen.phase = if self.world.terminate() { Phase::Terminated } else { Phase::DrainingPlugins };
        assert!(self.world.retained() || self.world.restarted(), "diagnostics must outlive shutdown");
      },
      | other => panic!("unexpected {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.seen.clone())
  }
}

impl Driver for DeadLetterReplay {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<DeadLetterReplay> for Observed {
  fn from_driver(driver: &DeadLetterReplay) -> QuintResult<Self> {
    driver.observe_state()
  }
}

struct ReplayInBatches {
  world: BatchedReplay,
  /// The storage call that the replay waits for.
  open: Option<u64>,
  /// Whether the journal is in a turn that this driver ends.
  held: bool,
  events: Vec<u64>,
  seen: Observed,
}

impl ReplayInBatches {
  fn new() -> Self {
    Self::with(BatchedReplay::manual())
  }

  /// The mailbox of this relay can be full. A batch of three events is the whole replay.
  fn small_relay(batch_size: u64) -> Self {
    Self::with(BatchedReplay::small_relay(ReplayFilterMode::RepairByDiscardOld, batch_size))
  }

  /// The mailbox of this journal can be full.
  fn bounded() -> Self {
    Self::with(BatchedReplay::bounded(ReplayFilterMode::RepairByDiscardOld))
  }

  fn with(world: BatchedReplay) -> Self {
    Self { world, open: None, held: false, events: Vec::new(), seen: Observed::default() }
  }

  fn end_open(&mut self, succeeds: bool) {
    let call = self.open.take().expect("an open storage call");
    self.world.end_call(call, succeeds);
  }

  /// Sees which storage call the replay goes on with.
  fn see_next_call(&mut self) {
    self.open = self.world.next_call();
    let status = match self.open {
      | Some(LOOKUP) => Status::ReadingHighest,
      | Some(FIRST_BATCH) => Status::FirstBatch,
      | Some(SECOND_BATCH) => Status::SecondBatch,
      | Some(other) => panic!("unexpected storage call {other}"),
      | None => Status::Completed,
    };
    self.seen.calls.insert(1, status);
  }

  fn see_answer(&mut self) {
    let (events, answer) = self.world.next_answer();
    self.events.extend(events);
    let status = match answer {
      | ReplayResponse::RecoverySuccess { .. } => {
        assert_eq!(self.events, [1, 2, 3], "the success comes after every event");
        Status::Completed
      },
      | ReplayResponse::ReplayMessagesFailure { cause } if cause.is::<TimeoutError>() => Status::TimedOut,
      | ReplayResponse::ReplayMessagesFailure { .. } => Status::ReplayFailed,
      | _ => panic!("the replay has not ended"),
    };
    self.seen.calls.insert(1, status);
  }
}

impl ReplayDriver for ReplayInBatches {
  type State = Observed;

  fn config() -> ReplayConfig {
    <Shutdown as ReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "RequestReplay" => {
        self.world.request();
        self.seen.submitted_order.push(1);
        self.see_next_call();
        self.seen.started_order.extend(self.open);
      },
      | "ReadHighest" => {
        self.end_open(true);
        self.see_next_call();
      },
      | "FinishFirstBatch" => {
        self.end_open(true);
        self.events.extend(self.world.batch_end());
        self.seen.calls.insert(1, Status::AwaitingAck);
      },
      | "AcknowledgeBatch" => {
        self.world.acknowledge();
        self.see_next_call();
      },
      | "FinishReplay" => {
        self.end_open(true);
        self.see_answer();
      },
      | "FailReplay" => {
        self.end_open(false);
        self.see_answer();
      },
      | "CancelReplay" => {
        self.world.await_requester_end();
        self.seen.calls.insert(1, Status::ReplayCancelled);
      },
      | "RefuseDelivery" => {
        assert_eq!(pick::<bool>(step, "byRelay"), self.world.has_small_relay(), "the run fits the mailboxes");
        // The mailbox stays full until the system ends, so that nothing but the refusal is seen.
        self.world.hold_full();
        self.held = true;
        if self.open.is_some() {
          self.end_open(true);
        } else {
          self.world.acknowledge();
        }
        self.world.await_refusal();
        self.seen.calls.insert(1, Status::DeliveryRefused);
      },
      | "LookupTimeout" => {
        self.world.time_out();
        self.see_answer();
      },
      | "CompleteCall" => {
        self.end_open(true);
        self.seen.calls.insert(1, Status::Completed);
      },
      | "RejectLateCall" => {
        if self.world.admits_late_write() {
          self.seen.calls.insert(2, Status::Started);
        }
      },
      | "RequestSystemTerminate" => {
        self.world.begin_shutdown();
        self.seen.phase = Phase::StoppingUser;
      },
      | "BeginPluginDrain" => {
        self.seen.phase = if self.world.terminated_early() { Phase::Terminated } else { Phase::DrainingPlugins };
      },
      | "FinishSystemTerminate" => {
        if take(&mut self.held) {
          self.world.go_on();
        }
        if self.world.terminated() {
          self.seen.phase = Phase::Terminated;
        }
      },
      | other => panic!("unexpected {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.seen.clone())
  }
}

impl Driver for ReplayInBatches {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ReplayInBatches> for Observed {
  fn from_driver(driver: &ReplayInBatches) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// The marker finds a later request in the mailbox and has to be sent again after a delay.
#[test]
fn an_overtaken_marker_waits_for_the_clock_of_the_system() {
  for snapshot in [false, true] {
    let mut world = Shutdown::build(snapshot, Startup::InFactory);
    world.queue_during_startup();
    world.stop_during_startup();
    // The constructor still blocks the plugin, so this request is behind the marker for certain.
    submit(&world.plugin, 2, snapshot);
    world.resume_factory(FactoryResult::Start);
    assert_eq!(world.entries.recv_timeout(wait()), Ok(2), "the request behind the marker is served");
    world.complete(1);
    world.complete(2);
    let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(100));
    assert!(world.system.when_terminated().try_await_result(pause).is_err(), "the retry waits for the clock");
    world.await_end();
  }
}

#[test]
#[ignore = "requires Quint or cached traces"]
fn termination_matches_quint() {
  replay_mbt(
    SPEC,
    &[
      ("replayAcrossTerminationTest", 10),
      ("replayBetweenBatchesTest", 10),
      ("failedLookupDrainTest", 6),
      ("failedBatchDrainTest", 7),
      ("cancelledReplayDrainTest", 8),
      ("timedOutLookupDrainTest", 7),
    ],
    ReplayInBatches::new,
  );
  replay_mbt(
    SPEC,
    &[("refusedLookupDrainTest", 6), ("refusedBatchDrainTest", 7), ("refusedAckDrainTest", 8)],
    ReplayInBatches::bounded,
  );
  for batch_size in [2, 3] {
    replay_mbt(SPEC, &[("refusedRelayDrainTest", 7)], || ReplayInBatches::small_relay(batch_size));
  }
  replay_mbt(SPEC, &[("restartedStoreCleanupTest", 7)], DeadLetterReplay::restarting);
  replay_mbt(SPEC, &[("fullMailboxCleanupTest", 6)], DeadLetterReplay::bounded);
  replay_mbt(SPEC, &[("discardQueuedFailureTest", 6), ("discardLateFailureTest", 6)], DeadLetterReplay::new);
  for snapshot in [false, true] {
    replay_mbt(
      SPEC,
      &[("fullMailboxDrainTest", 7), ("fullMailboxFailedStartTest", 4), ("fullMailboxPanicTest", 4)],
      || BoundedReplay::new(snapshot),
    );
    replay_mbt(
      SPEC,
      &[("priorityMailboxDrainTest", 7), ("priorityMailboxFailedStartTest", 4), ("priorityMailboxPanicTest", 4)],
      || BoundedReplay::prioritized(snapshot),
    );
    for startup in [Startup::InFactory, Startup::BeforeFactory] {
      replay_mbt(SPEC, &[("pendingStartTest", 6), ("failedStartTest", 4), ("panickingStartTest", 4)], || {
        Shutdown::build(snapshot, startup)
      });
    }
    replay_mbt(
      SPEC,
      &[("drainTest", 10), ("oneOpenTest", 10), ("closedAdmissionTest", 8), ("timeoutDrainTest", 8)],
      || Shutdown::new(snapshot),
    );
  }
  replay_mbt(SPEC, &[("failedSaveDrainTest", 8)], || Shutdown::new(true));
}

#[test]
#[ignore = "requires Quint or cached traces"]
fn termination_rejects_mutants() {
  let replays = [
    (
      "abandonedReplayTest",
      r#"step 4 ReadHighest.calls: expected {"1":{"tag":"Completed"},"2":{"tag":"Idle"}}, got {"1":{"tag":"FirstBatch"},"2":{"tag":"Idle"}}"#,
    ),
    (
      "releasedBetweenBatchesTest",
      r#"step 5 BeginPluginDrain.phase: expected {"tag":"Terminated"}, got {"tag":"DrainingPlugins"}"#,
    ),
  ];
  assert_rejects_run_mutants(SPEC, &replays, ReplayInBatches::new);
  let retained = [(
    "retainedAdmissionTest",
    r#"step 5 FinishSystemTerminate.phase: expected {"tag":"DrainingPlugins"}, got {"tag":"Terminated"}"#,
  )];
  assert_rejects_run_mutants(SPEC, &retained, ReplayInBatches::bounded);
  let retained = [(
    "retainedRelayTest",
    r#"step 6 FinishSystemTerminate.phase: expected {"tag":"DrainingPlugins"}, got {"tag":"Terminated"}"#,
  )];
  for batch_size in [2, 3] {
    assert_rejects_run_mutants(SPEC, &retained, || ReplayInBatches::small_relay(batch_size));
  }
  let lost_failure = [(
    "lostRestartFailureTest",
    r#"step 4 FailAfterRestart.calls: expected {"1":{"tag":"Completed"},"2":{"tag":"Idle"}}, got {"1":{"tag":"Cleaning"},"2":{"tag":"Idle"}}"#,
  )];
  assert_rejects_run_mutants(SPEC, &lost_failure, DeadLetterReplay::restarting);
  let lost_cleanup = [(
    "lostCleanupRetryTest",
    r#"step 3 RetryCleanup.calls: expected {"1":{"tag":"Completed"},"2":{"tag":"Idle"}}, got {"1":{"tag":"Cleaning"},"2":{"tag":"Idle"}}"#,
  )];
  assert_rejects_run_mutants(SPEC, &lost_cleanup, DeadLetterReplay::bounded);
  let pinned = r#"step 5 EndWithRetainedLetter.phase: expected {"tag":"DrainingPlugins"}, got {"tag":"Terminated"}"#;
  assert_rejects_run_mutants(
    SPEC,
    &[("pinnedQueuedFailureTest", pinned), ("pinnedLateFailureTest", pinned)],
    DeadLetterReplay::new,
  );
  let startup = [
    (
      "lostPendingCallTest",
      r#"step 3 FactoryReady.calls: expected {"1":{"tag":"Queued"},"2":{"tag":"Idle"}}, got {"1":{"tag":"Started"},"2":{"tag":"Idle"}}"#,
    ),
    (
      "strandedFactoryTest",
      r#"step 3 FactoryFailed.phase: expected {"tag":"WaitingForFactory"}, got {"tag":"Terminated"}"#,
    ),
  ];
  let cases = [
    (
      "releasedOnTimeoutTest",
      r#"step 5 BeginPluginDrain.phase: expected {"tag":"Terminated"}, got {"tag":"DrainingPlugins"}"#,
    ),
    (
      "earlyShutdownTest",
      r#"step 4 BeginPluginDrain.phase: expected {"tag":"Terminated"}, got {"tag":"DrainingPlugins"}"#,
    ),
    (
      "reversedStartTest",
      r#"step 3 StartCall.calls: expected {"1":{"tag":"Queued"},"2":{"tag":"Started"}}, got {"1":{"tag":"Started"},"2":{"tag":"Queued"}}"#,
    ),
  ];
  for snapshot in [false, true] {
    let lost_marker = [(
      "lostFullMailboxBarrierTest",
      r#"step 6 FinishSystemTerminate.phase: expected {"tag":"DrainingPlugins"}, got {"tag":"Terminated"}"#,
    )];
    assert_rejects_run_mutants(SPEC, &lost_marker, || BoundedReplay::new(snapshot));
    let overtaken = [(
      "overtakenRequestsTest",
      r#"step 3 DispatchPastMarker.calls: expected {"1":{"tag":"Queued"},"2":{"tag":"Queued"}}, got {"1":{"tag":"Started"},"2":{"tag":"Started"}}"#,
    )];
    assert_rejects_run_mutants(SPEC, &overtaken, || BoundedReplay::prioritized(snapshot));
    assert_rejects_run_mutants(SPEC, &startup, || Shutdown::build(snapshot, Startup::InFactory));
    assert_rejects_run_mutants(SPEC, &cases, || Shutdown::new(snapshot));
  }
  let cleanup = [(
    "skippedCleanupTest",
    r#"step 5 FailSave.calls: expected {"1":{"tag":"Completed"},"2":{"tag":"Idle"}}, got {"1":{"tag":"Cleaning"},"2":{"tag":"Idle"}}"#,
  )];
  assert_rejects_run_mutants(SPEC, &cleanup, || Shutdown::new(true));
}
