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

//! 1:1 MBT replay of `crates/actor/kernel/specs/interface/default_pinned_dispatcher_contract.qnt`
//! against `ActorSystem`, `Dispatchers`, `DispatcherPool`, and `DeadLetterListener`
//! (#1566).

use core::any::Any;
use std::{
  collections::{BTreeSet, HashSet},
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics},
    logging::{EventSink, LogEvent},
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::{
    message_queue::{MessageQueue, MessageQueueFactory},
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_actor_port::{
  sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const SYSTEM_NAME: &str = "DefaultPinnedMbt";
const PINNED_ALIAS_TARGET: &str = "pinned-target";
const PANICKING_MAILBOX: &str = "panicking-queue";
const THROUGHPUT_PINNED_TAG: i64 = 999;

fn test_timeout() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  default_mode: String,
  kind_of_default: String,
  bootstrap_present: bool,
  bootstrap_active: bool,
  default_throughput: i64,
  guardian_slot: i64,
  dead_letter_slot: i64,
  actor1_slot: i64,
  actor2_slot: i64,
  next_slot: i64,
  allocated_slots: BTreeSet<i64>,
  in_flight_actor: i64,
  rollback_count: i64,
  reentry_count: i64,
  balancing_kind: String,
  unregistered_custom_kind: String,
  reregistered_placement: String,
  last_action: String,
}

#[derive(Debug, Deserialize)]
struct TraceStep {
  action: String,
  state: SpecState,
}

#[derive(Debug, PartialEq, Eq)]
struct ObservedState {
  default_mode: String,
  kind_of_default: String,
  bootstrap_present: bool,
  bootstrap_active: bool,
  default_throughput: i64,
  guardian_slot: i64,
  dead_letter_slot: i64,
  actor1_slot: i64,
  actor2_slot: i64,
  next_slot: i64,
  allocated_slots: BTreeSet<i64>,
  in_flight_actor: i64,
  rollback_count: i64,
  reentry_count: i64,
  balancing_kind: String,
  unregistered_custom_kind: String,
  reregistered_placement: String,
  last_action: String,
}

#[derive(Debug)]
struct ReplayMismatch {
  step: usize,
  action: String,
  observed: ObservedState,
  expected: ObservedState,
}

impl ObservedState {
  fn from_spec(spec: &SpecState) -> Self {
    Self {
      default_mode: spec.default_mode.clone(),
      kind_of_default: spec.kind_of_default.clone(),
      bootstrap_present: spec.bootstrap_present,
      bootstrap_active: spec.bootstrap_active,
      default_throughput: spec.default_throughput,
      guardian_slot: spec.guardian_slot,
      dead_letter_slot: spec.dead_letter_slot,
      actor1_slot: spec.actor1_slot,
      actor2_slot: spec.actor2_slot,
      next_slot: spec.next_slot,
      allocated_slots: spec.allocated_slots.clone(),
      in_flight_actor: spec.in_flight_actor,
      rollback_count: spec.rollback_count,
      reentry_count: spec.reentry_count,
      balancing_kind: spec.balancing_kind.clone(),
      unregistered_custom_kind: spec.unregistered_custom_kind.clone(),
      reregistered_placement: spec.reregistered_placement.clone(),
      last_action: spec.last_action.clone(),
    }
  }
}

struct PinnedCounters {
  created: AtomicUsize,
  shut_down: AtomicUsize,
}

impl PinnedCounters {
  fn new() -> Arc<Self> {
    Arc::new(Self { created: AtomicUsize::new(0), shut_down: AtomicUsize::new(0) })
  }

  fn created(&self) -> usize {
    self.created.load(Ordering::Acquire)
  }

  fn shut_down(&self) -> usize {
    self.shut_down.load(Ordering::Acquire)
  }
}

struct TrackingExecutor {
  inner: Box<dyn DispatcherExecutor>,
  counters: Arc<PinnedCounters>,
  counted_shutdown: AtomicBool,
}

impl DispatcherExecutor for TrackingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.inner.execute(task)
  }

  fn shutdown(&self) {
    if !self.counted_shutdown.swap(true, Ordering::AcqRel) {
      self.counters.shut_down.fetch_add(1, Ordering::AcqRel);
    }
    self.inner.shutdown();
  }
}

struct TrackingFactory {
  inner: ThreadPoolExecutorFactory,
  counters: Arc<PinnedCounters>,
}

impl TrackingFactory {
  fn new(counters: Arc<PinnedCounters>) -> Arc<Self> {
    Arc::new(Self { inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()), counters })
  }
}

impl DispatcherExecutorFactory for TrackingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.inner.create(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counters.created.fetch_add(1, Ordering::AcqRel);
    Box::new(TrackingExecutor {
      inner: self.inner.create_pinned(name),
      counters: Arc::clone(&self.counters),
      counted_shutdown: AtomicBool::new(false),
    })
  }
}

struct BootstrapNamedThreads;

impl TaskExecutor for BootstrapNamedThreads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    thread::Builder::new().name("bootstrap-mbt".to_string()).spawn(task).expect("spawn bootstrap thread");
    Ok(())
  }
}

struct PanickingQueueFactory;

impl MessageQueueFactory for PanickingQueueFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    panic!("injected queue build failure");
  }
}

struct ThreadRecordingSink {
  events: Arc<Mutex<mpsc::Sender<(ThreadId, String)>>>,
}

impl EventSink for ThreadRecordingSink {
  fn publish(&self, _event: &dyn LogEvent) {
    let current = thread::current();
    let name = current.name().unwrap_or("").to_string();
    drop(self.events.lock().unwrap().send((current.id(), name)));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

enum InFlightCmd {
  SpawnChild(Arc<Mutex<mpsc::Sender<ActorRef>>>),
  Release,
}

struct ProbeThread(Arc<Mutex<mpsc::Sender<(ThreadId, String)>>>);

struct HoldInFlight {
  entered: Arc<Mutex<mpsc::Sender<()>>>,
  commands: Arc<Mutex<mpsc::Receiver<InFlightCmd>>>,
  completed: Arc<Mutex<mpsc::Sender<()>>>,
}

struct ProbeActor;

impl Actor for ProbeActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ProbeThread(tx)) = message.downcast_ref::<ProbeThread>() {
      let current = thread::current();
      let name = current.name().unwrap_or("").to_string();
      tx.lock().unwrap().send((current.id(), name)).unwrap();
    } else if let Some(hold) = message.downcast_ref::<HoldInFlight>() {
      hold.entered.lock().unwrap().send(()).unwrap();
      loop {
        match hold.commands.lock().unwrap().recv_timeout(test_timeout()).expect("in-flight command") {
          | InFlightCmd::SpawnChild(reply) => {
            let child = context.actor_of(Props::new(|| ProbeActor), "reentrant-actor2").expect("reentrant spawn");
            reply.lock().unwrap().send(child).unwrap();
          },
          | InFlightCmd::Release => {
            hold.completed.lock().unwrap().send(()).unwrap();
            break;
          },
        }
      }
    }
    Ok(())
  }
}

struct Driver {
  system: Option<ActorSystem>,
  counters: Arc<PinnedCounters>,
  baseline_pinned: usize,
  sink_rx: Option<mpsc::Receiver<(ThreadId, String)>>,
  dead_letter_ref: Option<ActorRef>,
  actor1_ref: Option<ActorRef>,
  actor2_ref: Option<ActorRef>,
  dead_letter_tid: Option<ThreadId>,
  actor1_tid: Option<ThreadId>,
  actor2_tid: Option<ThreadId>,
  in_flight_cmd_tx: Option<mpsc::Sender<InFlightCmd>>,
  in_flight_done_rx: Option<mpsc::Receiver<()>>,
  default_mode: String,
  kind_of_default: String,
  bootstrap_present: bool,
  bootstrap_active: bool,
  default_throughput: i64,
  guardian_slot: i64,
  dead_letter_slot: i64,
  actor1_slot: i64,
  actor2_slot: i64,
  next_slot: i64,
  allocated_slots: BTreeSet<i64>,
  in_flight_actor: i64,
  rollback_count: i64,
  reentry_count: i64,
  balancing_kind: String,
  unregistered_custom_kind: String,
  reregistered_placement: String,
  last_action: String,
}

impl Driver {
  fn new() -> Self {
    Self {
      system: None,
      counters: PinnedCounters::new(),
      baseline_pinned: 0,
      sink_rx: None,
      dead_letter_ref: None,
      actor1_ref: None,
      actor2_ref: None,
      dead_letter_tid: None,
      actor1_tid: None,
      actor2_tid: None,
      in_flight_cmd_tx: None,
      in_flight_done_rx: None,
      default_mode: "Default".to_string(),
      kind_of_default: "Default".to_string(),
      bootstrap_present: false,
      bootstrap_active: false,
      default_throughput: 5,
      guardian_slot: 0,
      dead_letter_slot: 0,
      actor1_slot: 0,
      actor2_slot: 0,
      next_slot: 2,
      allocated_slots: BTreeSet::new(),
      in_flight_actor: 0,
      rollback_count: 0,
      reentry_count: 0,
      balancing_kind: "None".to_string(),
      unregistered_custom_kind: "None".to_string(),
      reregistered_placement: "None".to_string(),
      last_action: "init".to_string(),
    }
  }

  fn is_pinned(&self) -> bool {
    self.default_mode == "Pinned" || self.default_mode == "AliasedPinned"
  }

  fn kind_tag(kind: Option<DispatcherKind>) -> String {
    match kind {
      | Some(DispatcherKind::Pinned) => "Pinned".to_string(),
      | Some(DispatcherKind::Balancing) => "Balancing".to_string(),
      | Some(DispatcherKind::ForkJoin) => "ForkJoin".to_string(),
      | Some(DispatcherKind::Default) => "Default".to_string(),
      | Some(DispatcherKind::Manual) => "Manual".to_string(),
      | Some(DispatcherKind::CallingThread) => "CallingThread".to_string(),
      | None => "None".to_string(),
    }
  }

  fn throughput_tag(tp: Throughput) -> i64 {
    if tp == Throughput::new(u32::MAX) {
      THROUGHPUT_PINNED_TAG
    } else {
      i64::from(tp.messages())
    }
  }

  fn wait_for_shutdowns(&self, expected: usize, context: &str) {
    let deadline = Instant::now() + test_timeout();
    let poll = TestTimeFactor::from_env().dilated(Duration::from_millis(5));
    while self.counters.shut_down() < expected {
      assert!(
        Instant::now() < deadline,
        "timed out waiting for pinned shutdowns ({context}): created {}, shut_down {}, expected {expected}",
        self.counters.created(),
        self.counters.shut_down()
      );
      thread::sleep(poll);
    }
  }

  fn build_system(&mut self, dispatchers: Dispatchers, alias_target: Option<&str>, with_bootstrap: bool) {
    if let Some(mut old) = self.system.take() {
      old.terminate_and_run();
    }
    let mut settings = DispatchSettings::new();
    settings.define_mailbox(PANICKING_MAILBOX, MailboxDefinition::new(None, None));
    settings.set_mailbox_kind(
      PANICKING_MAILBOX,
      MailboxKind::Custom(Arc::new(PanickingQueueFactory), MailboxSemantics::Unbounded),
    );
    if let Some(target) = alias_target {
      settings.alias_dispatcher(DEFAULT_DISPATCHER_ID, target);
    }
    let mut setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(settings)
      .with_setup(dispatchers);
    if with_bootstrap {
      setup = setup.with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(BootstrapNamedThreads)));
    }
    let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
    let (sink_tx, sink_rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ThreadRecordingSink { events: Arc::new(Mutex::new(sink_tx)) }));
    self.sink_rx = Some(sink_rx);
    self.default_throughput = Self::throughput_tag(system.dispatcher().throughput());
    self.guardian_slot = 1;
    self.allocated_slots.clear();
    self.allocated_slots.insert(1);
    self.system = Some(system);
  }

  fn probe_actor(system: &ActorSystem, actor: &ActorRef) -> (ThreadId, String) {
    let (tx, rx) = mpsc::channel();
    actor.tell(ProbeThread(Arc::new(Mutex::new(tx))), system.dead_letters());
    rx.recv_timeout(test_timeout()).expect("actor answered thread probe")
  }

  fn assert_distinct_pinned_threads(&self) {
    if !self.is_pinned() {
      return;
    }
    let mut seen = HashSet::new();
    for tid in [self.dead_letter_tid, self.actor1_tid, self.actor2_tid].into_iter().flatten() {
      assert!(seen.insert(tid), "pinned default actors must run on distinct threads");
    }
  }

  fn configure_default_pinned(&mut self, with_bootstrap: bool) {
    self.counters = PinnedCounters::new();
    let factory = TrackingFactory::new(Arc::clone(&self.counters));
    let dispatchers = Dispatchers::with_defaults().with_pinned(DEFAULT_DISPATCHER_ID, factory);
    self.kind_of_default = Self::kind_tag(dispatchers.kind_of(DEFAULT_DISPATCHER_ID));
    self.default_mode = "Pinned".to_string();
    self.bootstrap_present = with_bootstrap;
    self.bootstrap_active = false;
    self.build_system(dispatchers, None, with_bootstrap);
    self.baseline_pinned = self.counters.created().saturating_sub(self.counters.shut_down());
    assert!(self.baseline_pinned >= 1, "pinned default startup creates dedicated pinned executors");
    self.last_action = "configureDefaultPinned".to_string();
  }

  fn configure_aliased_pinned(&mut self, with_bootstrap: bool) {
    self.counters = PinnedCounters::new();
    let factory = TrackingFactory::new(Arc::clone(&self.counters));
    let dispatchers = Dispatchers::with_defaults().with_pinned(PINNED_ALIAS_TARGET, factory);
    self.kind_of_default = Self::kind_tag(dispatchers.kind_of(PINNED_ALIAS_TARGET));
    self.default_mode = "AliasedPinned".to_string();
    self.bootstrap_present = with_bootstrap;
    self.bootstrap_active = false;
    self.build_system(dispatchers, Some(PINNED_ALIAS_TARGET), with_bootstrap);
    self.baseline_pinned = self.counters.created().saturating_sub(self.counters.shut_down());
    assert!(self.baseline_pinned >= 1, "aliased pinned startup creates dedicated pinned executors");
    self.last_action = "configureAliasedPinned".to_string();
  }

  fn reregister_default_shared(&mut self) {
    self.counters = PinnedCounters::new();
    let factory = TrackingFactory::new(Arc::clone(&self.counters));
    let dispatchers = Dispatchers::with_defaults()
      .with_pinned(DEFAULT_DISPATCHER_ID, Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>)
      .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    self.kind_of_default = Self::kind_tag(dispatchers.kind_of(DEFAULT_DISPATCHER_ID));
    self.default_mode = "Shared".to_string();
    self.bootstrap_active = self.bootstrap_present;
    self.build_system(dispatchers, None, self.bootstrap_present);
    self.baseline_pinned = 0;
    assert_eq!(self.counters.created(), 0, "shared default creates 0 pinned executors");
    self.last_action = "reregisterDefaultShared".to_string();
  }

  fn reregister_balancing_shared(&mut self) {
    let factory = TrackingFactory::new(PinnedCounters::new());
    let dispatchers =
      Dispatchers::new(vec![DispatcherConfig { id: "balancing".to_string(), kind: DispatcherKind::Balancing }])
        .with_executor("balancing", factory, Throughput::new(5));
    self.balancing_kind = Self::kind_tag(dispatchers.kind_of("balancing"));
    self.last_action = "reregisterBalancingShared".to_string();
  }

  fn query_unregistered_custom(&mut self) {
    let dispatchers = Dispatchers::with_defaults();
    self.unregistered_custom_kind = Self::kind_tag(dispatchers.kind_of("unregistered-custom"));
    self.last_action = "queryUnregisteredCustom".to_string();
  }

  fn evaluate_reregistered_shared_placement(&mut self) {
    let counters = PinnedCounters::new();
    let factory = TrackingFactory::new(Arc::clone(&counters));
    let dispatchers = Dispatchers::with_defaults()
      .with_pinned(DEFAULT_DISPATCHER_ID, Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>)
      .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("ReregisteredSharedMbt", Arc::new(ChannelBoundary::new()), setup);
    let actor = system.actor_of(Props::new(|| ProbeActor));
    let (_tid, _name) = Self::probe_actor(&system, &actor);
    self.reregistered_placement =
      if counters.created() == 0 { "SharedPoolSlot".to_string() } else { "DedicatedPinnedExecutor".to_string() };
    system.terminate_and_run();
    self.last_action = "evaluateReregisteredSharedPlacement".to_string();
  }

  fn start_dead_letter_listener(&mut self) {
    let system = self.system.as_mut().expect("system configured");
    let before = self.counters.created();
    let listener = system.start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));
    let dead = system.dead_letters();
    dead.tell("mbt-dead-letter", dead.clone());
    let (tid, name) = self.sink_rx.as_ref().unwrap().recv_timeout(test_timeout()).expect("dead letter logged");
    if self.is_pinned() {
      assert_eq!(self.counters.created(), before + 1, "deadLetterListener must allocate a dedicated pinned executor");
      assert!(!name.starts_with("bootstrap-mbt"), "pinned deadLetterListener must not run on bootstrap thread");
      self.dead_letter_slot = self.next_slot;
      self.allocated_slots.insert(self.next_slot);
      self.next_slot += 1;
    } else {
      assert_eq!(self.counters.created(), before, "shared deadLetterListener must not allocate a pinned executor");
      if self.bootstrap_active {
        assert_eq!(name, "bootstrap-mbt");
      }
      self.dead_letter_slot = 1;
    }
    self.dead_letter_ref = Some(listener);
    self.dead_letter_tid = Some(tid);
    self.assert_distinct_pinned_threads();
    self.last_action = "startDeadLetterListener".to_string();
  }

  fn spawn_actor(&mut self, which: i64) {
    let system = self.system.as_mut().expect("system configured");
    let before = self.counters.created();
    let actor = system.actor_of(Props::new(|| ProbeActor));
    let (tid, name) = Self::probe_actor(system, &actor);
    let slot = if self.is_pinned() {
      assert_eq!(self.counters.created(), before + 1, "pinned actor must allocate a dedicated pinned executor");
      assert!(!name.starts_with("bootstrap-mbt"), "pinned actor must not run on bootstrap thread");
      let allocated = self.next_slot;
      self.allocated_slots.insert(allocated);
      self.next_slot += 1;
      allocated
    } else {
      assert_eq!(self.counters.created(), before);
      if self.bootstrap_active {
        assert_eq!(name, "bootstrap-mbt");
      }
      1
    };
    if which == 1 {
      self.actor1_ref = Some(actor);
      self.actor1_tid = Some(tid);
      self.actor1_slot = slot;
      self.last_action = "spawnActor1".to_string();
    } else {
      self.actor2_ref = Some(actor);
      self.actor2_tid = Some(tid);
      self.actor2_slot = slot;
      self.last_action = "spawnActor2".to_string();
    }
    self.assert_distinct_pinned_threads();
  }

  fn begin_in_flight(&mut self, actor_idx: i64) {
    assert_eq!(actor_idx, 1, "MBT traces enter in-flight on actor 1");
    let system = self.system.as_ref().expect("system configured");
    let actor1 = self.actor1_ref.as_ref().expect("actor1 live");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (cmd_tx, cmd_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    actor1.tell(
      HoldInFlight {
        entered: Arc::new(Mutex::new(entered_tx)),
        commands: Arc::new(Mutex::new(cmd_rx)),
        completed: Arc::new(Mutex::new(done_tx)),
      },
      system.dead_letters(),
    );
    entered_rx.recv_timeout(test_timeout()).expect("actor1 entered in-flight turn");
    self.in_flight_cmd_tx = Some(cmd_tx);
    self.in_flight_done_rx = Some(done_rx);
    self.in_flight_actor = actor_idx;
    self.last_action = "beginInFlight".to_string();
  }

  fn reenter_spawn_actor2(&mut self) {
    let before = self.counters.created();
    let (reply_tx, reply_rx) = mpsc::channel();
    self
      .in_flight_cmd_tx
      .as_ref()
      .expect("actor1 in-flight")
      .send(InFlightCmd::SpawnChild(Arc::new(Mutex::new(reply_tx))))
      .unwrap();
    let child = reply_rx.recv_timeout(test_timeout()).expect("reentrant child spawned");
    let system = self.system.as_ref().expect("system configured");
    let (tid, _name) = Self::probe_actor(system, &child);
    assert_eq!(self.counters.created(), before + 1, "reentrant actor2 allocates dedicated pinned executor");
    self.actor2_ref = Some(child);
    self.actor2_tid = Some(tid);
    self.actor2_slot = self.next_slot;
    self.allocated_slots.insert(self.next_slot);
    self.next_slot += 1;
    self.reentry_count += 1;
    self.assert_distinct_pinned_threads();
    self.last_action = "reenterSpawnActor2".to_string();
  }

  fn complete_in_flight(&mut self) {
    self.in_flight_cmd_tx.take().expect("in-flight active").send(InFlightCmd::Release).unwrap();
    self.in_flight_done_rx.take().unwrap().recv_timeout(test_timeout()).expect("in-flight turn completed");
    self.in_flight_actor = 0;
    self.last_action = "completeInFlight".to_string();
  }

  /// An actor whose mailbox cannot be built fails in its `Create`, the first work of
  /// its pinned dispatcher. That work makes the executor (`Dispatcher.scala:52-66`),
  /// and the stop of the actor gives it up again.
  fn fail_build_and_rollback(&mut self) {
    let system = self.system.as_mut().expect("system configured");
    let created_before = self.counters.created();
    let shut_before = self.counters.shut_down();
    let probe = system.system_actor_of(Props::new(|| ProbeActor).with_mailbox(PANICKING_MAILBOX), "panicking-probe");
    drop(probe);
    self.wait_for_shutdowns(shut_before + 1, "failBuildAndRollback");
    assert_eq!(self.counters.created(), created_before + 1, "the failed actor had one pinned executor of its own");
    self.next_slot += 1;
    self.rollback_count += 1;
    self.last_action = "failBuildAndRollback".to_string();
  }

  fn stop_actor(&mut self, which: i64) {
    let shut_before = self.counters.shut_down();
    let (actor, label) = match which {
      | 1 => (self.actor1_ref.take().expect("actor1 live"), "stopActor1"),
      | 2 => (self.actor2_ref.take().expect("actor2 live"), "stopActor2"),
      | 3 => (self.dead_letter_ref.take().expect("deadLetterListener live"), "stopDeadLetterListener"),
      | other => panic!("unexpected stop target {other}"),
    };
    let system = self.system.as_mut().expect("system configured");
    actor.tell(PoisonPill, system.dead_letters());
    if self.is_pinned() {
      self.wait_for_shutdowns(shut_before + 1, label);
    }
    match which {
      | 1 => {
        if self.actor1_slot >= 2 {
          self.allocated_slots.remove(&self.actor1_slot);
        }
        self.actor1_slot = 0;
        self.actor1_tid = None;
      },
      | 2 => {
        if self.actor2_slot >= 2 {
          self.allocated_slots.remove(&self.actor2_slot);
        }
        self.actor2_slot = 0;
        self.actor2_tid = None;
      },
      | 3 => {
        if self.dead_letter_slot >= 2 {
          self.allocated_slots.remove(&self.dead_letter_slot);
        }
        self.dead_letter_slot = 0;
        self.dead_letter_tid = None;
      },
      | _ => {},
    }
    self.last_action = label.to_string();
  }

  fn live_expected_pinned(&self) -> usize {
    if !self.is_pinned() {
      return 0;
    }
    let dead_letter = usize::from(self.dead_letter_slot > 0);
    let a1 = usize::from(self.actor1_slot > 0);
    let a2 = usize::from(self.actor2_slot > 0);
    self.baseline_pinned + dead_letter + a1 + a2
  }

  fn observe(&self) -> ObservedState {
    let live_actual = self.counters.created().saturating_sub(self.counters.shut_down());
    let leaked = live_actual.saturating_sub(self.live_expected_pinned());
    let mut allocated_slots = self.allocated_slots.clone();
    for offset in 0..leaked {
      allocated_slots.insert(9_000 + offset as i64);
    }
    ObservedState {
      default_mode: self.default_mode.clone(),
      kind_of_default: self.kind_of_default.clone(),
      bootstrap_present: self.bootstrap_present,
      bootstrap_active: self.bootstrap_active,
      default_throughput: self.default_throughput,
      guardian_slot: self.guardian_slot,
      dead_letter_slot: self.dead_letter_slot,
      actor1_slot: self.actor1_slot,
      actor2_slot: self.actor2_slot,
      next_slot: self.next_slot,
      allocated_slots,
      in_flight_actor: self.in_flight_actor,
      rollback_count: self.rollback_count,
      reentry_count: self.reentry_count,
      balancing_kind: self.balancing_kind.clone(),
      unregistered_custom_kind: self.unregistered_custom_kind.clone(),
      reregistered_placement: self.reregistered_placement.clone(),
      last_action: self.last_action.clone(),
    }
  }
}

impl Drop for Driver {
  fn drop(&mut self) {
    if let Some(mut system) = self.system.take() {
      system.terminate_and_run();
    }
  }
}

fn replay_trace(name: &str, steps: &[TraceStep]) -> Result<(), Box<ReplayMismatch>> {
  let mut driver = Driver::new();
  for (idx, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "init" => {},
      | "configureDefaultPinned(false)" => driver.configure_default_pinned(false),
      | "configureDefaultPinned(true)" => driver.configure_default_pinned(true),
      | "configureAliasedPinned(false)" => driver.configure_aliased_pinned(false),
      | "configureAliasedPinned(true)" => driver.configure_aliased_pinned(true),
      | "reregisterDefaultShared" => driver.reregister_default_shared(),
      | "reregisterBalancingShared" => driver.reregister_balancing_shared(),
      | "queryUnregisteredCustom" => driver.query_unregistered_custom(),
      | "evaluateReregisteredSharedPlacement" => driver.evaluate_reregistered_shared_placement(),
      | "startDeadLetterListener" => driver.start_dead_letter_listener(),
      | "spawnActor1" => driver.spawn_actor(1),
      | "spawnActor2" => driver.spawn_actor(2),
      | "beginInFlight(1)" => driver.begin_in_flight(1),
      | "reenterSpawnActor2" => driver.reenter_spawn_actor2(),
      | "completeInFlight" => driver.complete_in_flight(),
      | "failBuildAndRollback" => driver.fail_build_and_rollback(),
      | "stopActor1" => driver.stop_actor(1),
      | "stopActor2" => driver.stop_actor(2),
      | "stopDeadLetterListener" => driver.stop_actor(3),
      | "bugDefaultKindAlwaysDefault" => driver.configure_default_pinned(false),
      | "bugDeadLetterNotPinned" => driver.start_dead_letter_listener(),
      | "bugFailedBuildLeaksSlot" => driver.fail_build_and_rollback(),
      | "bugBalancingOverwrittenToForkJoin" => driver.reregister_balancing_shared(),
      | other => panic!("{name} step {idx}: unexpected action {other}"),
    }
    let observed = driver.observe();
    let expected = ObservedState::from_spec(&step.state);
    if observed != expected {
      return Err(Box::new(ReplayMismatch { step: idx, action: step.action.clone(), observed, expected }));
    }
  }
  Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  default_pinned_with_dead_letter_and_actors_test: Vec<TraceStep>,
  #[serde(default)]
  default_pinned_with_bootstrap_runs_pinned_test: Vec<TraceStep>,
  #[serde(default)]
  default_pinned_ignores_bootstrap_and_reregister_test: Vec<TraceStep>,
  #[serde(default)]
  aliased_pinned_with_dead_letter_test: Vec<TraceStep>,
  #[serde(default)]
  abnormal_in_flight_reentry_and_rollback_test: Vec<TraceStep>,
  #[serde(default)]
  pure_policy_edge_cases_test: Vec<TraceStep>,
  #[serde(default)]
  bug_default_kind_always_default_test: Vec<TraceStep>,
  #[serde(default)]
  bug_dead_letter_not_pinned_test: Vec<TraceStep>,
  #[serde(default)]
  bug_failed_build_leaks_slot_test: Vec<TraceStep>,
  #[serde(default)]
  bug_balancing_overwritten_to_fork_join_test: Vec<TraceStep>,
}

#[test]
fn default_pinned_dispatcher_matches_quint_spec() {
  let traces: Traces = itf::from_str(include_str!("default_pinned_dispatcher_traces.json")).expect("valid trace json");
  for (name, steps) in [
    ("defaultPinnedWithDeadLetterAndActorsTest", &traces.default_pinned_with_dead_letter_and_actors_test),
    ("defaultPinnedWithBootstrapRunsPinnedTest", &traces.default_pinned_with_bootstrap_runs_pinned_test),
    ("defaultPinnedIgnoresBootstrapAndReregisterTest", &traces.default_pinned_ignores_bootstrap_and_reregister_test),
    ("aliasedPinnedWithDeadLetterTest", &traces.aliased_pinned_with_dead_letter_test),
    ("abnormalInFlightReentryAndRollbackTest", &traces.abnormal_in_flight_reentry_and_rollback_test),
    ("purePolicyEdgeCasesTest", &traces.pure_policy_edge_cases_test),
  ] {
    assert!(!steps.is_empty(), "{name} trace must not be empty");
    replay_trace(name, steps).unwrap_or_else(|mismatch| {
      panic!(
        "{name} step {} ({}) mismatch:\n  observed: {:?}\n  expected: {:?}",
        mismatch.step, mismatch.action, mismatch.observed, mismatch.expected
      )
    });
  }
}

#[test]
fn default_pinned_dispatcher_rejects_broken_mutants() {
  let m1: Traces = itf::from_str(include_str!("default_pinned_dispatcher_default_kind_always_default_traces.json"))
    .expect("valid mutant 1");
  let diff1 = replay_trace("bugDefaultKindAlwaysDefaultTest", &m1.bug_default_kind_always_default_test)
    .expect_err("mutant 1 must disagree with runtime");
  assert_eq!(diff1.step, 1);
  assert_eq!(diff1.action, "bugDefaultKindAlwaysDefault");
  assert_eq!(diff1.observed.kind_of_default, "Pinned");
  assert_eq!(diff1.expected.kind_of_default, "Default");

  let m2: Traces = itf::from_str(include_str!("default_pinned_dispatcher_dead_letter_not_pinned_traces.json"))
    .expect("valid mutant 2");
  let diff2 = replay_trace("bugDeadLetterNotPinnedTest", &m2.bug_dead_letter_not_pinned_test)
    .expect_err("mutant 2 must disagree with runtime");
  assert_eq!(diff2.step, 2);
  assert_eq!(diff2.action, "bugDeadLetterNotPinned");
  assert_eq!(diff2.observed.dead_letter_slot, 2);
  assert_eq!(diff2.expected.dead_letter_slot, 1);

  let m3: Traces = itf::from_str(include_str!("default_pinned_dispatcher_failed_build_leaks_slot_traces.json"))
    .expect("valid mutant 3");
  let diff3 = replay_trace("bugFailedBuildLeaksSlotTest", &m3.bug_failed_build_leaks_slot_test)
    .expect_err("mutant 3 must disagree with runtime");
  assert_eq!(diff3.step, 2);
  assert_eq!(diff3.action, "bugFailedBuildLeaksSlot");
  assert_eq!(diff3.observed.allocated_slots, BTreeSet::from([1]));
  assert_eq!(diff3.expected.allocated_slots, BTreeSet::from([1, 2]));

  let m4: Traces =
    itf::from_str(include_str!("default_pinned_dispatcher_balancing_overwritten_to_fork_join_traces.json"))
      .expect("valid mutant 4");
  let diff4 = replay_trace("bugBalancingOverwrittenToForkJoinTest", &m4.bug_balancing_overwritten_to_fork_join_test)
    .expect_err("mutant 4 must disagree with runtime");
  assert_eq!(diff4.step, 1);
  assert_eq!(diff4.action, "bugBalancingOverwrittenToForkJoin");
  assert_eq!(diff4.observed.balancing_kind, "Balancing");
  assert_eq!(diff4.expected.balancing_kind, "ForkJoin");
}
