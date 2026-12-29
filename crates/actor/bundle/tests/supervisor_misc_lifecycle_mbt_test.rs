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

//! Replays `crates/actor/kernel/specs/interface/supervisor_misc_lifecycle_contract.qnt` traces
//! against the real `fraktor-actor` production implementation for:
//! - GAP-SUP-006: pre-creation check failures (top-level/child actor & router)
//! - GAP-SUP-008: supervision hierarchy stress transitions
//! - GAP-SUP-009: arbitrary dispatcher (`PinnedDispatcher` + shared) restart
//! - GAP-SUP-010: `handleChildTerminated` same-name child recreation and terminating-parent
//!   `IllegalStateException`

use core::{
  num::NonZeroUsize,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  panic::panic_any,
  sync::{mpsc, Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory, UnwindCatcher};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxKind;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxSemantics;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::message_queue::MessageQueue;
use fraktor_actor_kernel::kernel::dispatch::message_queue::MessageQueueFactory;
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::dispatch::Throughput;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, ImplicitSender};
use serde::Deserialize;

use fraktor_actor::adaptor;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const ERROR_MAILBOX: &str = "error-mailbox";
const DISP_SYSTEM_NAME: &str = "SupervisorMiscDisp";
const PINNED_DISPATCHER: &str = "pinned-dispatcher";
const SHARED_DISPATCHER: &str = "test-dispatcher";
const PINNED_THREAD_PREFIX: &str = "SupervisorMiscDisp-pinned-dispatcher-";
const SHARED_THREAD_PREFIX: &str = "SupervisorMiscDisp-test-dispatcher-";
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
struct DeliberateFailure(&'static str);

const FAILURE: DeliberateFailure = DeliberateFailure("deliberate test failure");

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum StressPhase {
  #[default]
  #[serde(rename = "SRunning")]
  Running,
  #[serde(rename = "SStopped")]
  Stopped,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum PendingRecovery {
  #[default]
  NoPending,
  PendingResume,
  PendingRestart,
  PendingStop,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ParentPhase {
  #[default]
  #[serde(rename = "PRunning")]
  Running,
  #[serde(rename = "PTerminating")]
  Terminating,
  #[serde(rename = "PTerminated")]
  Terminated,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct PreCreationState {
  top_level_init_logs: usize,
  top_level_terminated: usize,
  child_config_logs: usize,
  child_escalated: usize,
  name_reserved_leaked: bool,
  expected_top_level_fails: usize,
  expected_child_fails: usize,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct StressState {
  phase: StressPhase,
  child_uid: usize,
  child_instance: usize,
  suspended: bool,
  failed: bool,
  pending_recovery: PendingRecovery,
  pending_pings: usize,
  pending_ping_of_death: bool,
  processed_while_suspended_or_failed: bool,
  stopped_while_suspended_or_failed: bool,
  pongs_received: usize,
  replacements: usize,
  steps_taken: usize,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct DispatcherState {
  pinned_instance: usize,
  shared_instance: usize,
  pinned_attached: bool,
  shared_attached: bool,
  pinned_post_restarts: usize,
  shared_post_restarts: usize,
  pinned_status_requests: usize,
  shared_status_requests: usize,
  pinned_status_ok: usize,
  shared_status_ok: usize,
  expected_pinned_restarts: usize,
  expected_shared_restarts: usize,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ChildTermState {
  parent_phase: ParentPhase,
  has_child: bool,
  child_uid: usize,
  recreated_count: usize,
  recreated_fresh_uid: bool,
  illegal_state_logs: usize,
  expected_illegal_state_logs: usize,
  child_created_while_terminating: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct WorldState {
  pre_creation: PreCreationState,
  stress: StressState,
  dispatcher: DispatcherState,
  child_term: ChildTermState,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  w: WorldState,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: WorldState,
  actual: WorldState,
}

struct ThrowingQueue;

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    panic_any(FAILURE)
  }
}

struct Creator {
  target: ActorRef,
  next_name: u32,
}

impl Actor for Creator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.next_name);
    self.next_name += 1;
    match context.actor_of(props.clone(), &name) {
      | Ok(child) => context.sender().tell(child, context.self_ref()),
      | Err(ActorCreationError::Configuration(error)) => {
        assert!(context.actor_of(Props::empty(), &name).is_ok(), "failed child name remained reserved");
        panic_any(error);
      },
      | Err(other) => panic!("unexpected refusal: {other:?}"),
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let target = self.target.clone();
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |child, failure| {
        target.tell((child.clone(), failure.clone()), child.clone());
        Directive::Stop
      },
    )
  }
}

fn creator_props(target: &ActorRef, fail: bool, router: bool) -> Props {
  let target = target.clone();
  let mut props = Props::new(move || Creator { target: target.clone(), next_name: 0 });
  if fail {
    props = props.with_mailbox(ERROR_MAILBOX);
  }
  if router {
    props = props.with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  }
  props
}

#[derive(Default)]
struct StressShared {
  suspended_or_failed: AtomicBool,
  processed_violation: AtomicBool,
  stopped_violation: AtomicBool,
  pongs_sent: AtomicUsize,
  pongs_at_fail: AtomicUsize,
  leaf_pongs_sent: AtomicUsize,
  leaf_pongs_at_fail: AtomicUsize,
  ping_of_death_processed: AtomicBool,
  decider_invocations: AtomicUsize,
  child_creations: AtomicUsize,
  last_pong_instance: AtomicUsize,
  replacements: AtomicUsize,
  child_slot: Mutex<Option<ActorRef>>,
  leaf_slots: Mutex<Vec<ActorRef>>,
}

#[derive(Clone, Copy)]
enum StressCmd {
  Ping,
  Fail(Directive),
  PingOfDeath,
}

#[derive(Clone, Copy, Debug)]
struct StressFault(Directive);

struct StressLeaf {
  shared: Arc<StressShared>,
}

impl Actor for StressLeaf {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"leaf-ping") {
      if self.shared.suspended_or_failed.load(Ordering::SeqCst) {
        self.shared.processed_violation.store(true, Ordering::SeqCst);
      }
      self.shared.leaf_pongs_sent.fetch_add(1, Ordering::SeqCst);
      context.sender().tell("leaf-pong", context.self_ref());
    };
    Ok(())
  }
}

struct StressChild {
  shared: Arc<StressShared>,
  instance_id: usize,
}

impl StressChild {
  fn spawn_leaves(&self, context: &mut ActorContext<'_>) {
    let leaves: Vec<ActorRef> = ["branch-a", "branch-b"]
      .into_iter()
      .map(|name| {
        let s = Arc::clone(&self.shared);
        context.actor_of(Props::new(move || StressLeaf { shared: Arc::clone(&s) }), name).expect("leaf")
      })
      .collect();
    *self.shared.leaf_slots.lock().expect("leaves") = leaves;
  }
}

impl Actor for StressChild {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.spawn_leaves(context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let suspended = self.shared.suspended_or_failed.load(Ordering::SeqCst);
    if let Some(&cmd) = message.downcast_ref::<StressCmd>() {
      match cmd {
        | StressCmd::Ping => {
          if suspended {
            self.shared.processed_violation.store(true, Ordering::SeqCst);
          }
          self.shared.last_pong_instance.store(self.instance_id, Ordering::SeqCst);
          self.shared.pongs_sent.fetch_add(1, Ordering::SeqCst);
          context.sender().tell("pong", context.self_ref());
        },
        | StressCmd::Fail(directive) => {
          self.shared.pongs_at_fail.store(self.shared.pongs_sent.load(Ordering::SeqCst), Ordering::SeqCst);
          self.shared.leaf_pongs_at_fail.store(self.shared.leaf_pongs_sent.load(Ordering::SeqCst), Ordering::SeqCst);
          self.shared.suspended_or_failed.store(true, Ordering::SeqCst);
          panic_any(StressFault(directive));
        },
        | StressCmd::PingOfDeath => {
          if suspended {
            self.shared.stopped_violation.store(true, Ordering::SeqCst);
          }
          self.shared.ping_of_death_processed.store(true, Ordering::SeqCst);
          context.stop(&context.self_ref());
        },
      }
    };
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.spawn_leaves(context);
    self.shared.suspended_or_failed.store(false, Ordering::SeqCst);
    Ok(())
  }
}

fn spawn_stress_worker(context: &mut ActorContext<'_>, shared: &Arc<StressShared>) -> ActorRef {
  let s = Arc::clone(shared);
  let props = Props::new(move || {
    let instance_id = s.child_creations.fetch_add(1, Ordering::SeqCst) + 1;
    StressChild { shared: Arc::clone(&s), instance_id }
  });
  let child = context.actor_of(props, "worker").expect("worker");
  context.watch(&child).expect("a first watch is accepted");
  *shared.child_slot.lock().expect("slot") = Some(child.clone());
  child
}

struct StressParent {
  shared: Arc<StressShared>,
}

impl Actor for StressParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    spawn_stress_worker(context, &self.shared);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.shared.ping_of_death_processed.load(Ordering::SeqCst) {
        context.stop(&context.self_ref());
        return Ok(());
      }
      let old_ref = terminated.target().clone();
      let fresh = spawn_stress_worker(context, &self.shared);
      assert_ne!(fresh, old_ref, "replacement child must be a distinct ActorRef");
      assert_ne!(fresh.uid(), old_ref.uid(), "replacement child must have a distinct UID");
      self.shared.replacements.fetch_add(1, Ordering::SeqCst);
      self.shared.suspended_or_failed.store(false, Ordering::SeqCst);
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = Arc::clone(&self.shared);
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |_child, failure| {
        shared.decider_invocations.fetch_add(1, Ordering::SeqCst);
        if shared.pongs_sent.load(Ordering::SeqCst) > shared.pongs_at_fail.load(Ordering::SeqCst)
          || shared.leaf_pongs_sent.load(Ordering::SeqCst) > shared.leaf_pongs_at_fail.load(Ordering::SeqCst)
        {
          shared.processed_violation.store(true, Ordering::SeqCst);
        }
        if shared.ping_of_death_processed.load(Ordering::SeqCst) {
          shared.stopped_violation.store(true, Ordering::SeqCst);
        }
        let directive = failure.with_ref::<StressFault, _>(|fault| fault.0).ok().flatten().unwrap_or(Directive::Stop);
        if matches!(directive, Directive::Resume) {
          shared.suspended_or_failed.store(false, Ordering::SeqCst);
        }
        directive
      },
    )
  }
}

struct DispatcherSupervisor {
  created: usize,
}

impl Actor for DispatcherSupervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      let name = format!("worker-{}", self.created);
      self.created += 1;
      let child = context.actor_of(props.clone(), &name).expect("dispatcher child");
      context.sender().tell(child, context.self_ref());
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3)
  }
}

struct DispatcherWorkerShared {
  expected_prefix: &'static str,
  restarts: AtomicUsize,
  attached_ok: AtomicBool,
  restart_tx: Mutex<mpsc::Sender<bool>>,
}

impl DispatcherWorkerShared {
  fn record_thread(&self) -> bool {
    let matched = thread::current().name().is_some_and(|name| name.starts_with(self.expected_prefix));
    self.attached_ok.fetch_and(matched, Ordering::SeqCst);
    matched
  }
}

struct DispatcherWorker {
  shared: Arc<DispatcherWorkerShared>,
}

impl Actor for DispatcherWorker {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.shared.record_thread();
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let matched = self.shared.record_thread();
    self.shared.restarts.fetch_add(1, Ordering::SeqCst);
    self.shared.restart_tx.lock().expect("restart_tx").send(matched).expect("notify restart");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"status") {
      self.shared.record_thread();
      context.sender().tell("OK", context.self_ref());
    };
    Ok(())
  }
}

fn build_dispatcher_system() -> ActorSystem {
  let pinned_pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread")));
  let shared_pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(
      Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, shared_pool.clone(), Throughput::new(5))
        .with_executor(SHARED_DISPATCHER, shared_pool, Throughput::new(5))
        .with_pinned(PINNED_DISPATCHER, pinned_pool),
    );
  let system = ActorSystem::with_setup_and_failure_catcher(
    DISP_SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  adaptor::attach_wait_driver(&system);
  system
}

#[derive(Default)]
struct HookShared {
  recreated_count: AtomicUsize,
  fresh_uid_violated: AtomicBool,
  parent_terminating: AtomicBool,
  created_while_terminating: AtomicBool,
  current_child: Mutex<Option<ActorRef>>,
}

struct HookParent {
  shared: Arc<HookShared>,
}

impl Actor for HookParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(Props::empty(), "Robert").expect("initial Robert");
    *self.shared.current_child.lock().expect("child") = Some(child);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"stop-child") {
      let child = self.shared.current_child.lock().expect("child").clone().expect("Robert");
      context.stop(&child);
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = Arc::clone(&self.shared);
    SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, child, _children| {
      let name = String::from(child.path().name());
      match context.actor_of(Props::empty(), &name) {
        | Ok(new_kid) => {
          if shared.parent_terminating.load(Ordering::SeqCst) {
            shared.created_while_terminating.store(true, Ordering::SeqCst);
          }
          let fresh = new_kid != *child && new_kid.path() == child.path() && new_kid.uid() != child.uid();
          if !fresh {
            shared.fresh_uid_violated.store(true, Ordering::SeqCst);
          }
          *shared.current_child.lock().expect("child") = Some(new_kid);
          shared.recreated_count.fetch_add(1, Ordering::SeqCst);
        },
        | Err(error) => {
          *shared.current_child.lock().expect("child") = None;
          panic_any(error);
        },
      }
    })
  }
}

struct DispatcherHandle {
  worker: ActorRef,
  shared: Arc<DispatcherWorkerShared>,
  restart_rx: mpsc::Receiver<bool>,
}

impl DispatcherHandle {
  fn spawn(sup: &ActorRef, dispatcher: &'static str, prefix: &'static str) -> Self {
    let (tx, restart_rx) = mpsc::channel();
    let shared = Arc::new(DispatcherWorkerShared {
      expected_prefix: prefix,
      restarts: AtomicUsize::new(0),
      attached_ok: AtomicBool::new(true),
      restart_tx: Mutex::new(tx),
    });
    let actor_shared = Arc::clone(&shared);
    let props = Props::new(move || DispatcherWorker { shared: Arc::clone(&actor_shared) }).with_dispatcher(dispatcher);
    let worker = sup
      .ask(props)
      .try_await_result(TestTimeFactor::from_env().dilated(TIMEOUT))
      .expect("supervisor replied")
      .downcast_ref::<ActorRef>()
      .cloned()
      .expect("ActorRef reply");
    let reply = worker
      .ask("status")
      .try_await_result(TestTimeFactor::from_env().dilated(TIMEOUT))
      .expect("initial worker status");
    assert_eq!(reply.downcast_ref::<&'static str>(), Some(&"OK"));
    assert!(shared.attached_ok.load(Ordering::SeqCst), "worker must run on executor thread with prefix {prefix}");
    Self { worker, shared, restart_rx }
  }
}

struct Harness {
  spec: FraktorSpec,
  pre_creation_spec: FraktorSpec,
  disp_system: ActorSystem,
  stress_shared: Arc<StressShared>,
  stress_parent: ActorRef,
  watching_stress_parent: bool,
  pending_leaf_pings: usize,
  pinned: DispatcherHandle,
  shared: DispatcherHandle,
  hook_shared: Arc<HookShared>,
  hook_parent: ActorRef,
  observed: WorldState,
}

impl Harness {
  fn new() -> Self {
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(Arc::new(ThrowingQueue), MailboxSemantics::Unbounded));
    let pre_creation_spec =
      FraktorSpec::with_setup("SupervisorMiscPreCreationMbt", ActorSystemSetup::empty().with_setup(settings));
    let mut spec = FraktorSpec::new("SupervisorMiscLifecycleMbt");

    let stress_shared = Arc::new(StressShared::default());
    let stress_parent = {
      let shared = Arc::clone(&stress_shared);
      spec.system_mut().actor_of(Props::new(move || StressParent { shared: Arc::clone(&shared) }))
    };

    let mut disp_system = build_dispatcher_system();
    let disp_sup = disp_system.actor_of(Props::new(|| DispatcherSupervisor { created: 0 }));
    let pinned = DispatcherHandle::spawn(&disp_sup, PINNED_DISPATCHER, PINNED_THREAD_PREFIX);
    let shared = DispatcherHandle::spawn(&disp_sup, SHARED_DISPATCHER, SHARED_THREAD_PREFIX);

    let hook_shared = Arc::new(HookShared::default());
    let hook_parent = {
      let hook = Arc::clone(&hook_shared);
      spec.system_mut().actor_of(Props::new(move || HookParent { shared: Arc::clone(&hook) }))
    };
    spec.system_mut().run_until_idle();

    let observed = initial_world_state(
      pinned.shared.attached_ok.load(Ordering::SeqCst),
      shared.shared.attached_ok.load(Ordering::SeqCst),
    );

    Self {
      spec,
      pre_creation_spec,
      disp_system,
      stress_shared,
      stress_parent,
      watching_stress_parent: false,
      pending_leaf_pings: 0,
      pinned,
      shared,
      hook_shared,
      hook_parent,
      observed,
    }
  }

  fn run_pre_creation_top_level(&mut self, router: bool) {
    let filters = [
      EventFilter::typed("ActorInitializationException").with_occurrences(1),
      EventFilter::of::<ConfigurationError>().with_occurrences(0),
    ];
    self.pre_creation_spec.filter_events(&filters, |spec| {
      let test_actor = spec.test_actor();
      let actor_ref = spec.system_mut().actor_of(creator_props(&test_actor, true, router));
      spec.test_kit_mut().watch(&actor_ref);
      assert_eq!(spec.expect_msg_type::<Terminated>().target(), &actor_ref);
    });
    self.observed.pre_creation.top_level_init_logs += 1;
    self.observed.pre_creation.top_level_terminated += 1;
    self.observed.pre_creation.expected_top_level_fails += 1;
  }

  fn run_pre_creation_child(&mut self, router: bool) {
    let sender = ImplicitSender::self_actor_ref(&self.pre_creation_spec);
    let filter = EventFilter::of::<ConfigurationError>().with_occurrences(1);
    self.pre_creation_spec.intercept(&filter, |spec| {
      let test_actor = spec.test_actor();
      let top = spec.system_mut().actor_of(creator_props(&test_actor, false, false));
      top.tell(creator_props(&test_actor, false, false), sender.clone());
      let middle: ActorRef = spec.expect_msg_type();
      middle.tell(creator_props(&test_actor, true, router), sender.clone());
      let (_, ex): (ActorRef, FailureCause) = spec.expect_msg_type();
      let matched = ex
        .with_ref::<ConfigurationError, _>(|cfg| {
          cfg.with_cause_ref::<DeliberateFailure, _>(|c| *c == FAILURE).ok().flatten()
        })
        .ok()
        .flatten()
        .flatten();
      assert_eq!(matched, Some(true));
    });
    self.observed.pre_creation.child_config_logs += 1;
    self.observed.pre_creation.child_escalated += 1;
    self.observed.pre_creation.expected_child_fails += 1;
  }

  fn run_stress_ping(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let child = self.stress_shared.child_slot.lock().expect("slot").clone().expect("active child");
    let leaves = self.stress_shared.leaf_slots.lock().expect("leaves").clone();
    let pongs_before = self.stress_shared.pongs_sent.load(Ordering::SeqCst);
    let leaf_pongs_before = self.stress_shared.leaf_pongs_sent.load(Ordering::SeqCst);
    child.tell(StressCmd::Ping, sender.clone());
    if self.observed.stress.pending_recovery == PendingRecovery::NoPending {
      for leaf in &leaves {
        leaf.tell("leaf-ping", sender.clone());
      }
      self.spec.system_mut().run_until_idle();
      self.expect_pongs(1, leaves.len());
      assert_eq!(
        self.stress_shared.last_pong_instance.load(Ordering::SeqCst),
        self.stress_shared.child_creations.load(Ordering::SeqCst)
      );
    } else {
      if !self.observed.stress.pending_ping_of_death {
        for leaf in &leaves {
          leaf.tell("leaf-ping", sender.clone());
        }
        self.observed.stress.pending_pings += 1;
        self.pending_leaf_pings += leaves.len();
      }
      assert_eq!(self.stress_shared.pongs_sent.load(Ordering::SeqCst), pongs_before, "suspended child processed Ping");
      assert_eq!(
        self.stress_shared.leaf_pongs_sent.load(Ordering::SeqCst),
        leaf_pongs_before,
        "suspended leaf branches processed Ping"
      );
    }
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn run_stress_fail(&mut self, cmd: StressCmd, pending: PendingRecovery) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let child = self.stress_shared.child_slot.lock().expect("slot").clone().expect("active child");
    let decider_before = self.stress_shared.decider_invocations.load(Ordering::SeqCst);
    child.tell(cmd, sender);
    let mut stepped = false;
    while !self.stress_shared.suspended_or_failed.load(Ordering::SeqCst) {
      assert!(self.spec.system_mut().run_one(), "child must receive failure command");
      stepped = true;
    }
    assert!(stepped, "stressFail must deliver failure to child");
    assert_eq!(
      self.stress_shared.decider_invocations.load(Ordering::SeqCst),
      decider_before,
      "supervision must remain pending until stressCompleteRecovery"
    );
    self.observed.stress.pending_recovery = pending;
    self.observed.stress.failed = true;
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn run_stress_complete_recovery(&mut self) {
    let pending = self.observed.stress.pending_recovery;
    let pending_pings = self.observed.stress.pending_pings;
    let pending_leaves = self.pending_leaf_pings;
    let pending_pod = self.observed.stress.pending_ping_of_death;
    let creations_before = self.stress_shared.child_creations.load(Ordering::SeqCst);
    let leaf_pongs_before = self.stress_shared.leaf_pongs_sent.load(Ordering::SeqCst);
    match pending {
      | PendingRecovery::PendingResume => {
        // The failure carries no message, which EventFilter reads as `null`
        // (TestEventListener.scala:151).
        let filter = EventFilter::warning().with_message("null").with_occurrences(1);
        self.spec.intercept(&filter, |spec| spec.system_mut().run_until_idle());
        assert_eq!(
          self.stress_shared.child_creations.load(Ordering::SeqCst),
          creations_before,
          "Resume recreated child"
        );
        if pending_pod {
          self.expect_pongs_and_pod(pending_pings, pending_leaves);
        } else {
          self.expect_pongs(pending_pings, pending_leaves);
        }
        if pending_pings > 0 {
          assert_eq!(self.stress_shared.last_pong_instance.load(Ordering::SeqCst), creations_before);
        }
      },
      | PendingRecovery::PendingRestart => {
        let filter = EventFilter::of::<StressFault>().with_occurrences(1);
        self.spec.intercept(&filter, |spec| spec.system_mut().run_until_idle());
        assert_eq!(
          self.stress_shared.child_creations.load(Ordering::SeqCst),
          creations_before + 1,
          "Restart kept old child"
        );
        assert_eq!(
          self.stress_shared.leaf_pongs_sent.load(Ordering::SeqCst),
          leaf_pongs_before,
          "old leaves ran before restart"
        );
        self.expect_pongs(pending_pings, 0);
        if pending_pings > 0 {
          assert_eq!(self.stress_shared.last_pong_instance.load(Ordering::SeqCst), creations_before + 1);
        }
        self.expect_pending_pod(pending_pod);
        if !pending_pod {
          self.probe_stress_leaves();
        }
      },
      | PendingRecovery::PendingStop => {
        let filter = EventFilter::of::<StressFault>().with_occurrences(1);
        self.spec.intercept(&filter, |spec| spec.system_mut().run_until_idle());
        assert_eq!(self.stress_shared.child_creations.load(Ordering::SeqCst), creations_before + 1);
        assert_eq!(self.stress_shared.leaf_pongs_sent.load(Ordering::SeqCst), leaf_pongs_before);
        self.probe_stress_leaves();
      },
      | PendingRecovery::NoPending => panic!("stressCompleteRecovery called with NoPending"),
    }
    self.observed.stress.pending_recovery = PendingRecovery::NoPending;
    self.observed.stress.pending_pings = 0;
    self.pending_leaf_pings = 0;
    self.observed.stress.pending_ping_of_death = false;
    self.observed.stress.failed = false;
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn expect_pongs(&mut self, expected_pongs: usize, expected_leaf_pongs: usize) {
    let (mut pongs, mut leaf_pongs) = (0, 0);
    for _ in 0..(expected_pongs + expected_leaf_pongs) {
      match self.spec.expect_msg_type::<&str>() {
        | "pong" => pongs += 1,
        | "leaf-pong" => leaf_pongs += 1,
        | other => panic!("unexpected stress reply: {other}"),
      }
    }
    assert_eq!((pongs, leaf_pongs), (expected_pongs, expected_leaf_pongs));
    self.observed.stress.pongs_received += pongs;
  }

  fn expect_pongs_and_pod(&mut self, expected_pongs: usize, max_leaf_pongs: usize) {
    let parent = self.stress_parent.clone();
    let (mut pongs, mut leaf_pongs, mut terminated) = (0, 0, false);
    while pongs < expected_pongs || !terminated {
      let received = self.spec.test_kit_mut().receive_n(1, TIMEOUT);
      let msg = received[0].message();
      if msg.downcast_ref::<&str>() == Some(&"pong") {
        pongs += 1;
      } else if msg.downcast_ref::<&str>() == Some(&"leaf-pong") {
        leaf_pongs += 1;
        assert!(leaf_pongs <= max_leaf_pongs, "unexpected extra leaf-pong");
      } else if let Some(term) = msg.downcast_ref::<Terminated>() {
        assert_eq!(term.target(), &parent);
        terminated = true;
      } else {
        panic!("unexpected message during Resume+PingOfDeath recovery");
      }
    }
    self.observed.stress.pongs_received += pongs;
    self.observed.stress.phase = StressPhase::Stopped;
  }

  fn expect_pending_pod(&mut self, pending_pod: bool) {
    if pending_pod {
      let parent = self.stress_parent.clone();
      assert_eq!(self.spec.expect_msg_type::<Terminated>().target(), &parent);
      self.observed.stress.phase = StressPhase::Stopped;
    }
  }

  fn probe_stress_leaves(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let leaves = self.stress_shared.leaf_slots.lock().expect("leaves").clone();
    assert_eq!(leaves.len(), 2, "intermediate worker must have two leaf branches");
    for leaf in &leaves {
      leaf.tell("leaf-ping", sender.clone());
    }
    self.spec.system_mut().run_until_idle();
    self.expect_pongs(0, leaves.len());
  }

  fn run_stress_ping_of_death(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let parent = self.stress_parent.clone();
    if !self.watching_stress_parent {
      self.spec.test_kit_mut().watch(&parent);
      self.watching_stress_parent = true;
    }
    let child = self.stress_shared.child_slot.lock().expect("slot").clone().expect("active child");
    child.tell(StressCmd::PingOfDeath, sender);
    if self.observed.stress.pending_recovery == PendingRecovery::NoPending {
      self.spec.system_mut().run_until_idle();
      assert_eq!(self.spec.expect_msg_type::<Terminated>().target(), &parent);
      self.observed.stress.phase = StressPhase::Stopped;
    } else {
      assert!(
        !self.stress_shared.ping_of_death_processed.load(Ordering::SeqCst),
        "suspended child must not process PingOfDeath before recovery completes"
      );
      self.observed.stress.pending_ping_of_death = true;
    }
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn sync_stress_flags(&mut self) {
    let replacements = self.stress_shared.replacements.load(Ordering::SeqCst);
    self.observed.stress.replacements = replacements;
    self.observed.stress.child_uid = 1 + replacements;
    self.observed.stress.child_instance = self.stress_shared.child_creations.load(Ordering::SeqCst);
    self.observed.stress.suspended = self.stress_shared.suspended_or_failed.load(Ordering::SeqCst);
    self.observed.stress.processed_while_suspended_or_failed =
      self.stress_shared.processed_violation.load(Ordering::SeqCst);
    self.observed.stress.stopped_while_suspended_or_failed =
      self.stress_shared.stopped_violation.load(Ordering::SeqCst);
  }

  fn run_dispatcher_kill(&mut self, pinned: bool) {
    let dead_letters = self.disp_system.dead_letters();
    let handle = if pinned { &self.pinned } else { &self.shared };
    handle.worker.tell(Kill, dead_letters);
    let on_expected =
      handle.restart_rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("worker restarted");
    assert!(on_expected, "worker post_restart must run on expected executor thread");
    let restarts = handle.shared.restarts.load(Ordering::SeqCst);
    let attached = handle.shared.attached_ok.load(Ordering::SeqCst);
    let d = &mut self.observed.dispatcher;
    if pinned {
      d.pinned_attached = attached;
      d.pinned_post_restarts = restarts;
      d.pinned_instance = 1 + restarts;
      d.expected_pinned_restarts += 1;
    } else {
      d.shared_attached = attached;
      d.shared_post_restarts = restarts;
      d.shared_instance = 1 + restarts;
      d.expected_shared_restarts += 1;
    }
  }

  fn run_dispatcher_status(&mut self, pinned: bool) {
    let handle = if pinned { &self.pinned } else { &self.shared };
    let msg =
      handle.worker.ask("status").try_await_result(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("status reply");
    let ok = msg.downcast_ref::<&'static str>() == Some(&"OK");
    assert!(ok, "dispatcher worker must answer status with OK");
    let attached = handle.shared.attached_ok.load(Ordering::SeqCst);
    let d = &mut self.observed.dispatcher;
    if pinned {
      d.pinned_attached = attached;
      d.pinned_status_requests += 1;
      d.pinned_status_ok += usize::from(ok);
    } else {
      d.shared_attached = attached;
      d.shared_status_requests += 1;
      d.shared_status_ok += usize::from(ok);
    }
  }

  fn run_hook_recreate(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    self.hook_parent.tell("stop-child", sender);
    self.spec.system_mut().run_until_idle();
    let count = self.hook_shared.recreated_count.load(Ordering::SeqCst);
    self.observed.child_term.recreated_count = count;
    self.observed.child_term.child_uid = 1 + count;
    self.observed.child_term.recreated_fresh_uid = !self.hook_shared.fresh_uid_violated.load(Ordering::SeqCst);
    self.observed.child_term.has_child = self.hook_shared.current_child.lock().expect("child").is_some();
  }

  fn run_hook_parent_stop(&mut self) {
    let parent = self.hook_parent.clone();
    self.spec.test_kit_mut().watch(&parent);
    self.hook_shared.parent_terminating.store(true, Ordering::SeqCst);
    let filter =
      EventFilter::of::<ActorCreationError>().with_message("handleChildTerminated failed").with_occurrences(1);
    self.spec.intercept(&filter, |spec| {
      spec.system_mut().stop(&parent);
      spec.system_mut().run_until_idle();
      assert_eq!(spec.expect_msg_type::<Terminated>().target(), &parent);
    });
    self.observed.child_term.parent_phase = ParentPhase::Terminated;
    self.observed.child_term.has_child = self.hook_shared.current_child.lock().expect("child").is_some();
    self.observed.child_term.illegal_state_logs += 1;
    self.observed.child_term.expected_illegal_state_logs += 1;
    self.observed.child_term.child_created_while_terminating =
      self.hook_shared.created_while_terminating.load(Ordering::SeqCst);
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | a if a.starts_with("initWith(") => {},
      | "attemptFailingPreCreation(TopLevel, NormalActor)" => self.run_pre_creation_top_level(false),
      | "attemptFailingPreCreation(TopLevel, RouterPool)" => self.run_pre_creation_top_level(true),
      | "attemptFailingPreCreation(Child, NormalActor)" => self.run_pre_creation_child(false),
      | "attemptFailingPreCreation(Child, RouterPool)" => self.run_pre_creation_child(true),
      | "stressPing" => self.run_stress_ping(),
      | "stressFail(SResume)" => {
        self.run_stress_fail(StressCmd::Fail(Directive::Resume), PendingRecovery::PendingResume)
      },
      | "stressFail(SRestart)" => {
        self.run_stress_fail(StressCmd::Fail(Directive::Restart), PendingRecovery::PendingRestart)
      },
      | "stressFail(SStop)" => self.run_stress_fail(StressCmd::Fail(Directive::Stop), PendingRecovery::PendingStop),
      | "stressCompleteRecovery" => self.run_stress_complete_recovery(),
      | "stressPingOfDeath" => self.run_stress_ping_of_death(),
      | "killAndRestartOnDispatcher(Pinned)" => self.run_dispatcher_kill(true),
      | "killAndRestartOnDispatcher(Shared)" => self.run_dispatcher_kill(false),
      | "queryDispatcherStatus(Pinned)" => self.run_dispatcher_status(true),
      | "queryDispatcherStatus(Shared)" => self.run_dispatcher_status(false),
      | "stopChildAndRecreateInHook" => self.run_hook_recreate(),
      | "stopParentTriggeringHookFailure" => self.run_hook_parent_stop(),
      | other => panic!("unrecognized action: {other}"),
    }
  }

  fn finish(mut self) {
    let end = self.disp_system.terminate_and_run();
    end.await_result(TestTimeFactor::from_env().dilated(TIMEOUT));
    self.pre_creation_spec.terminate();
    self.spec.terminate();
  }
}

fn initial_world_state(pinned_attached: bool, shared_attached: bool) -> WorldState {
  WorldState {
    pre_creation: PreCreationState::default(),
    stress: StressState { child_uid: 1, child_instance: 1, ..StressState::default() },
    dispatcher: DispatcherState {
      pinned_instance: 1,
      shared_instance: 1,
      pinned_attached,
      shared_attached,
      ..DispatcherState::default()
    },
    child_term: ChildTermState {
      has_child: true,
      child_uid: 1,
      recreated_fresh_uid: true,
      ..ChildTermState::default()
    },
  }
}

fn first_difference(steps: &[Step]) -> Option<Difference> {
  let mut harness = Harness::new();
  let difference = steps.iter().find_map(|step| {
    harness.step(&step.action);
    (harness.observed != step.w).then(|| Difference {
      action: step.action.clone(),
      model: step.w.clone(),
      actual: harness.observed.clone(),
    })
  });
  harness.finish();
  difference
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  pre_creation_top_level_actor_and_router_test: Vec<Step>,
  pre_creation_child_actor_and_router_test: Vec<Step>,
  stress_hierarchy_resume_restart_stop_shutdown_test: Vec<Step>,
  dispatcher_pinned_and_shared_restart_test: Vec<Step>,
  child_terminated_recreate_then_parent_stop_test: Vec<Step>,
  top_level_logs_config_instead_of_init_breaks_invariant_test: Vec<Step>,
  child_leaks_reserved_name_breaks_invariant_test: Vec<Step>,
  stress_processes_while_suspended_breaks_invariant_test: Vec<Step>,
  stress_stops_while_suspended_breaks_invariant_test: Vec<Step>,
  pinned_detaches_on_restart_breaks_invariant_test: Vec<Step>,
  hook_reuses_old_uid_breaks_invariant_test: Vec<Step>,
  hook_allows_create_while_terminating_breaks_invariant_test: Vec<Step>,
}

fn load_traces(json: &str) -> Traces {
  itf::from_str(json).expect("valid trace fixture JSON")
}

#[test]
fn supervisor_misc_lifecycle_runs_replay_on_the_system() {
  let traces = load_traces(include_str!("supervisor_misc_lifecycle_traces.json"));
  for (name, steps) in [
    ("preCreationTopLevelActorAndRouterTest", traces.pre_creation_top_level_actor_and_router_test),
    ("preCreationChildActorAndRouterTest", traces.pre_creation_child_actor_and_router_test),
    ("stressHierarchyResumeRestartStopShutdownTest", traces.stress_hierarchy_resume_restart_stop_shutdown_test),
    ("dispatcherPinnedAndSharedRestartTest", traces.dispatcher_pinned_and_shared_restart_test),
    ("childTerminatedRecreateThenParentStopTest", traces.child_terminated_recreate_then_parent_stop_test),
  ] {
    assert!(!steps.is_empty(), "run {name} must not be empty");
    if let Some(diff) = first_difference(&steps) {
      panic!("run {name} diverged at {}: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

fn is_suspended_ping_difference(diff: &Difference) -> bool {
  let model = &diff.model.stress;
  let actual = &diff.actual.stress;
  (model.processed_while_suspended_or_failed, actual.processed_while_suspended_or_failed) == (true, false)
    && (model.pongs_received, actual.pongs_received) == (1, 0)
    && (model.pending_pings, actual.pending_pings) == (0, 1)
}

#[test]
fn supervisor_misc_lifecycle_reports_an_earlier_difference_before_stress_ping() {
  let mut steps = load_traces(include_str!("supervisor_misc_lifecycle_stress_processes_while_suspended_traces.json"))
    .stress_processes_while_suspended_breaks_invariant_test;
  assert_eq!(steps[1].action, "stressFail(SRestart)");
  steps[1].w.stress.pongs_received = 1;
  let diff = first_difference(&steps).expect("the suspended child has not replied");
  assert_eq!(diff.action, "stressFail(SRestart)");
  assert_eq!((diff.model.stress.pongs_received, diff.actual.stress.pongs_received), (1, 0));
}

#[test]
fn supervisor_misc_lifecycle_replay_rejects_each_broken_mode() {
  type Check = fn(&Difference) -> bool;
  let cases: [(&str, Vec<Step>, Check); 7] = [
    (
      "attemptFailingPreCreation(TopLevel, NormalActor)",
      load_traces(include_str!("supervisor_misc_lifecycle_top_level_logs_config_traces.json"))
        .top_level_logs_config_instead_of_init_breaks_invariant_test,
      |d| {
        d.actual.pre_creation.top_level_init_logs != d.model.pre_creation.top_level_init_logs
          && d.actual.pre_creation.child_config_logs != d.model.pre_creation.child_config_logs
      },
    ),
    (
      "attemptFailingPreCreation(Child, NormalActor)",
      load_traces(include_str!("supervisor_misc_lifecycle_child_leaks_reserved_name_traces.json"))
        .child_leaks_reserved_name_breaks_invariant_test,
      |d| d.actual.pre_creation.name_reserved_leaked != d.model.pre_creation.name_reserved_leaked,
    ),
    (
      "stressPing",
      load_traces(include_str!("supervisor_misc_lifecycle_stress_processes_while_suspended_traces.json"))
        .stress_processes_while_suspended_breaks_invariant_test,
      is_suspended_ping_difference,
    ),
    (
      "stressPingOfDeath",
      load_traces(include_str!("supervisor_misc_lifecycle_stress_stops_while_suspended_traces.json"))
        .stress_stops_while_suspended_breaks_invariant_test,
      |d| {
        d.actual.stress.stopped_while_suspended_or_failed != d.model.stress.stopped_while_suspended_or_failed
          && d.actual.stress.phase != d.model.stress.phase
          && d.actual.stress.pending_ping_of_death != d.model.stress.pending_ping_of_death
      },
    ),
    (
      "killAndRestartOnDispatcher(Pinned)",
      load_traces(include_str!("supervisor_misc_lifecycle_pinned_detaches_on_restart_traces.json"))
        .pinned_detaches_on_restart_breaks_invariant_test,
      |d| {
        (d.model.dispatcher.pinned_attached, d.actual.dispatcher.pinned_attached) == (false, true)
          && (d.model.dispatcher.pinned_status_ok, d.actual.dispatcher.pinned_status_ok) == (0, 0)
      },
    ),
    (
      "stopChildAndRecreateInHook",
      load_traces(include_str!("supervisor_misc_lifecycle_hook_reuses_old_uid_traces.json"))
        .hook_reuses_old_uid_breaks_invariant_test,
      |d| d.actual.child_term.recreated_fresh_uid != d.model.child_term.recreated_fresh_uid,
    ),
    (
      "stopParentTriggeringHookFailure",
      load_traces(include_str!("supervisor_misc_lifecycle_hook_allows_create_while_terminating_traces.json"))
        .hook_allows_create_while_terminating_breaks_invariant_test,
      |d| d.actual.child_term.child_created_while_terminating != d.model.child_term.child_created_while_terminating,
    ),
  ];
  for (target, steps, check) in cases {
    assert!(!steps.is_empty(), "empty supervisor mutant");
    let diff = first_difference(&steps).expect("supervisor mutant matched the system");
    assert!(diff.action == target, "unexpected first divergent action");
    assert!(check(&diff), "unexpected first divergent state");
  }
}

#[test]
fn stress_ping_rejects_a_different_pong_count_at_the_same_action() {
  let mut steps = load_traces(include_str!("supervisor_misc_lifecycle_stress_processes_while_suspended_traces.json"))
    .stress_processes_while_suspended_breaks_invariant_test;
  assert_eq!(steps[2].action, "stressPing");
  steps[2].w.stress.pongs_received = 2;
  let diff = first_difference(&steps).expect("the suspended child has not replied");
  assert_eq!(diff.action, "stressPing");
  assert_eq!((diff.model.stress.pongs_received, diff.actual.stress.pongs_received), (2, 0));
  assert!(!is_suspended_ping_difference(&diff));
}
