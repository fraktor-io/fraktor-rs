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

//! Real-path tests for Slice 1 of #2480: dropping all five user-holding fields
//! of an actor (`behavior`, `stack`, `props`, `stash`, `failed_message`) and the
//! failures it recorded for its children right after `post_stop` and before
//! closing the mailbox or notifying the parent or watchers, inside `CellFrame`
//! and under `failure_catcher`.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

fn soon() -> Duration {
  dilated(Duration::from_secs(10))
}

fn thread_pool(threads: usize) -> Arc<dyn DispatcherExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(threads).expect("non-zero threads")))
}

fn fork_join_pool(threads: usize) -> Arc<dyn DispatcherExecutorFactory> {
  Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(threads).expect("non-zero threads")))
}

fn pooled_system(name: &str, pool: Arc<dyn DispatcherExecutorFactory>) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[derive(Clone)]
struct DropFlags {
  behavior: Arc<AtomicBool>,
  stack: Arc<AtomicBool>,
  props: Arc<AtomicBool>,
  stash: Arc<AtomicBool>,
  failed: Arc<AtomicBool>,
  old_port_released: Arc<AtomicBool>,
  port_held: Arc<AtomicBool>,
}

impl DropFlags {
  fn new() -> Self {
    Self {
      behavior: Arc::new(AtomicBool::new(false)),
      stack: Arc::new(AtomicBool::new(false)),
      props: Arc::new(AtomicBool::new(false)),
      stash: Arc::new(AtomicBool::new(false)),
      failed: Arc::new(AtomicBool::new(false)),
      old_port_released: Arc::new(AtomicBool::new(false)),
      port_held: Arc::new(AtomicBool::new(false)),
    }
  }

  fn dropped_snapshot(&self) -> (bool, bool, bool, bool, bool, bool) {
    (
      self.behavior.load(Ordering::SeqCst),
      self.stack.load(Ordering::SeqCst),
      self.props.load(Ordering::SeqCst),
      self.stash.load(Ordering::SeqCst),
      self.failed.load(Ordering::SeqCst),
      self.old_port_released.load(Ordering::SeqCst),
    )
  }
}

#[derive(Debug)]
struct DropMark(Arc<AtomicBool>);

impl Drop for DropMark {
  fn drop(&mut self) {
    self.0.store(true, Ordering::SeqCst);
  }
}

struct PortGuard {
  held: Arc<AtomicBool>,
  released: Arc<AtomicBool>,
}

impl Drop for PortGuard {
  fn drop(&mut self) {
    self.held.store(false, Ordering::SeqCst);
    self.released.store(true, Ordering::SeqCst);
  }
}

struct StashedPayload {
  _mark: DropMark,
}

struct FailingPayload {
  _mark: DropMark,
}

struct TargetChild {
  _behavior_mark: DropMark,
  _port: PortGuard,
  stack_flag: Arc<AtomicBool>,
}

impl Actor for TargetChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>().copied() == Some("become") {
      let stack_mark = DropMark(Arc::clone(&self.stack_flag));
      context.change_behavior(move |ctx, msg| {
        let _keep = &stack_mark;
        if msg.downcast_ref::<StashedPayload>().is_some() {
          ctx.stash()?;
          return Ok(());
        }
        if msg.downcast_ref::<FailingPayload>().is_some() {
          return Err(ActorError::message("stop child with retained failed message"));
        }
        Ok(())
      });
      return Ok(());
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // Intentionally keep stashed messages in the cell's stash so termination
    // must drop `local.stash` before notifying parent and watchers.
    Ok(())
  }
}

struct ReplacementChild {
  port_held: Arc<AtomicBool>,
  bound_cleanly: mpsc::Sender<bool>,
}

impl Actor for ReplacementChild {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let was_free = self.port_held.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok();
    let _ = self.bound_cleanly.send(was_free);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct ParentActor {
  flags: DropFlags,
  watcher: ActorRef,
  parent_observed: mpsc::Sender<(bool, bool, bool, bool, bool, bool)>,
  replacement_bound: mpsc::Sender<bool>,
  child: Option<ActorRef>,
}

impl Actor for ParentActor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let flags = self.flags.clone();
    let props_mark = Arc::new(DropMark(Arc::clone(&flags.props)));
    let props = Props::new(move || {
      let _keep_props = Arc::clone(&props_mark);
      assert!(
        flags.port_held.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok(),
        "initial port must be free"
      );
      TargetChild {
        _behavior_mark: DropMark(Arc::clone(&flags.behavior)),
        _port: PortGuard { held: Arc::clone(&flags.port_held), released: Arc::clone(&flags.old_port_released) },
        stack_flag: Arc::clone(&flags.stack),
      }
    });
    let child = context.actor_of(props, "worker").expect("spawn worker");
    context.watch(&child).expect("watch worker");
    self.watcher.tell(child.clone(), context.self_ref());
    child.tell("become", context.self_ref());
    child.tell(StashedPayload { _mark: DropMark(Arc::clone(&self.flags.stash)) }, context.self_ref());
    child.tell(FailingPayload { _mark: DropMark(Arc::clone(&self.flags.failed)) }, context.self_ref());
    self.child = Some(child);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Terminated>().is_some() {
      let port_still_held = self.flags.port_held.load(Ordering::SeqCst);
      assert!(!port_still_held, "parent must observe port released before spawning replacement");
      let _ = self.parent_observed.send(self.flags.dropped_snapshot());
      let port_held = Arc::clone(&self.flags.port_held);
      let bound = self.replacement_bound.clone();
      let replacement = context
        .actor_of(
          Props::new(move || ReplacementChild { port_held: Arc::clone(&port_held), bound_cleanly: bound.clone() }),
          "worker",
        )
        .expect("spawn replacement with same name on Terminated");
      drop(replacement);
    }
    Ok(())
  }
}

struct ExternalWatcher {
  flags: DropFlags,
  observed: mpsc::Sender<(bool, bool, bool, bool, bool, bool)>,
}

impl Actor for ExternalWatcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(child) = message.downcast_ref::<ActorRef>() {
      context.watch(child).expect("watch child");
    } else if message.downcast_ref::<Terminated>().is_some() {
      let _ = self.observed.send(self.flags.dropped_snapshot());
    }
    Ok(())
  }
}

fn assert_all_five_fields_dropped_before_terminated(name: &str, pool: Arc<dyn DispatcherExecutorFactory>) {
  let mut system = pooled_system(name, pool);
  let flags = DropFlags::new();
  let (parent_tx, parent_rx) = mpsc::channel();
  let (watcher_tx, watcher_rx) = mpsc::channel();
  let (bound_tx, bound_rx) = mpsc::channel();

  let watcher_flags = flags.clone();
  let watcher =
    system.actor_of(Props::new(move || ExternalWatcher { flags: watcher_flags.clone(), observed: watcher_tx.clone() }));
  let parent_flags = flags;
  let _parent = system.actor_of(Props::new(move || ParentActor {
    flags: parent_flags.clone(),
    watcher: watcher.clone(),
    parent_observed: parent_tx.clone(),
    replacement_bound: bound_tx.clone(),
    child: None,
  }));

  let parent_seen = parent_rx.recv_timeout(soon()).expect("parent receives Terminated");
  let watcher_seen = watcher_rx.recv_timeout(soon()).expect("watcher receives Terminated");
  let replacement_bound = bound_rx.recv_timeout(soon()).expect("replacement child starts");

  assert_eq!(
    parent_seen,
    (true, true, true, true, true, true),
    "parent must observe behavior, stack, props, stash, failed_message dropped and old port released at Terminated"
  );
  assert_eq!(
    watcher_seen,
    (true, true, true, true, true, true),
    "watcher must observe all five fields dropped and old port released at Terminated"
  );
  assert!(replacement_bound, "replacement child spawned on Terminated must observe the old child's port already free");

  drop(system.terminate_and_run());
}

#[test]
fn watcher_and_parent_observe_values_dropped_before_terminated_on_thread_pool() {
  assert_all_five_fields_dropped_before_terminated("ValueDropThreadPool", thread_pool(4));
}

#[test]
fn watcher_and_parent_observe_values_dropped_before_terminated_on_fork_join_pool() {
  assert_all_five_fields_dropped_before_terminated("ValueDropForkJoin", fork_join_pool(4));
}

struct PanickingDropBehavior {
  stack_flag: Arc<AtomicBool>,
}

impl Drop for PanickingDropBehavior {
  fn drop(&mut self) {
    panic!("intentional destructor panic");
  }
}

impl Actor for PanickingDropBehavior {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>().copied() == Some("arm-and-stop") {
      let stack_mark = DropMark(Arc::clone(&self.stack_flag));
      context.change_behavior(move |_ctx, _msg| {
        let _keep = &stack_mark;
        Ok(())
      });
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}

struct ErrorCollector {
  errors: Arc<Mutex<Vec<String>>>,
}

impl Actor for ErrorCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(error) = message.downcast_ref::<LogError>() {
      self.errors.lock().unwrap().push(error.message().unwrap_or_default().to_string());
    }
    Ok(())
  }
}

/// Watches the actor it is told of, tells it to stop, and reports which values
/// were gone when that actor had ended.
struct WatchDone<const N: usize> {
  dropped: [Arc<AtomicBool>; N],
  done: mpsc::Sender<[bool; N]>,
}

impl<const N: usize> Actor for WatchDone<N> {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(actor) = message.downcast_ref::<ActorRef>() {
      context.watch(actor).expect("watch target");
      actor.tell("arm-and-stop", context.self_ref());
    } else if message.downcast_ref::<Terminated>().is_some() {
      let _ = self.done.send(self.dropped.each_ref().map(|flag| flag.load(Ordering::SeqCst)));
    }
    Ok(())
  }
}

/// The text of the error that [`end_of`] publishes itself.
const LAST_ERROR: &str = "the target has ended";

/// Stops `target`, whose end drops a value that panics. Returns which of `dropped` were gone when
/// the watcher heard of the end, and the errors that the system published until then.
///
/// The pool of `system` has one thread, so the run that ends the target is over before the watcher
/// hears of it, and nothing that this run publishes comes behind [`LAST_ERROR`].
fn end_of<const N: usize>(
  system: &mut ActorSystem,
  target: ActorRef,
  dropped: [Arc<AtomicBool>; N],
) -> ([bool; N], Vec<String>) {
  let errors = Arc::new(Mutex::new(Vec::new()));
  let collector_errors = Arc::clone(&errors);
  let collector = system.actor_of(Props::new(move || ErrorCollector { errors: Arc::clone(&collector_errors) }));
  system.event_stream().subscribe(Some(collector), EventClass::of::<LogError>());

  let (done, terminated) = mpsc::channel();
  let watcher = system.actor_of(Props::new(move || WatchDone { dropped: dropped.clone(), done: done.clone() }));
  watcher.tell(target, system.dead_letters());
  let seen = terminated.recv_timeout(soon()).expect("watcher receives Terminated despite Drop panic");

  system.event_stream().publish(LogError::new(String::from("test"), 0, LAST_ERROR));
  let deadline = Instant::now() + soon();
  while errors.lock().unwrap().last().is_none_or(|text: &String| text != LAST_ERROR) {
    assert!(Instant::now() < deadline, "the last error does not arrive: {:?}", errors.lock().unwrap());
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  let mut published = errors.lock().unwrap().clone();
  published.pop();
  (seen, published)
}

#[test]
fn panicking_destructor_publishes_error_drops_remaining_fields_and_notifies_watcher() {
  let mut system = pooled_system("PanickingDropCatching", thread_pool(1));
  let stack_dropped = Arc::new(AtomicBool::new(false));
  let props_dropped = Arc::new(AtomicBool::new(false));

  let s = Arc::clone(&stack_dropped);
  let p_mark = Arc::new(DropMark(Arc::clone(&props_dropped)));
  let target = system.actor_of(Props::new(move || {
    let _keep_props = Arc::clone(&p_mark);
    PanickingDropBehavior { stack_flag: Arc::clone(&s) }
  }));

  let ([saw_stack, saw_props], errors) = end_of(&mut system, target, [stack_dropped, props_dropped]);
  assert_eq!(errors.len(), 1, "one panic publishes one error: {errors:?}");
  assert!(errors[0].contains("intentional destructor panic"), "the error tells of the panic: {errors:?}");
  assert!(saw_stack, "behavior stack must still drop when behavior Drop panics");
  assert!(saw_props, "Props must still drop when behavior Drop panics");

  drop(system.terminate_and_run());
}

/// What a child fails with.
#[derive(Debug)]
struct PanickingError {
  _mark: DropMark,
}

impl fmt::Display for PanickingError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("the child fails (expected)")
  }
}

impl Drop for PanickingError {
  fn drop(&mut self) {
    panic!("intentional panic of a recorded failure");
  }
}

struct FailingChild(Arc<AtomicBool>);

impl Actor for FailingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Err(ActorError::custom(PanickingError { _mark: DropMark(Arc::clone(&self.0)) }))
  }
}

/// Keeps the failure of its child in its cell, as the supervision of the typed layer does, and
/// stops without looking at it.
struct FailureKeeper {
  failure_dropped: Arc<AtomicBool>,
}

impl Actor for FailureKeeper {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy_with_fn(|_, _, cause| (Directive::Stop, Some(cause.clone())), |_| false)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Terminated>().is_some() {
      assert!(!self.failure_dropped.load(Ordering::SeqCst), "the cell keeps the failure of the child");
      context.stop(&context.self_ref());
      return Ok(());
    }
    let failure_dropped = Arc::clone(&self.failure_dropped);
    let child = context.actor_of(Props::new(move || FailingChild(Arc::clone(&failure_dropped))), "child")?;
    context.watch(&child)?;
    child.tell("fail", context.self_ref());
    Ok(())
  }
}

/// Pekko publishes an error for `postStop` only, and clears the fields of the actor behind that
/// `catch` (`FaultHandling.scala:254-257,273-274`). The child and the log share the failure, and
/// nobody knows who drops it last.
#[test]
fn a_recorded_child_failure_that_panics_at_its_end_publishes_no_error() {
  let mut system = pooled_system("PanickingFailureCatching", thread_pool(1));
  let failure_dropped = Arc::new(AtomicBool::new(false));
  let props_dropped = Arc::new(AtomicBool::new(false));

  let failure = Arc::clone(&failure_dropped);
  let props_mark = DropMark(Arc::clone(&props_dropped));
  let target = system.actor_of(Props::new(move || {
    let _keep_props = &props_mark;
    FailureKeeper { failure_dropped: Arc::clone(&failure) }
  }));

  let (gone, errors) = end_of(&mut system, target, [failure_dropped, props_dropped]);
  assert_eq!(gone, [true, true], "whether the failure and the recipe are gone when the watcher hears of the end");
  assert!(
    errors.iter().all(|text| !text.contains("intentional panic of a recorded failure")),
    "nobody hears of the panic of the failure: {errors:?}"
  );

  drop(system.terminate_and_run());
}

/// Hands on every text it gets.
struct Sibling(mpsc::Sender<String>);

impl Actor for Sibling {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&str>() {
      drop(self.0.send((*text).to_string()));
    }
    Ok(())
  }
}

/// Tells its sibling from its destructor, and then ends the system when the slot holds one.
struct ReentrantDropActor {
  sibling: ActorRef,
  system_slot: Arc<Mutex<Option<ActorSystem>>>,
  told_from_drop: Arc<AtomicBool>,
  drop_finished: mpsc::Sender<()>,
}

impl Drop for ReentrantDropActor {
  fn drop(&mut self) {
    self.sibling.tell("from-drop", self.sibling.no_sender());
    self.told_from_drop.store(true, Ordering::SeqCst);
    let system = self.system_slot.lock().unwrap().take();
    if let Some(mut sys) = system {
      drop(sys.terminate_and_run());
    }
    let _ = self.drop_finished.send(());
  }
}

impl Actor for ReentrantDropActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>().copied() == Some("stop-now") {
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}

/// A `ReentrantDropActor` with its sibling, and what a test sees of the two.
struct ReentrantDrop {
  actor: ActorRef,
  system_slot: Arc<Mutex<Option<ActorSystem>>>,
  told_from_drop: Arc<AtomicBool>,
  drop_finished: mpsc::Receiver<()>,
  sibling_received: mpsc::Receiver<String>,
}

impl ReentrantDrop {
  fn start(system: &mut ActorSystem) -> Self {
    let (received, sibling_received) = mpsc::channel();
    let (finished, drop_finished) = mpsc::channel();
    let system_slot = Arc::new(Mutex::new(None));
    let told_from_drop = Arc::new(AtomicBool::new(false));

    let sibling = system.actor_of(Props::new(move || Sibling(received.clone())));
    let slot = Arc::clone(&system_slot);
    let told = Arc::clone(&told_from_drop);
    let actor = system.actor_of(Props::new(move || ReentrantDropActor {
      sibling: sibling.clone(),
      system_slot: Arc::clone(&slot),
      told_from_drop: Arc::clone(&told),
      drop_finished: finished.clone(),
    }));
    Self { actor, system_slot, told_from_drop, drop_finished, sibling_received }
  }

  fn stop_actor(&self) {
    self.actor.tell("stop-now", self.actor.no_sender());
  }
}

#[test]
fn destructor_calling_tell_inside_cell_frame_reaches_a_live_sibling() {
  let mut system = pooled_system("ReentrantDropTell", thread_pool(2));
  let reentrant = ReentrantDrop::start(&mut system);
  reentrant.stop_actor();

  let received = reentrant.sibling_received.recv_timeout(soon()).expect("sibling receives message sent from Drop");
  assert_eq!(received, "from-drop");
  reentrant.drop_finished.recv_timeout(soon()).expect("destructor calling tell inside CellFrame must not deadlock");

  drop(system.terminate_and_run());
}

/// The end of the system may stop the sibling before it gets the message, so this test does not
/// ask for the delivery. `destructor_calling_tell_inside_cell_frame_reaches_a_live_sibling` does.
#[test]
fn destructor_calling_tell_and_terminate_and_run_inside_cell_frame_does_not_deadlock() {
  let mut system = pooled_system("ReentrantDropFrame", thread_pool(2));
  let reentrant = ReentrantDrop::start(&mut system);
  *reentrant.system_slot.lock().unwrap() = Some(system);
  reentrant.stop_actor();

  reentrant
    .drop_finished
    .recv_timeout(soon())
    .expect("destructor calling terminate_and_run inside CellFrame must not deadlock");
  assert!(
    reentrant.told_from_drop.load(Ordering::SeqCst),
    "the destructor tells its sibling before it ends the system"
  );
  assert!(reentrant.system_slot.lock().unwrap().is_none(), "the destructor ends the system");
}
