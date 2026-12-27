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

//! The named timers and the state timeouts of a state machine on a thread pool,
//! in a system that nobody drives (#36).
//!
//! In Pekko v2.0.0 a machine puts them on the system's scheduler, which runs on
//! its own thread, and has them sent on its own dispatcher (`FSM.scala:138-151`,
//! `901-904`). So they reach a machine that gets no other message. The cases are
//! outside the FSM specs and are not counted in the ledger.
//!
//! The tests wait on a channel of the standard library. A test probe or the
//! system's own waits would drive the system, and so fire the timers themselves.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, OnceLock};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmTimeout, FsmView, StateTimeout};
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{
  Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::support::Signal;

const DELAY: Duration = Duration::from_millis(50);
const LIMIT: Duration = Duration::from_secs(5);
const POOL: &str = "pool-dispatcher";
const PINNED: &str = "pinned-dispatcher";

fn two() -> NonZeroUsize {
  NonZeroUsize::new(2).expect("two threads")
}

fn system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn system_with_clock(name: &str, dispatchers: Dispatchers, clock: Arc<dyn Clock>) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(ClockSetup::new(clock));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// The dispatchers of a system in which the actors of `dispatcher` run on two threads.
fn on_threads(dispatcher: &str) -> Dispatchers {
  let factory = Arc::new(ForkJoinExecutorFactory::new(two()));
  Dispatchers::with_defaults().with_executor(dispatcher, factory, Throughput::new(5))
}

struct Tick;

/// Starts a timer as it is made, and reports the thread each of its messages
/// arrives on. It ends the timer after the third one.
fn machine(context: &mut ActorContext<'_>, start: fn(&mut Fsm<u8, u32>), arrivals: Sender<ThreadId>) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, message: &Message, seen: &u32| {
    let next = FsmState::stay().using(seen + 1);
    if message.is::<Tick>() || message.is::<StateTimeout>() {
      arrivals.send(thread::current().id()).unwrap_or(());
      if *seen == 2 {
        view.cancel_timer("tick");
        return Ok(Some(next.for_max(FsmTimeout::Infinite)));
      }
    }
    Ok(Some(next))
  });
  start(&mut fsm);
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

fn single(fsm: &mut Fsm<u8, u32>) {
  fsm.start_single_timer("tick", Message::new(Tick), DELAY).expect("the scheduler takes the timer");
}

fn fixed_delay(fsm: &mut Fsm<u8, u32>) {
  fsm.start_timer_with_fixed_delay("tick", Message::new(Tick), DELAY).expect("the scheduler takes the timer");
}

fn fixed_rate(fsm: &mut Fsm<u8, u32>) {
  fsm.start_timer_at_fixed_rate("tick", Message::new(Tick), DELAY).expect("the scheduler takes the timer");
}

/// The machine stays in its state, so the timeout starts again after each one.
fn state_timeout(fsm: &mut Fsm<u8, u32>) {
  fsm.when_with_state_timeout(0, Some(DELAY), |_, _, _, _| Ok(None));
}

fn machine_props(start: fn(&mut Fsm<u8, u32>)) -> (Props, Receiver<ThreadId>) {
  let (arrivals, received) = channel();
  (Props::with_context(move |context| machine(context, start, arrivals.clone())), received)
}

fn arrives<T>(received: &Receiver<T>) -> Option<T> {
  received.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).ok()
}

#[test]
fn an_idle_machine_of_the_default_dispatcher_gets_its_timers() {
  let mut system = system("FsmTimerPoolDefault", on_threads(DEFAULT_DISPATCHER_ID));
  for (start, times) in [(single as fn(&mut Fsm<u8, u32>), 1), (fixed_delay, 3), (fixed_rate, 3), (state_timeout, 3)] {
    let (props, received) = machine_props(start);
    let _machine = system.actor_of(props);
    for time in 1..=times {
      assert!(arrives(&received).is_some(), "message {time} of {times} does not arrive");
    }
  }
}

#[test]
fn an_idle_machine_of_a_pool_beside_a_hand_driven_default_dispatcher_gets_its_timer() {
  let mut system = system("FsmTimerPoolNamed", on_threads(POOL));
  for start in [single as fn(&mut Fsm<u8, u32>), state_timeout] {
    let (props, received) = machine_props(start);
    let _machine = system.actor_of(props.with_dispatcher(POOL));
    // The parent of the machine starts it on the default dispatcher, which is
    // driven here once. Nobody drives the system from then on.
    system.run_until_idle();

    assert!(arrives(&received).is_some());
  }
}

/// A calling-thread dispatcher runs the send of a timer where the scheduler brings
/// it (`CallingThreadDispatcher.scala:248`), and so the machine as well.
#[test]
fn a_machine_of_a_calling_thread_dispatcher_handles_its_timer_on_the_schedulers_thread() {
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let mut system = system("FsmTimerPoolCalling", on_threads(DEFAULT_DISPATCHER_ID).with_config_if_absent(calling));
  let (threads, schedulers_thread) = channel();
  let task = FnSchedulerTask::new(move || threads.send(thread::current().id()).unwrap_or(()));
  let scheduled = system.scheduler().schedule_once(DELAY, Arc::new(task), Arc::new(InlineTaskExecutor::new()));
  drop(scheduled.expect("the scheduler takes the task"));

  let schedulers_thread = arrives(&schedulers_thread).expect("the scheduler runs");
  for start in [single as fn(&mut Fsm<u8, u32>), state_timeout] {
    let (props, received) = machine_props(start);
    let _machine = system.actor_of(props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID));
    assert_eq!(arrives(&received), Some(schedulers_thread));
  }
}

/// A clock that stands still until the test lets it run.
///
/// The scheduler counts the delay of a timer from when its thread takes the timer
/// in (`LightArrayRevolverScheduler.scala:285-305`). That may be after the test goes
/// on, so a clock that only jumps ahead once can leave the timer undue for good.
#[derive(Clone, Default)]
struct HeldClock(Arc<OnceLock<Instant>>);

impl Clock for HeldClock {
  fn monotonic(&self) -> Duration {
    self.0.get().map_or(Duration::ZERO, Instant::elapsed)
  }
}

/// Puts the end of a pinned machine and the hand-over of its timer in an order.
#[derive(Default)]
struct Order {
  started: Signal,
  /// The machine stops, and goes on with it once the test lets it.
  stops: Signal,
  go_on: Signal,
  machine: OnceLock<ActorRef>,
  /// The next task waits on its way to the thread until the machine has stopped.
  hold_next: AtomicBool,
  held: Signal,
  /// How many of the next tasks the thread refuses.
  refusals: AtomicUsize,
}

impl Order {
  /// Waits for the end of the machine, and returns whether it came.
  fn machine_stops(&self) -> bool {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(LIMIT);
    let has_stopped = || self.machine.get().is_some_and(ActorRef::is_terminated);
    while !has_stopped() && Instant::now() < deadline {
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
    has_stopped()
  }
}

/// The one thread of a pinned machine.
struct PinnedThread {
  thread: Box<dyn DispatcherExecutor>,
  order: Arc<Order>,
}

impl DispatcherExecutor for PinnedThread {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let refusals = &self.order.refusals;
    if refusals.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
      return Err(RejectedExecution::new(task).into());
    }
    if self.order.hold_next.swap(false, Ordering::SeqCst) {
      self.order.held.give();
      self.order.machine_stops();
    }
    self.thread.execute(task)
  }

  fn shutdown(&self) {
    self.thread.shutdown();
  }
}

struct PinnedThreads(Arc<Order>);

impl DispatcherExecutorFactory for PinnedThreads {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create_pinned(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let thread = ThreadPoolExecutorFactory::new(NonZeroUsize::MIN).create_pinned(name);
    Box::new(PinnedThread { thread, order: Arc::clone(&self.0) })
  }
}

/// Stops the actor that handles it.
struct StopNow;

/// Keeps the end of the actor from its machine, so the machine leaves its timer on.
struct KeepsTimers {
  machine: Fsm<u8, u32>,
  order: Arc<Order>,
}

impl Actor for KeepsTimers {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.machine.pre_start(context)?;
    self.order.started.give();
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<StopNow>() {
      let own = context.self_ref();
      context.stop(&own);
      return Ok(());
    }
    self.machine.receive(context, message)
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.order.stops.give();
    self.order.go_on.comes();
    Ok(())
  }
}

/// A machine on a thread of its own, in a system whose time the test holds.
struct Pinned {
  system: ActorSystem,
  clock: HeldClock,
  order: Arc<Order>,
  machine: ActorRef,
  arrivals: Receiver<ThreadId>,
}

impl Pinned {
  /// Starts the machine, whose timer is on then.
  fn start(name: &str, start: fn(&mut Fsm<u8, u32>)) -> Self {
    let order = Arc::new(Order::default());
    let pinned = Arc::new(PinnedThreads(Arc::clone(&order)));
    let clock = HeldClock::default();
    let mut system =
      system_with_clock(name, on_threads(DEFAULT_DISPATCHER_ID).with_pinned(PINNED, pinned), Arc::new(clock.clone()));
    let ((sent, arrivals), of_machine) = (channel(), Arc::clone(&order));
    let made = move |context: &mut ActorContext<'_>| KeepsTimers {
      machine: machine(context, start, sent.clone()),
      order: Arc::clone(&of_machine),
    };
    let machine = system.actor_of(Props::with_context(made).with_dispatcher(PINNED));
    assert!(order.started.comes() && order.machine.set(machine.clone()).is_ok());
    Self { system, clock, order, machine, arrivals }
  }

  /// Subscribes an actor that reports what `read` finds in each event of the class `E`.
  fn events<E: 'static, T: Send + 'static>(&mut self, read: fn(&E) -> T) -> Receiver<T> {
    let (found, reports) = channel();
    let listener = self.system.actor_of(Props::new(move || ReadsEvents { read, found: found.clone() }));
    self.system.event_stream().subscribe(Some(listener), EventClass::of::<E>());
    reports
  }

  fn let_the_timer_come_due(&self) {
    self.clock.0.get_or_init(Instant::now);
  }
}

struct ReadsEvents<E, T> {
  read: fn(&E) -> T,
  found: Sender<T>,
}

impl<E: 'static, T: Send + 'static> Actor for ReadsEvents<E, T> {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<E>() {
      self.found.send((self.read)(event)).unwrap_or(());
    }
    Ok(())
  }
}

/// A pinned dispatcher sends the message of a timer that its machine left on after the end
/// of the machine too (`FSM.scala:138-150`, `ActorCell.scala:177`).
#[test]
fn a_timer_left_on_by_a_machine_of_a_pinned_dispatcher_becomes_a_dead_letter() {
  let timers = [single as fn(&mut Fsm<u8, u32>), state_timeout];
  for (start, while_it_stops) in timers.into_iter().flat_map(|start| [(start, false), (start, true)]) {
    let mut pinned = Pinned::start("FsmTimerPoolPinned", start);
    let dead_letters = pinned.events(|dead: &DeadLetter| dead.recipient().clone());
    pinned.machine.tell(StopNow, pinned.system.dead_letters());
    assert!(pinned.order.stops.comes());

    if while_it_stops {
      pinned.order.hold_next.store(true, Ordering::SeqCst);
      pinned.let_the_timer_come_due();
      assert!(pinned.order.held.comes());
      pinned.order.go_on.give();
    } else {
      pinned.order.go_on.give();
      assert!(pinned.order.machine_stops());
      pinned.let_the_timer_come_due();
    }

    assert_eq!(arrives(&dead_letters), Some(pinned.machine.clone()), "while the machine stops: {while_it_stops}");
    assert!(pinned.arrivals.try_recv().is_err());
  }
}

/// A dispatcher tries a task twice, logs that it was refused, and throws
/// (`Dispatcher.scala:103-118`). No other dispatcher takes the task.
#[test]
fn a_timer_that_the_dispatcher_of_its_machine_refuses_twice_is_lost_and_logged() {
  for start in [single as fn(&mut Fsm<u8, u32>), state_timeout] {
    let mut pinned = Pinned::start("FsmTimerPoolRefused", start);
    pinned.order.go_on.give();
    let errors = pinned.events(|error: &Error| error.message().map(str::to_string));

    pinned.order.refusals.store(2, Ordering::SeqCst);
    pinned.let_the_timer_come_due();

    assert_eq!(arrives(&errors), Some(Some("executeTask was rejected twice!".to_string())));
    assert!(pinned.arrivals.try_recv().is_err());
  }
}
