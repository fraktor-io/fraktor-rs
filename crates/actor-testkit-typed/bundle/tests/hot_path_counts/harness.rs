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

//! Counts what the thread of a test does on the real path of a message (#101).
//!
//! The counts come from the ports a user of the kernel has: the lock factory of
//! the system, the executor of its dispatcher, its failure catcher, and the
//! global allocator of the test binary. The executor keeps every run until the test asks for it, so
//! everything happens on the thread that counts and a count never depends on the
//! load of the machine.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::VecDeque;
use std::fmt;
use std::ops::Sub;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::coordinated_shutdown::settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    logging::{LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
  sync::SpinLockFactory,
};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

/// The throughput of Pekko's default dispatcher (`reference.conf:622`).
pub(crate) const THROUGHPUT: usize = 5;
/// The sections of the pool in a hand-over of a mailbox that knows its executor.
///
/// Pekko takes no lock here: `registerForExecution` reads the executor from a
/// volatile field (`Dispatcher.scala:71, 146-154`). It was 2 while every
/// hand-over asked the pool (#101).
pub(crate) const POOL_SECTIONS_OF_A_HAND_OVER: usize = 0;
/// The sections in which the first hand-over of a mailbox finds the executor:
/// one of `DispatcherPool::slots` and one of `LazyDispatcherExecutor::state`.
pub(crate) const POOL_SECTIONS_OF_THE_FIRST_HAND_OVER: usize = 2;
/// How often a count is taken. Every time has to give the same.
const REPEATS: usize = 100;

thread_local! {
  static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
  static BYTES: Cell<usize> = const { Cell::new(0) };
  static SECTIONS: Cell<usize> = const { Cell::new(0) };
  static CATCHES: Cell<usize> = const { Cell::new(0) };
  /// Whether the next allocation is the one to follow.
  static FOLLOW_NEXT: Cell<bool> = const { Cell::new(false) };
  /// The followed allocation, or null once it is free again.
  static FOLLOWED: Cell<*mut u8> = const { Cell::new(ptr::null_mut()) };
}

struct CountingAllocator;

// SAFETY: every call is forwarded to the system allocator unchanged. The
// default `alloc_zeroed` and `realloc` call `alloc`, so they are counted too.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATIONS.set(ALLOCATIONS.get() + 1);
    BYTES.set(BYTES.get() + layout.size());
    // SAFETY: the caller's layout is passed on as given.
    let address = unsafe { System.alloc(layout) };
    if FOLLOW_NEXT.replace(false) {
      FOLLOWED.set(address);
    }
    address
  }

  unsafe fn dealloc(&self, address: *mut u8, layout: Layout) {
    if FOLLOWED.get() == address {
      FOLLOWED.set(ptr::null_mut());
    }
    // SAFETY: the pointer came from `alloc` above with the same layout.
    unsafe { System.dealloc(address, layout) }
  }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

/// Runs `work` and follows the first allocation it makes, which must be that of
/// a message.
pub(crate) fn follow_message<R>(work: impl FnOnce() -> R) -> R {
  FOLLOW_NEXT.set(true);
  let result = work();
  assert!(!FOLLOW_NEXT.get(), "the work makes a message");
  result
}

/// Returns how many handles the followed message has now, or 0 once its memory
/// is free again.
///
/// The kernel has no function that tells, and none is added for a test. A
/// message is one `Arc`, whose allocation starts with the strong count.
/// `the_handles_of_a_message_are_counted` fails if that ever changes.
pub(crate) fn handles() -> usize {
  let address = FOLLOWED.get();
  if address.is_null() {
    return 0;
  }
  // SAFETY: the allocation is live, because `dealloc` clears the address on this
  // thread and only this thread has the message. It starts with an atomic of
  // the size and alignment of a pointer.
  unsafe { &*address.cast::<AtomicUsize>() }.load(Ordering::Relaxed)
}

/// Returns how many bytes `work` allocates on this thread.
pub(crate) fn allocated_bytes(work: impl FnOnce()) -> usize {
  let before = BYTES.get();
  work();
  BYTES.get() - before
}

/// Returns how often `work` runs something under the failure catcher of the
/// system on this thread.
pub(crate) fn catches(work: impl FnOnce()) -> usize {
  let before = CATCHES.get();
  work();
  CATCHES.get() - before
}

/// The failure catcher of the system, which counts.
struct CountingCatcher(Arc<dyn FailureCatcher>);

impl FailureCatcher for CountingCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    CATCHES.set(CATCHES.get() + 1);
    self.0.run(body)
  }
}

/// Returns how many handles of the actor of `reference` there are.
///
/// As for [`handles`], the kernel has no function that tells. A reference is one
/// `Arc`. `the_handles_of_a_reference_are_counted` fails if that ever changes.
pub(crate) fn references(reference: &ActorRef) -> usize {
  const { assert!(size_of::<ActorRef>() == size_of::<*const AtomicUsize>(), "a reference is one pointer") };
  assert!(!reference.is_no_sender(), "nobody has no handle");
  // SAFETY: the reference is one pointer to the allocation of an `Arc`, which it
  // keeps alive and which starts with an atomic of the size and alignment of a
  // pointer.
  unsafe { &**ptr::from_ref(reference).cast::<*const AtomicUsize>() }.load(Ordering::Relaxed)
}

/// Passes every call on to a lock of the kernel and counts the sections it runs.
/// How many there are does not depend on the kind of lock.
struct CountingLocks;

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(CountingLock(SpinLockFactory.new_lock()))
  }
}

struct CountingLock(Box<dyn RawLock>);

fn count_section() {
  SECTIONS.set(SECTIONS.get() + 1);
}

// SAFETY: `self.0` keeps the contract, and every call goes to it unchanged.
unsafe impl RawLock for CountingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    count_section();
    self.0.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let ran = self.0.try_lock(section);
    if ran {
      count_section();
    }
    ran
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    self.0.try_acquire()?;
    count_section();
    Ok(())
  }

  unsafe fn release(&self) {
    // SAFETY: the caller took this lock with `try_acquire`, which took `self.0`.
    unsafe { self.0.release() }
  }
}

/// Keeps every run until the test asks for it, in a queue that never grows.
#[derive(Clone)]
struct HeldRuns {
  held: Arc<Mutex<VecDeque<Runnable>>>,
  submitted: Arc<AtomicUsize>,
}

impl HeldRuns {
  fn new() -> Self {
    Self { held: Arc::new(Mutex::new(VecDeque::with_capacity(64))), submitted: Arc::default() }
  }

  fn run_next(&self) -> bool {
    let run = self.held.lock().unwrap().pop_front();
    run.map(Runnable::run).is_some()
  }
}

impl DispatcherExecutor for HeldRuns {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let mut held = self.held.lock().unwrap();
    assert!(held.len() < held.capacity(), "the queue must not grow while the test counts");
    held.push_back(task);
    self.submitted.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }

  fn shutdown(&self) {
    self.held.lock().unwrap().clear();
  }
}

impl DispatcherExecutorFactory for HeldRuns {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// What some work did on this thread.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts {
  /// Heap allocations.
  pub(crate) allocations: usize,
  /// Sections of the kernel's locks.
  pub(crate) sections: usize,
  /// Runs handed to the executor of the dispatcher.
  pub(crate) submitted: usize,
}

impl Sub for Counts {
  type Output = Self;

  fn sub(self, other: Self) -> Self {
    Self {
      allocations: self.allocations - other.allocations,
      sections: self.sections - other.sections,
      submitted: self.submitted - other.submitted,
    }
  }
}

impl fmt::Display for Counts {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { allocations, sections, submitted } = self;
    write!(formatter, "allocations={allocations} lock_sections={sections} runs_submitted={submitted}")
  }
}

/// Prints one line of the table that #101 collects.
#[expect(clippy::print_stdout, reason = "#101 reads the counts of a run with --nocapture")]
pub(crate) fn report(name: &str, value: &dyn fmt::Display) {
  println!("COUNT {name}: {value}");
}

/// A system whose one dispatcher hands its runs to the test.
pub(crate) struct Rig {
  pub(crate) system: ActorSystem,
  runs: HeldRuns,
  parent: ActorRef,
}

impl Rig {
  fn new(name: &str, prerequisites: DispatcherPrerequisites) -> Self {
    let runs = HeldRuns::new();
    let throughput = Throughput::new(THROUGHPUT.try_into().expect("a small throughput"));
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(runs.clone()), throughput);
    // The default logger answers from an actor, whose run nobody would ask for.
    let mut dispatch_settings = DispatchSettings::new();
    dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let shutdown = CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig {
      run_by_actor_system_terminate: false,
      ..Default::default()
    })
    .expect("valid shutdown settings");
    let setup = ActorSystemSetup::empty()
      .with_setup(prerequisites)
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(dispatch_settings)
      .with_setup(shutdown)
      .with_setup(dispatchers);
    let boundary = ChannelBoundary::new();
    let catcher = CountingCatcher(boundary.failure_catcher().expect("the boundary of std has a catcher"));
    let mut system = ActorSystem::with_setup_and_failure_catcher(name, Arc::new(boundary), setup, Arc::new(catcher));
    let parent = system.actor_of(Props::new(|| Parent));
    let rig = Self { system, runs, parent };
    rig.run_all();
    rig
  }

  /// Runs the oldest run that waits. Returns whether there was one.
  pub(crate) fn run_next(&self) -> bool {
    self.runs.run_next()
  }

  /// Runs what waits, and what that hands over, until nothing waits.
  pub(crate) fn run_all(&self) {
    while self.run_next() {}
  }

  /// Runs `work` with the context of an actor and then everything that waits.
  pub(crate) fn inside<R: Send + 'static>(&self, work: impl FnOnce(&mut ActorContext<'_>) -> R + Send + 'static) -> R {
    let result = Arc::new(Mutex::new(None));
    let answer = Arc::clone(&result);
    let errand: Errand = Box::new(move |context| *answer.lock().unwrap() = Some(work(context)));
    self.parent.tell(Mutex::new(Some(errand)), self.parent.no_sender());
    self.run_all();
    let result = result.lock().unwrap().take();
    result.expect("the parent has done its errand")
  }

  /// Creates a child that takes messages and does nothing, as the actors of
  /// `benchmarks/actor-compare` are created.
  pub(crate) fn child(&self) -> ActorRef {
    self.inside(|context| context.actor_of_anonymous(sink()))
  }

  /// Returns what `work` does on this thread.
  pub(crate) fn count(&mut self, work: impl FnOnce(&mut Self)) -> Counts {
    let before = self.totals();
    work(self);
    self.totals() - before
  }

  fn totals(&self) -> Counts {
    Counts {
      allocations: ALLOCATIONS.get(),
      sections: SECTIONS.get(),
      submitted: self.runs.submitted.load(Ordering::Relaxed),
    }
  }
}

impl Drop for Rig {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.run_all();
  }
}

/// What a [`Parent`] does with its context.
type Errand = Box<dyn FnOnce(&mut ActorContext<'_>) + Send>;

struct Parent;

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let errand = message.downcast_ref::<Mutex<Option<Errand>>>().and_then(|errand| errand.lock().unwrap().take());
    if let Some(errand) = errand {
      errand(context);
    }
    Ok(())
  }
}

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The recipe of a classic actor that takes messages and does nothing.
pub(crate) fn sink() -> Props {
  Props::new(|| Sink)
}

/// Counts what `scenario` returns on a system named `name`.
///
/// A counting lock is one more box around a lock, so the allocations come from
/// a second system, which has the locks of the standard library's threads.
pub(crate) fn counted(name: &str, scenario: impl Fn(&mut Rig) -> Counts) -> Counts {
  let std = std_dispatcher_prerequisites;
  let sections = scenario(&mut Rig::new(name, std().with_lock_factory(Arc::new(CountingLocks))));
  let plain = scenario(&mut Rig::new(name, std()));
  assert_eq!(plain.sections, 0, "only a counting lock counts its sections");
  assert_eq!(plain.submitted, sections.submitted, "a counting lock changes no hand-over");
  Counts { sections: sections.sections, ..plain }
}

/// Takes a count again and again, and returns it if it is always the same.
///
/// `once` starts and ends with nothing waiting. The first rounds are left out:
/// the queue of a mailbox keeps the memory it once had.
pub(crate) fn steady(mut once: impl FnMut() -> Counts) -> Counts {
  for _ in 0..REPEATS {
    once();
  }
  let first = once();
  for round in 0..REPEATS {
    assert_eq!(once(), first, "round {round}");
  }
  first
}

/// What the stages of a message cost.
pub(crate) struct Path {
  /// A send to an idle actor, which hands a run over.
  pub(crate) idle_send: Counts,
  /// A send to an actor whose run waits already.
  pub(crate) scheduled_send: Counts,
  /// A run that handles one message and leaves the actor idle.
  pub(crate) run_of_one: Counts,
  /// A run that handles two messages and leaves the actor idle.
  pub(crate) run_of_two: Counts,
  /// A run that handles as many messages as the throughput allows and leaves the
  /// actor idle.
  pub(crate) full_run: Counts,
  /// Such a run that leaves one more message and hands the next run over.
  pub(crate) full_run_with_rest: Counts,
}

impl Path {
  /// Counts the stages for the actor that `create` returns the `tell` of.
  pub(crate) fn of<Tell: Fn()>(name: &str, create: impl Fn(&mut Rig) -> Tell) -> Self {
    let stage = |stage: &dyn Fn(&mut Rig, &Tell) -> Counts| {
      counted(name, |rig| {
        let tell = create(rig);
        rig.run_all();
        steady(|| {
          let counts = stage(rig, &tell);
          rig.run_all();
          counts
        })
      })
    };
    let run_after = |messages: usize| {
      stage(&|rig, tell| {
        (0..messages).for_each(|_| tell());
        rig.count(|rig| assert!(rig.run_next(), "a run waits"))
      })
    };
    let path = Self {
      idle_send: stage(&|rig, tell| rig.count(|_| tell())),
      scheduled_send: stage(&|rig, tell| {
        tell();
        rig.count(|_| tell())
      }),
      run_of_one: run_after(1),
      run_of_two: run_after(2),
      full_run: run_after(THROUGHPUT),
      full_run_with_rest: run_after(THROUGHPUT + 1),
    };
    path.report(name);
    path
  }

  /// What one more message costs in a run.
  pub(crate) fn delivery(&self) -> Counts {
    self.run_of_two - self.run_of_one
  }

  fn report(&self, name: &str) {
    let stages: [(&str, &Counts); 7] = [
      ("idle send", &self.idle_send),
      ("scheduled send", &self.scheduled_send),
      ("run of 1 message", &self.run_of_one),
      ("run of 2 messages", &self.run_of_two),
      ("run of 5 messages", &self.full_run),
      ("run of 5 messages, 1 left, handed over again", &self.full_run_with_rest),
      ("one more message in a run", &self.delivery()),
    ];
    for (stage, counts) in stages {
      report(&format!("{name}: {stage}"), counts);
    }
  }
}
