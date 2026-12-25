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

//! What the platform gives the actor systems of the tests: the execution host of the test binary, and a
//! shard boundary with or without threads. The remote kernel may not use the actor bundle, which holds
//! the ones of the product, so the tests bring their own.

use std::{
  cell::Cell,
  collections::{hash_map::RandomState, VecDeque},
  hash::{BuildHasher, Hasher},
  mem,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Condvar, Mutex, OnceLock,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{
  define_execution_host,
  supervision::{FailureCatcher, RunOutcome},
  thread::{NoThread, ThreadSpawner},
  CompletionSignal, DeadlineDecision, DeadlineJob, DeadlineTimer, DispatcherExecutor, DispatcherExecutorFactory,
  ExecutionHost, PanicPayload, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};

static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);
static CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();

thread_local! {
  static CONTEXT: Cell<usize> = Cell::new(NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed));
}

fn real_time() -> Duration {
  CLOCK_ORIGIN.get_or_init(Instant::now).elapsed()
}

/// A flag that a thread sleeps on.
#[derive(Default)]
struct Signal {
  raised: Mutex<bool>,
  changed: Condvar,
}

impl WakeSignal for Signal {
  fn notify(&self) {
    *self.raised.lock().expect("signal") = true;
    self.changed.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let raised = self.raised.lock().expect("signal");
    let (mut raised, _) = self.changed.wait_timeout_while(raised, max, |raised| !*raised).expect("signal");
    mem::take(&mut *raised)
  }
}

impl CompletionSignal for Signal {
  fn notify(&self) {
    WakeSignal::notify(self);
  }

  /// Leaves the flag up, so that every later wait returns at once.
  fn wait(&self) {
    let raised = self.raised.lock().expect("signal");
    drop(self.changed.wait_while(raised, |raised| !*raised).expect("signal"));
  }
}

/// Makes the signals that the waiters of a system on threads sleep on.
pub(crate) struct TestSignals;

impl WakeSignalFactory for TestSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(Signal::default())
  }
}

struct TestHost;

impl ExecutionHost for TestHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  /// Every thread has a name of its own, because a thread that names the holder of a permit takes it over.
  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.get())
  }

  fn deadline_timer(&self) -> Option<&dyn DeadlineTimer> {
    Some(self)
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(real_time())
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(Signal::default()))
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    Some(Box::new(Signal::default()))
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for TestHost {
  /// Every deadline waits on a thread of its own. The job names the decision and does not hold it, and
  /// dropping the job stops nothing.
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    let pending = Arc::new(Mutex::new(Some(decide)));
    let stopped = Arc::new(Signal::default());
    let (named, stop) = (Arc::downgrade(&pending), Arc::clone(&stopped));
    thread::spawn(move || {
      WakeSignal::wait(&*stopped, delay);
      let decide = pending.lock().expect("deadline").take();
      if let Some(deliver) = decide.and_then(|decide| decide()) {
        deliver();
      }
    });
    Box::new(move || {
      let decide = named.upgrade().and_then(|pending| pending.lock().expect("deadline").take());
      drop(decide);
      WakeSignal::notify(&*stop);
    })
  }
}

define_execution_host!(TestHost, deadlines);

struct TestCatcher;

impl FailureCatcher for TestCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match catch_unwind(AssertUnwindSafe(body)) {
      | Ok(()) => RunOutcome::Completed,
      | Err(payload) => RunOutcome::Failed {
        message: payload
          .downcast_ref::<String>()
          .cloned()
          .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_owned())),
        cause_type: "panic",
        payload: Some(payload),
      },
    }
  }
}

/// Starts a thread for whatever it is asked to run: a thread of the system, or one task of a dispatcher.
struct TestThreads;

impl ThreadSpawner for TestThreads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    let started = thread::Builder::new().name(name.to_owned()).spawn(task);
    started.map(drop).map_err(|error| NoThread::new(Box::new(error)))
  }
}

impl DispatcherExecutor for TestThreads {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    thread::spawn(move || task.run());
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for TestThreads {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

#[derive(Default)]
struct Queue {
  closed: bool,
  envelopes: VecDeque<Envelope>,
}

/// The boundary of a system of the tests.
#[derive(Default)]
pub(crate) struct TestBoundary {
  threaded: bool,
  queue: Mutex<Queue>,
  arrived: Condvar,
  wake: Arc<Signal>,
}

impl TestBoundary {
  /// A boundary without threads and without a clock of the platform. The scheduler of a system that can
  /// start a thread moves itself in real time, whatever clock the system has.
  pub(crate) fn threadless() -> Self {
    Self::default()
  }

  /// A boundary with threads for the scheduler and the dispatchers, and with real time.
  pub(crate) fn threaded() -> Self {
    Self { threaded: true, ..Self::default() }
  }

  /// What runs the tasks of a dispatcher on threads.
  pub(crate) fn dispatcher_threads() -> Arc<dyn DispatcherExecutorFactory> {
    Arc::new(TestThreads)
  }

  fn dispatcher(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.threaded.then(Self::dispatcher_threads)
  }
}

impl ShardBoundary for TestBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.threaded.then(real_time)
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(TestCatcher))
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.threaded.then(|| Arc::new(TestThreads) as Arc<dyn ThreadSpawner>)
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.dispatcher()
  }

  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.dispatcher()
  }

  fn blocking_io_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.dispatcher()
  }

  fn post(&self, envelope: Envelope) {
    {
      let mut queue = self.queue.lock().expect("boundary");
      if queue.closed {
        return;
      }
      queue.envelopes.push_back(envelope);
    }
    self.arrived.notify_one();
    WakeSignal::notify(&*self.wake);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().expect("boundary").envelopes.pop_front()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    let queue = self.queue.lock().expect("boundary");
    let waits = |queue: &mut Queue| queue.envelopes.is_empty() && !queue.closed;
    let (mut queue, _) = self.arrived.wait_timeout_while(queue, max, waits).expect("boundary");
    queue.envelopes.pop_front()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().expect("boundary").envelopes.is_empty()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.threaded.then(|| Arc::clone(&self.wake) as Arc<dyn WakeSignal>)
  }

  fn close(&self) {
    self.queue.lock().expect("boundary").closed = true;
    self.arrived.notify_all();
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().expect("boundary").closed
  }
}
