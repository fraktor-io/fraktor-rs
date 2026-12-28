// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor system on the test thread, a lease that a test controls, and a way to wait for a
//! future.
//!
//! The crate depends on the actor kernel layer alone, also in its tests, so they bring their own
//! execution host.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::{ready, Future},
  mem,
  panic::{self, AssertUnwindSafe},
  pin::pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Condvar, LazyLock, Mutex,
  },
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, logging::Error, setup::ActorSystemSetup},
  dispatch::DispatcherPrerequisites,
  event::EventClass,
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{
  define_execution_host, CompletionSignal, ExecutionHost, PanicPayload, WakeSignal, WakeSignalFactory,
};
use fraktor_coordination::lease::{
  can_acquire, config::CoordinationSetup, holds_lease, Lease, LeaseError, LeaseFuture, LeaseLostCallback, LeaseSettings,
};

/// Hears when the thread that it is set on falls asleep, and when another thread wakes it.
pub(crate) trait SleepWatch: Send + Sync {
  /// Called with the signal locked, so nobody sees a woken thread as asleep.
  fn sleeps(&self, asleep: bool);
}

thread_local! {
  static WATCH: RefCell<Option<Arc<dyn SleepWatch>>> = const { RefCell::new(None) };
}

/// Lets `watch` hear about the wait signals that this thread makes from now on.
pub(crate) fn watch_this_thread(watch: Arc<dyn SleepWatch>) {
  WATCH.with(|current| *current.borrow_mut() = Some(watch));
}

#[derive(Default)]
struct Alarm {
  raised: bool,
  asleep: bool,
}

struct Signal {
  alarm: Mutex<Alarm>,
  changed: Condvar,
  watch: Option<Arc<dyn SleepWatch>>,
}

impl Signal {
  fn new() -> Self {
    Self {
      alarm: Mutex::default(),
      changed: Condvar::new(),
      watch: WATCH.with(|current| current.borrow().as_ref().map(Arc::clone)),
    }
  }

  fn set_asleep(&self, alarm: &mut Alarm, asleep: bool) {
    if alarm.asleep != asleep {
      alarm.asleep = asleep;
      if let Some(watch) = &self.watch {
        watch.sleeps(asleep);
      }
    }
  }
}

impl WakeSignal for Signal {
  fn notify(&self) {
    let mut alarm = self.alarm.lock().expect("signal");
    alarm.raised = true;
    self.set_asleep(&mut alarm, false);
    drop(alarm);
    self.changed.notify_all();
  }

  /// A wait that ends without a raise leaves the thread marked as asleep, because it waits again.
  fn wait(&self, max: Duration) -> bool {
    let mut alarm = self.alarm.lock().expect("signal");
    if !alarm.raised {
      self.set_asleep(&mut alarm, true);
      alarm = self.changed.wait_timeout_while(alarm, max, |alarm| !alarm.raised).expect("signal").0;
    }
    mem::take(&mut alarm.raised)
  }
}

impl CompletionSignal for Signal {
  fn notify(&self) {
    WakeSignal::notify(self);
  }

  fn wait(&self) {
    let alarm = self.alarm.lock().expect("signal");
    drop(self.changed.wait_while(alarm, |alarm| !alarm.raised).expect("signal"));
  }
}

struct Host;

static CONTEXTS: AtomicUsize = AtomicUsize::new(1);
static DRAWN: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static CONTEXT: usize = CONTEXTS.fetch_add(1, Ordering::Relaxed);
}

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.with(|id| *id))
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(Signal::new()))
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    Some(Box::new(Signal::new()))
  }

  fn random_u64(&self) -> u64 {
    DRAWN.fetch_add(1, Ordering::Relaxed) as u64
  }
}

define_execution_host!(Host);

impl WakeSignalFactory for Host {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(Signal::new())
  }
}

#[derive(Default)]
struct Boundary(Mutex<(bool, VecDeque<Envelope>)>);

impl ShardBoundary for Boundary {
  fn reentry_context_id(&self) -> Option<usize> {
    Host.context_id()
  }

  fn post(&self, envelope: Envelope) {
    let mut queue = self.0.lock().expect("queue");
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().expect("queue").1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().expect("queue").1.is_empty()
  }

  fn close(&self) {
    self.0.lock().expect("queue").0 = true;
  }

  fn is_closed(&self) -> bool {
    self.0.lock().expect("queue").0
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

/// An actor system whose dispatcher runs when the test asks for it.
pub(crate) struct TestSystem {
  pub(crate) system: ActorSystem,
  errors: Arc<Mutex<Vec<String>>>,
}

impl TestSystem {
  pub(crate) fn new(setup: CoordinationSetup) -> Self {
    Self::with_setup(ActorSystemSetup::empty().with_setup(setup))
  }

  pub(crate) fn with_setup(setup: ActorSystemSetup) -> Self {
    let setup = setup.with_setup(DispatcherPrerequisites::new(Arc::new(Host)));
    let mut system = ActorSystem::with_setup("coordination", Arc::new(Boundary::default()), setup);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&errors);
    let listener = system.function_ref("errors", move |_, message| {
      let error = message.downcast_ref::<Error>().expect("only errors are subscribed");
      seen.lock().expect("errors").push(error.cause_message().unwrap_or_default().to_owned());
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()), "the listener is new");
    Self { system, errors }
  }

  /// Returns the messages of the causes of the errors logged so far.
  pub(crate) fn errors(&mut self) -> Vec<String> {
    self.system.run_until_idle();
    self.errors.lock().expect("errors").clone()
  }

  /// Runs the dispatcher until `future` has ended.
  pub(crate) fn wait_for<T>(&mut self, future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    // More turns than any test needs, so a future that never ends fails its test at once.
    for _ in 0..100 {
      if let Poll::Ready(value) = future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        return value;
      }
      self.system.run_until_idle();
    }
    panic!("the future did not end")
  }
}

/// Who holds a lease resource, and whom to tell when it is lost.
#[derive(Default)]
struct Holding {
  owner: Option<String>,
  lost: Option<LeaseLostCallback>,
}

/// A lease resource in memory. Every lease made from it competes for it.
#[derive(Clone, Default)]
pub(crate) struct Resource(Arc<Mutex<Holding>>);

impl Resource {
  pub(crate) fn holder(&self) -> Option<String> {
    self.0.lock().expect("resource").owner.clone()
  }

  /// Takes the lease away from its holder, as an unreachable resource does.
  pub(crate) fn lose(&self) {
    let Holding { lost, .. } = mem::take(&mut *self.0.lock().expect("resource"));
    if let Some(lost) = lost {
      lost(None);
    }
  }

  fn acquire(&self, owner: &str, lost: Option<LeaseLostCallback>) -> bool {
    let mut holding = self.0.lock().expect("resource");
    let free = can_acquire(holding.owner.as_deref(), owner);
    if free {
      *holding = Holding { owner: Some(owner.to_owned()), lost };
    }
    free
  }
}

/// A lease on a [`Resource`].
pub(crate) struct ResourceLease {
  settings: LeaseSettings,
  resource: Resource,
}

impl ResourceLease {
  pub(crate) fn new(settings: LeaseSettings, resource: Resource) -> Self {
    Self { settings, resource }
  }
}

impl Lease for ResourceLease {
  fn settings(&self) -> &LeaseSettings {
    &self.settings
  }

  fn acquire(&self) -> LeaseFuture {
    Box::pin(ready(Ok(self.resource.acquire(self.settings.owner_name(), None))))
  }

  fn acquire_with_callback(&self, lease_lost: LeaseLostCallback) -> LeaseFuture {
    Box::pin(ready(Ok(self.resource.acquire(self.settings.owner_name(), Some(lease_lost)))))
  }

  fn release(&self) -> LeaseFuture {
    if self.check_lease() {
      *self.resource.0.lock().expect("resource") = Holding::default();
    }
    Box::pin(ready(Ok(true)))
  }

  fn check_lease(&self) -> bool {
    holds_lease(self.resource.holder().as_deref(), self.settings.owner_name())
  }
}

type NextAcquire = Box<dyn Fn() -> Result<bool, LeaseError> + Send + Sync>;

/// The lease of `LeaseHealthCheckSpec.scala:110-127`.
///
/// Its futures do their work when they are polled, as an `async` function does. So a release that
/// is started and then dropped is not counted.
pub(crate) struct MockLease {
  settings: LeaseSettings,
  next_acquire: Mutex<NextAcquire>,
  acquires: Arc<AtomicUsize>,
  releases: Arc<AtomicUsize>,
}

impl MockLease {
  pub(crate) fn new(settings: LeaseSettings) -> Self {
    Self {
      settings,
      next_acquire: Mutex::new(Box::new(|| Ok(true))),
      acquires: Arc::default(),
      releases: Arc::default(),
    }
  }

  pub(crate) fn set_next_acquire(&self, next: impl Fn() -> Result<bool, LeaseError> + Send + Sync + 'static) {
    *self.next_acquire.lock().expect("next") = Box::new(next);
  }

  pub(crate) fn acquires(&self) -> usize {
    self.acquires.load(Ordering::SeqCst)
  }

  pub(crate) fn releases(&self) -> usize {
    self.releases.load(Ordering::SeqCst)
  }
}

impl Lease for MockLease {
  fn settings(&self) -> &LeaseSettings {
    &self.settings
  }

  fn acquire(&self) -> LeaseFuture {
    self.acquires.fetch_add(1, Ordering::SeqCst);
    let answer = self.next_acquire.lock().expect("next")();
    Box::pin(ready(answer))
  }

  fn acquire_with_callback(&self, _lease_lost: LeaseLostCallback) -> LeaseFuture {
    self.acquire()
  }

  fn release(&self) -> LeaseFuture {
    let releases = Arc::clone(&self.releases);
    Box::pin(async move {
      releases.fetch_add(1, Ordering::SeqCst);
      Ok(true)
    })
  }

  fn check_lease(&self) -> bool {
    true
  }
}
