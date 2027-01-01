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

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use spin::Mutex;

use super::DetachedFuture;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::execution_context::Detour;
use crate::kernel::sync::{into_waker, Arc, ArcWake, Weak};
use crate::kernel::tests::FailingReports;

type Task = Box<dyn FnOnce() + Send>;

/// A dispatcher whose tasks the test runs, drops or refuses.
#[derive(Default)]
struct QueueDispatcher {
  tasks: Mutex<VecDeque<Task>>,
  refuses: AtomicBool,
  fails_after_running: AtomicBool,
  reported: Mutex<Vec<Option<String>>>,
}

impl QueueDispatcher {
  fn shared() -> (Arc<Self>, Arc<dyn TaskExecutor>) {
    let queue = Arc::new(Self::default());
    let dispatcher: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(&queue)) as Box<dyn TaskExecutor>);
    (queue, dispatcher)
  }

  fn len(&self) -> usize {
    self.tasks.lock().len()
  }

  fn take(&self) -> Task {
    self.tasks.lock().pop_front().expect("a task waits")
  }
}

impl TaskExecutor for QueueDispatcher {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    if self.refuses.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    if self.fails_after_running.load(Ordering::Acquire) {
      task();
      panic!("the dispatcher broke");
    }
    self.tasks.lock().push_back(task);
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    self.reported.lock().push(message.map(ToString::to_string));
  }
}

/// A dispatcher that runs its tasks on the stack of the caller, or refuses them. Its
/// detour leads to a queue.
struct InPlace {
  refuses: AtomicBool,
  detour: Detour,
}

impl InPlace {
  fn shared() -> (Arc<Self>, Arc<QueueDispatcher>, Arc<dyn TaskExecutor>) {
    let (elsewhere, threads) = QueueDispatcher::shared();
    let detour = Detour::new(Some(threads), false, Weak::new());
    let in_place = Arc::new(Self { refuses: AtomicBool::new(false), detour });
    let dispatcher: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(&in_place)) as Box<dyn TaskExecutor>);
    (in_place, elsewhere, dispatcher)
  }
}

impl TaskExecutor for InPlace {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    if self.refuses.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    task();
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {}

  fn detour(&self) -> Option<&Detour> {
    Some(&self.detour)
  }
}

fn inline() -> Arc<dyn TaskExecutor> {
  Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>)
}

/// What a [`Step`] does when it is polled, besides counting the poll.
enum Act {
  Wait,
  WakeAndWait,
  End(u32),
  Panic,
}

/// The store's side of a [`Step`]: its script, its waker and what happened to it.
#[derive(Default)]
struct Store {
  script: Mutex<VecDeque<Act>>,
  waker: Mutex<Option<Waker>>,
  polls: AtomicUsize,
  dropped: AtomicUsize,
}

impl Store {
  fn scripted(acts: impl IntoIterator<Item = Act>) -> Arc<Self> {
    Arc::new(Self { script: Mutex::new(acts.into_iter().collect()), ..Self::default() })
  }

  fn waker(&self) -> Waker {
    self.waker.lock().clone().expect("the work left a waker")
  }

  fn wake(&self) {
    self.waker().wake();
  }

  fn polls(&self) -> usize {
    self.polls.load(Ordering::Acquire)
  }

  fn dropped(&self) -> usize {
    self.dropped.load(Ordering::Acquire)
  }
}

/// Work that follows the script of its store.
struct Step(Arc<Store>);

impl Future for Step {
  type Output = u32;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<u32> {
    self.0.polls.fetch_add(1, Ordering::AcqRel);
    let act = self.0.script.lock().pop_front().expect("the script goes on");
    let previous = self.0.waker.lock().replace(context.waker().clone());
    drop(previous);
    match act {
      | Act::Wait => Poll::Pending,
      | Act::WakeAndWait => {
        context.waker().wake_by_ref();
        Poll::Pending
      },
      | Act::End(value) => Poll::Ready(value),
      | Act::Panic => panic!("the store broke"),
    }
  }
}

impl Drop for Step {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::AcqRel);
  }
}

#[derive(Default)]
struct CountingWaiter {
  wakes: AtomicUsize,
}

impl ArcWake for CountingWaiter {
  fn wake_by_ref(&self) {
    self.wakes.fetch_add(1, Ordering::AcqRel);
  }
}

fn poll_with<T: Send + 'static>(future: &mut DetachedFuture<T>, waiter: &Arc<CountingWaiter>) -> Poll<Option<T>> {
  let waker = into_waker(Arc::clone(waiter));
  Pin::new(future).poll(&mut Context::from_waker(&waker)).map(Result::ok)
}

#[test]
fn the_first_poll_runs_on_the_caller_and_the_next_ones_on_the_dispatcher() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  let waiter = Arc::new(CountingWaiter::default());
  let mut future = DetachedFuture::start(Step(Arc::clone(&store)), dispatcher);

  assert_eq!((store.polls(), queue.len()), (1, 0));
  assert_eq!(poll_with(&mut future, &waiter), Poll::Pending);
  assert_eq!(store.polls(), 1, "the one that waits does not poll the work");

  store.wake();
  assert_eq!((store.polls(), queue.len()), (1, 1), "a wake polls nothing on its own stack");

  queue.take()();
  assert_eq!((store.polls(), store.dropped()), (2, 1));
  assert_eq!(waiter.wakes.load(Ordering::Acquire), 1);
  assert_eq!(poll_with(&mut future, &waiter), Poll::Ready(Some(7)));
}

#[test]
fn the_work_goes_on_when_nobody_waits_any_more() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::Wait, Act::End(7)]);

  drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));
  assert_eq!(store.dropped(), 0, "the one that waited took the work along");

  store.wake();
  queue.take()();
  store.wake();
  queue.take()();
  assert_eq!((store.polls(), store.dropped()), (3, 1));
}

#[test]
fn wakes_before_a_poll_ask_for_one_poll() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::Wait, Act::End(7)]);
  drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));

  store.wake();
  store.wake();
  assert_eq!(queue.len(), 1);
  queue.take()();
  assert_eq!((store.polls(), queue.len()), (2, 0));
}

#[test]
fn a_wake_during_a_poll_asks_for_another_poll_after_it() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::WakeAndWait, Act::WakeAndWait, Act::End(7)]);
  drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));

  assert_eq!((store.polls(), queue.len()), (1, 1));
  queue.take()();
  assert_eq!((store.polls(), queue.len()), (2, 1));
  queue.take()();
  assert_eq!((store.polls(), store.dropped(), queue.len()), (3, 1, 0));
}

#[test]
fn a_wake_after_the_end_does_nothing() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));
  let late = store.waker();
  store.wake();
  queue.take()();

  late.wake();
  store.wake();
  assert_eq!((store.polls(), queue.len()), (2, 0));
}

/// A dispatcher without threads runs the poll where the wake is, and work that
/// wakes itself does not deepen that stack.
#[test]
fn a_dispatcher_without_threads_polls_again_without_nesting() {
  struct Depth {
    left: usize,
    running: Arc<AtomicUsize>,
  }
  impl Future for Depth {
    type Output = usize;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<usize> {
      assert_eq!(self.running.fetch_add(1, Ordering::AcqRel), 0, "a poll runs inside another one");
      context.waker().wake_by_ref();
      self.running.fetch_sub(1, Ordering::AcqRel);
      if self.left == 0 {
        return Poll::Ready(0);
      }
      self.left -= 1;
      Poll::Pending
    }
  }
  let waiter = Arc::new(CountingWaiter::default());
  // Nested polls of this many would overflow the stack of a test thread.
  let work = Depth { left: 200_000, running: Arc::default() };

  let mut future = DetachedFuture::start(work, inline());
  assert_eq!(poll_with(&mut future, &waiter), Poll::Ready(Some(0)));
}

#[test]
fn a_panic_of_the_work_is_its_outcome() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::Panic]);
  let waiter = into_waker(Arc::new(CountingWaiter::default()));
  let mut future = DetachedFuture::start(Step(Arc::clone(&store)), dispatcher);
  store.wake();
  queue.take()();

  assert_eq!(store.dropped(), 1);
  let Poll::Ready(Err(error)) = Pin::new(&mut future).poll(&mut Context::from_waker(&waiter)) else {
    panic!("the panic did not end the future");
  };
  assert_eq!(error.to_string(), "the store broke");
}

/// `Dispatcher.executeTask` throws at the one that hands a task over
/// (`Dispatcher.scala:103-118`), which is a thread of the store here.
#[test]
fn a_refused_poll_fails_the_future_and_drops_the_work() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait]);
  let waiter = Arc::new(CountingWaiter::default());
  let mut future = DetachedFuture::start(Step(Arc::clone(&store)), dispatcher);
  assert_eq!(poll_with(&mut future, &waiter), Poll::Pending);

  queue.refuses.store(true, Ordering::Release);
  store.wake();
  assert_eq!((store.polls(), store.dropped(), waiter.wakes.load(Ordering::Acquire)), (1, 1, 1));
  let Poll::Ready(Err(refusal)) = Pin::new(&mut future).poll(&mut Context::from_waker(Waker::noop())) else {
    panic!("the refusal is the outcome");
  };
  assert!(refusal.to_string().contains("the executor refused the task"), "{refusal}");
  assert!(queue.reported.lock().is_empty(), "the outcome carries the failure");

  // The store may still wake work that is gone.
  queue.refuses.store(false, Ordering::Release);
  store.wake();
  assert_eq!((store.polls(), queue.len()), (1, 0));
}

#[test]
fn a_poll_refused_after_a_wake_during_the_first_one_fails_the_future() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  queue.refuses.store(true, Ordering::Release);
  let store = Store::scripted([Act::WakeAndWait]);
  let mut future = DetachedFuture::start(Step(Arc::clone(&store)), dispatcher);
  assert_eq!(poll_with(&mut future, &Arc::default()), Poll::Ready(None));
  assert_eq!((store.polls(), store.dropped()), (1, 1));
}

#[test]
fn a_dispatcher_that_fails_after_the_poll_does_not_change_the_outcome() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  queue.fails_after_running.store(true, Ordering::Release);
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  let mut future = DetachedFuture::start(Step(Arc::clone(&store)), dispatcher);
  store.wake();
  assert_eq!(poll_with(&mut future, &Arc::default()), Poll::Ready(Some(7)));
  assert_eq!(queue.reported.lock().as_slice(), [Some(String::from("the dispatcher broke"))]);
}

#[test]
fn a_poll_dropped_by_its_dispatcher_can_be_asked_for_again() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));

  store.wake();
  drop(queue.take());
  store.wake();
  queue.take()();
  assert_eq!((store.polls(), store.dropped()), (2, 1));
}

#[test]
fn the_waker_of_a_waiter_that_goes_is_released() {
  let (_queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait]);
  let waiter = Arc::new(CountingWaiter::default());
  let mut future = DetachedFuture::start(Step(store), dispatcher);
  assert_eq!(poll_with(&mut future, &waiter), Poll::Pending);
  assert_eq!(Arc::strong_count(&waiter), 2);

  drop(future);
  assert_eq!(Arc::strong_count(&waiter), 1);
}

/// The wakers hold the run and the run holds the work. Its end opens that circle,
/// also while the store keeps a waker; a store that lets go of the last waker
/// takes the work along.
#[test]
fn the_work_and_its_dispatcher_are_released_without_arc_cycles() {
  fn started(acts: Vec<Act>) -> (Arc<QueueDispatcher>, Weak<dyn TaskExecutor>, Arc<Store>) {
    let (queue, dispatcher) = QueueDispatcher::shared();
    let held = Arc::downgrade(&dispatcher);
    let store = Store::scripted(acts);
    drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));
    (queue, held, store)
  }
  for last in [Act::End(7), Act::Panic] {
    let (queue, held, store) = started(Vec::from([Act::Wait, last]));
    store.wake();
    queue.take()();
    assert_eq!(store.dropped(), 1, "the work outlived its end");
    drop(store.waker.lock().take());
    assert!(held.upgrade().is_none(), "the run outlived its last waker");
  }

  let (_queue, held, store) = started(Vec::from([Act::Wait]));
  let last = store.waker.lock().take();
  drop(last);
  assert_eq!(store.dropped(), 1, "nothing can wake the work any more");
  assert!(held.upgrade().is_none());
}

/// The one that waits owns the future, and its waker holds the one that waits. Work
/// that goes without an outcome opens that circle, whichever was the last to hold it.
#[test]
fn work_that_goes_without_an_outcome_lets_go_of_the_one_that_waits() {
  #[derive(Default)]
  struct Owner {
    future: Mutex<Option<DetachedFuture<u32>>>,
  }
  impl ArcWake for Owner {
    fn wake_by_ref(&self) {}
  }
  fn wait(owner: &Arc<Owner>) {
    let waker = into_waker(Arc::clone(owner));
    let mut future = owner.future.lock();
    let future = future.as_mut().expect("the owner waits");
    assert!(Pin::new(future).poll(&mut Context::from_waker(&waker)).is_pending());
  }
  fn waiting() -> (Arc<QueueDispatcher>, Arc<Store>, Arc<Owner>) {
    let (queue, dispatcher) = QueueDispatcher::shared();
    let store = Store::scripted([Act::Wait]);
    let owner = Arc::new(Owner::default());
    *owner.future.lock() = Some(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));
    wait(&owner);
    (queue, store, owner)
  }
  fn assert_released(owner: Arc<Owner>, last: &str) {
    // A waiter that polls once more leaves nothing behind, either.
    wait(&owner);
    let held = Arc::downgrade(&owner);
    drop(owner);
    assert!(held.upgrade().is_none(), "the one that waits outlived the work: {last}");
  }

  let (_queue, store, owner) = waiting();
  let last = store.waker.lock().take();
  drop(last);
  assert_eq!(store.dropped(), 1);
  assert_released(owner, "the waker of the store");

  let (queue, store, owner) = waiting();
  store.wake();
  let waker = store.waker.lock().take();
  drop(waker);
  assert_eq!(store.dropped(), 0, "the poll that waits holds the work");
  drop(queue.take());
  assert_eq!(store.dropped(), 1);
  assert_released(owner, "a poll that never ran");
}

/// A store that keeps the waker of its work, and that the work returns. The one that
/// waits goes before the work ends, or after it and without the result.
#[test]
fn a_result_that_nobody_takes_goes_with_what_it_holds() {
  #[derive(Default)]
  struct Kept {
    waker: Mutex<Option<Waker>>,
  }
  struct Returning(Option<Arc<Kept>>);
  impl Future for Returning {
    type Output = Arc<Kept>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Arc<Kept>> {
      let store = self.0.as_ref().expect("the work has not ended");
      let first = store.waker.lock().replace(context.waker().clone()).is_none();
      if first {
        return Poll::Pending;
      }
      Poll::Ready(self.0.take().expect("the work has not ended"))
    }
  }

  for goes_first in [true, false] {
    let (queue, dispatcher) = QueueDispatcher::shared();
    let store = Arc::new(Kept::default());
    let held = Arc::downgrade(&store);
    let future = DetachedFuture::start(Returning(Some(Arc::clone(&store))), dispatcher);
    let waker = store.waker.lock().clone().expect("the work left a waker");
    waker.wake();
    drop(store);
    if goes_first {
      drop(future);
      queue.take()();
    } else {
      queue.take()();
      drop(future);
    }
    assert!(held.upgrade().is_none(), "the outcome keeps the store, waiter first: {goes_first}");
  }
}

/// The outcomes that a callback got, each with the drops of the work at that time.
type Calls = Arc<Mutex<Vec<(Option<u32>, usize)>>>;

/// Starts `store`'s work on `dispatcher` and leaves a callback for `executor`.
fn call_back(store: &Arc<Store>, dispatcher: Arc<dyn TaskExecutor>, executor: Arc<dyn TaskExecutor>) -> Calls {
  let calls = Calls::default();
  let (log, work) = (Arc::clone(&calls), Arc::clone(store));
  DetachedFuture::start(Step(Arc::clone(store)), dispatcher)
    .on_complete(move |outcome| log.lock().push((outcome.ok(), work.dropped())), executor);
  calls
}

/// `ActorContextImpl.scala:277-283`: with a parasitic executor, whoever completes the
/// future runs the callback.
#[test]
fn the_poll_that_ends_the_work_calls_back_after_the_work_is_dropped() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  let calls = call_back(&store, dispatcher, inline());

  store.wake();
  assert!(calls.lock().is_empty(), "the work has not ended");
  queue.take()();
  assert_eq!(calls.lock().as_slice(), [(Some(7), 1)]);
  assert_eq!(queue.len(), 0);
}

#[test]
fn work_that_ended_before_calls_back_at_once() {
  let (_queue, dispatcher) = QueueDispatcher::shared();
  let calls = call_back(&Store::scripted([Act::End(7)]), dispatcher, inline());
  assert_eq!(calls.lock().as_slice(), [(Some(7), 1)]);
}

/// `PipeToSupport.scala:30-36`: `andThen` runs the send as a task of its execution
/// context, whether the future has completed or not.
#[test]
fn a_callback_is_a_task_of_its_executor() {
  for script in [Vec::from([Act::End(7)]), Vec::from([Act::Wait, Act::End(7)])] {
    let waits = script.len() > 1;
    let (queue, dispatcher) = QueueDispatcher::shared();
    let (callbacks, executor) = QueueDispatcher::shared();
    let store = Store::scripted(script);
    let calls = call_back(&store, dispatcher, executor);
    if waits {
      assert_eq!(callbacks.len(), 0, "the work has not ended");
      store.wake();
      queue.take()();
    }
    assert!(calls.lock().is_empty(), "the one that ends the work ran the callback");
    callbacks.take()();
    assert_eq!(calls.lock().as_slice(), [(Some(7), 1)]);
  }
}

/// Nothing of the callback unwinds into the poll that ends the work.
#[test]
fn a_callback_that_fails_or_is_refused_is_reported_to_its_executor() {
  let (queue, dispatcher) = QueueDispatcher::shared();
  let (callbacks, executor) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  DetachedFuture::start(Step(Arc::clone(&store)), dispatcher).on_complete(|_| panic!("the callback broke"), executor);
  store.wake();
  queue.take()();
  callbacks.take()();
  assert_eq!(callbacks.reported.lock().as_slice(), [Some(String::from("the callback broke"))]);

  let (refusing, executor) = QueueDispatcher::shared();
  refusing.refuses.store(true, Ordering::Release);
  let (queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait, Act::End(7)]);
  let calls = call_back(&store, dispatcher, executor);
  store.wake();
  queue.take()();
  assert_eq!(refusing.reported.lock().as_slice(), [Some(String::from("the executor refused the task"))]);
  assert!(calls.lock().is_empty(), "a refused callback is not run elsewhere");
  assert_eq!(Arc::strong_count(&calls), 1, "a refused callback is dropped");
  assert!(queue.reported.lock().is_empty(), "the dispatcher of the work did its part");
}

#[test]
fn a_callback_goes_with_work_that_nothing_can_wake() {
  let (_queue, dispatcher) = QueueDispatcher::shared();
  let store = Store::scripted([Act::Wait]);
  let calls = call_back(&store, dispatcher, inline());
  assert_eq!(Arc::strong_count(&calls), 2);

  let last = store.waker.lock().take();
  drop(last);
  assert_eq!(store.dropped(), 1);
  assert_eq!(Arc::strong_count(&calls), 1, "the callback outlived the work");
  assert!(calls.lock().is_empty());
}

/// A store may wake the work under a lock that its poll takes. The polls after that one
/// may stay on their stack.
#[test]
fn a_poll_leaves_the_stack_of_the_one_that_wakes() {
  let (_in_place, elsewhere, dispatcher) = InPlace::shared();
  let store = Store::scripted([Act::Wait, Act::WakeAndWait, Act::End(7)]);
  drop(DetachedFuture::start(Step(Arc::clone(&store)), dispatcher));

  store.wake();
  assert_eq!((store.polls(), elsewhere.len()), (1, 1));
  elsewhere.take()();
  assert_eq!((store.polls(), store.dropped(), elsewhere.len()), (3, 1, 0));
}

/// The drop of the work may take the lock of the store as well, and so may whoever waits
/// for the outcome.
#[test]
fn the_end_of_refused_work_leaves_the_stack_of_the_one_that_wakes() {
  for runs in [true, false] {
    let (in_place, elsewhere, dispatcher) = InPlace::shared();
    let store = Store::scripted([Act::Wait]);
    let calls = call_back(&store, dispatcher, inline());
    in_place.refuses.store(true, Ordering::Release);

    store.wake();
    assert_eq!((store.dropped(), elsewhere.len()), (0, 1));
    assert!(calls.lock().is_empty());
    let end = elsewhere.take();
    if runs {
      end();
    } else {
      drop(end);
    }
    assert_eq!(calls.lock().as_slice(), [(None, 1)], "the detour runs its task: {runs}");
  }
}

#[test]
fn work_that_nothing_can_wake_leaves_the_stack_of_the_last_waker() {
  let (_in_place, elsewhere, dispatcher) = InPlace::shared();
  let store = Store::scripted([Act::Wait]);
  let calls = call_back(&store, dispatcher, inline());

  let last = store.waker.lock().take();
  drop(last);
  assert_eq!((store.dropped(), elsewhere.len()), (0, 1));
  elsewhere.take()();
  assert_eq!(store.dropped(), 1);
  assert_eq!(Arc::strong_count(&calls), 1, "the callback outlived the work");
  assert!(calls.lock().is_empty());
}

/// A task that breaks when it is woken.
struct BreakingWaiter;

impl ArcWake for BreakingWaiter {
  fn wake_by_ref(&self) {
    panic!("the waiter broke");
  }
}

/// A poll that goes past its dispatcher is still a task of it, which `TaskInvocation.run` would
/// end (`AbstractDispatcher.scala:58-64`). The one that wakes the work is no part of that.
#[test]
fn a_report_that_panics_in_a_poll_past_the_dispatcher_does_not_reach_the_one_that_wakes() {
  for fails_for_tasks in [false, true] {
    let context = Arc::new(FailingReports::in_place());
    if fails_for_tasks {
      context.fail_for_tasks();
    }
    let dispatcher: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(&context)) as Box<dyn TaskExecutor>);
    let store = Store::scripted([Act::Wait, Act::End(7)]);
    let mut future = DetachedFuture::start(Step(Arc::clone(&store)), dispatcher);
    let waiter = into_waker(Arc::new(BreakingWaiter));
    assert!(Pin::new(&mut future).poll(&mut Context::from_waker(&waiter)).is_pending());

    store.wake();
    assert_eq!((store.polls(), store.dropped()), (2, 1));
    assert_eq!(context.task_failures(), [Some(String::from("report of the waiter broke"))]);
  }
}
