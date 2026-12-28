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

//! Contract tests for `ActorContext::pipe_to_self` in `BehaviorTestKit`
//! (#2468).
//!
//! Pekko's `BehaviorTestKit` receives the `AdaptMessage` of `pipeToSelf` in
//! its self inbox and adapts it when the message is run
//! (`BehaviorTestKitImpl.scala:232`). The port's stubbed context queues the
//! piped result unadapted, in order with the other messages, and
//! `BehaviorTestKit::run_one` runs the function: never before, once when the
//! message is run, and a function that panics fails the run, not the thread
//! that completed the future. A wake queues a run at the end of the inbox;
//! `run_one` polls the future at most once for the oldest run, handles the
//! result in the same call when it is ready, and otherwise ends without
//! taking another message.

use std::{
  any::Any,
  future::{ready, Future},
  panic::{self, AssertUnwindSafe},
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
};

use crate::support::Promise;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

/// What the behavior saw and how often the function ran.
#[derive(Default)]
struct Observed {
  handled: Mutex<Vec<String>>,
  mapped: AtomicUsize,
}

impl Observed {
  fn handled(&self) -> Vec<String> {
    self.handled.lock().unwrap().clone()
  }

  fn mapped(&self) -> usize {
    self.mapped.load(Ordering::SeqCst)
  }
}

/// Pipes `future` on `pipe`, mapping `Ok(n)` to `ok: n`, `Err(e)` to
/// `ko: e`, and panicking on `Ok(0)`, and records every other message.
fn piping<F>(observed: &Arc<Observed>, future: impl Fn() -> F + Send + Sync + 'static) -> Behavior<String>
where
  F: Future<Output = Result<u32, String>> + Send + 'static,
{
  let observed = Arc::clone(observed);
  Behaviors::receive(move |context, msg: String| {
    if msg == "pipe" {
      let mapping = Arc::clone(&observed);
      context.pipe_to_self(future(), move |result| {
        mapping.mapped.fetch_add(1, Ordering::SeqCst);
        match result {
          | Ok(0) => panic!("the function fails"),
          | Ok(n) => format!("ok: {n}"),
          | Err(e) => format!("ko: {e}"),
        }
      });
    } else {
      observed.handled.lock().unwrap().push(msg);
    }
    Behaviors::same()
  })
}

#[test]
fn a_ready_result_is_adapted_when_it_is_run() {
  let observed = Arc::new(Observed::default());
  let mut testkit = BehaviorTestKit::new(piping(&observed, || ready(Ok(7))));

  testkit.run("pipe".to_owned());
  assert!(testkit.self_inbox().has_messages());
  assert_eq!(observed.mapped(), 0, "the function ran before the piped result was run");
  testkit.run_one();
  assert_eq!((observed.mapped(), observed.handled()), (1, vec!["ok: 7".to_owned()]));
}

#[test]
fn a_result_completed_later_is_adapted_when_it_is_run() {
  let observed = Arc::new(Observed::default());
  let promise: Promise<Result<u32, String>> = Promise::new();
  let piped = promise.clone();
  let mut testkit = BehaviorTestKit::new(piping(&observed, move || piped.clone()));

  testkit.run("pipe".to_owned());
  assert!(!testkit.self_inbox().has_messages());
  promise.complete(Err("late".to_owned()));
  assert_eq!(observed.mapped(), 0, "the function ran where the future completed");
  testkit.run_one();
  assert_eq!((observed.mapped(), observed.handled()), (1, vec!["ko: late".to_owned()]));
}

#[test]
fn a_piped_result_keeps_its_place_among_the_other_messages() {
  let observed = Arc::new(Observed::default());
  let mut testkit = BehaviorTestKit::new(piping(&observed, || ready(Ok(1))));
  let self_ref = testkit.self_inbox().actor_ref().clone();

  self_ref.tell("before".to_owned());
  testkit.run("pipe".to_owned());
  self_ref.tell("after".to_owned());
  testkit.run_one();
  testkit.run_one();
  testkit.run_one();
  assert_eq!(observed.handled(), vec!["before".to_owned(), "ok: 1".to_owned(), "after".to_owned()]);
}

#[test]
fn a_function_that_fails_fails_the_run_not_the_completing_thread() {
  let observed = Arc::new(Observed::default());
  let promise: Promise<Result<u32, String>> = Promise::new();
  let piped = promise.clone();
  let mut testkit = BehaviorTestKit::new(piping(&observed, move || piped.clone()));

  testkit.run("pipe".to_owned());
  let completed = panic::catch_unwind(AssertUnwindSafe(|| promise.complete(Ok(0))));
  assert!(completed.is_ok(), "the function failed where the future completed");
  assert_eq!(observed.mapped(), 0);
  let run = panic::catch_unwind(AssertUnwindSafe(|| testkit.run_one()));
  assert!(run.is_err(), "the failing function did not fail the run");
  assert_eq!(observed.mapped(), 1);
}

/// A future its test wakes with or without a value.
#[derive(Clone, Default)]
struct Wakeable {
  slot: Arc<Mutex<(Option<u32>, Option<Waker>)>>,
}

impl Wakeable {
  fn wake(&self, value: Option<u32>) {
    let waker = {
      let mut slot = self.slot.lock().unwrap();
      slot.0 = value;
      slot.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl Future for Wakeable {
  type Output = Result<u32, String>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let mut slot = self.slot.lock().unwrap();
    match slot.0.take() {
      | Some(value) => Poll::Ready(Ok(value)),
      | None => {
        let previous = slot.1.replace(context.waker().clone());
        drop(slot);
        drop(previous);
        Poll::Pending
      },
    }
  }
}

#[test]
fn a_wake_without_a_result_runs_no_function_and_consumes_no_other_message() {
  let observed = Arc::new(Observed::default());
  let source = Wakeable::default();
  let piped = source.clone();
  let mut testkit = BehaviorTestKit::new(piping(&observed, move || piped.clone()));
  let self_ref = testkit.self_inbox().actor_ref().clone();

  testkit.run("pipe".to_owned());
  source.wake(None);
  self_ref.tell("normal".to_owned());
  testkit.run_one();
  assert_eq!(observed.handled(), Vec::<String>::new(), "the pending run consumed another message");
  assert!(testkit.self_inbox().has_messages());
  testkit.run_one();
  assert_eq!((observed.mapped(), observed.handled()), (0, vec!["normal".to_owned()]));

  source.wake(Some(5));
  assert_eq!(observed.mapped(), 0, "the function ran where the future completed");
  testkit.run_one();
  assert_eq!((observed.mapped(), observed.handled()), (1, vec!["normal".to_owned(), "ok: 5".to_owned()]));
  assert!(!testkit.self_inbox().has_messages());
}

/// Wakes itself on its first poll and is never ready; records its drop.
struct WakesItselfOnce {
  woken: bool,
  _held: Arc<()>,
}

impl Future for WakesItselfOnce {
  type Output = Result<u32, String>;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    if !self.woken {
      self.woken = true;
      context.waker().wake_by_ref();
    }
    Poll::Pending
  }
}

#[test]
fn a_test_kit_dropped_with_a_queued_run_releases_the_future() {
  let held = Arc::new(());
  let released = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let observed = Arc::new(Observed::default());
  let mut testkit = BehaviorTestKit::new(piping(&observed, move || WakesItselfOnce {
    woken: false,
    _held: holder.lock().unwrap().take().expect("the behavior pipes once"),
  }));

  testkit.run("pipe".to_owned());
  assert!(testkit.self_inbox().has_messages(), "the wake queued no run");
  drop(testkit);
  assert!(released.upgrade().is_none(), "the queued run kept the future after the test kit was dropped");
}

/// Keeps its waker in a shared slot it does not take it out of, and records
/// its drop and whether the slot's lock was free then.
struct KeepsItsWaker {
  waker: Arc<Mutex<Option<Waker>>>,
  lock_was_free: Arc<Mutex<Option<bool>>>,
  _held: Arc<()>,
}

impl Drop for KeepsItsWaker {
  fn drop(&mut self) {
    let free = self.waker.try_lock().is_ok();
    *self.lock_was_free.lock().unwrap() = Some(free);
  }
}

impl Future for KeepsItsWaker {
  type Output = Result<u32, String>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

#[test]
fn a_test_kit_dropped_releases_the_future_whose_source_keeps_its_waker_and_a_later_wake_under_its_lock_releases_nothing(
) {
  let held = Arc::new(());
  let released = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
  let lock_was_free = Arc::new(Mutex::new(None));
  let (slot, dropped) = (Arc::clone(&waker), Arc::clone(&lock_was_free));
  let observed = Arc::new(Observed::default());
  let mut testkit = BehaviorTestKit::new(piping(&observed, move || KeepsItsWaker {
    waker: Arc::clone(&slot),
    lock_was_free: Arc::clone(&dropped),
    _held: holder.lock().unwrap().take().expect("the behavior pipes once"),
  }));

  testkit.run("pipe".to_owned());
  drop(testkit);
  assert!(
    released.upgrade().is_none(),
    "the future was kept by the waker its source keeps after the test kit was dropped"
  );
  let kept = waker.lock().unwrap();
  kept.as_ref().expect("the future registered its waker").wake_by_ref();
  drop(kept);
  assert_eq!(*lock_was_free.lock().unwrap(), Some(true), "the future was dropped while the source held its lock");
}

/// Where a source keeps the waker of the future it completes.
type WakerSlot = Arc<Mutex<Option<Waker>>>;

/// A panic payload that panics when it is dropped.
struct PanicsWhenItsPayloadIsDropped;

impl Drop for PanicsWhenItsPayloadIsDropped {
  fn drop(&mut self) {
    panic!("the payload panics when dropped");
  }
}

/// Stays pending with its waker kept outside, and panics with `payload` when
/// dropped.
struct PanicsWhenDropped {
  waker: Arc<Mutex<Option<Waker>>>,
  payload: fn() -> Box<dyn Any + Send>,
}

impl Future for PanicsWhenDropped {
  type Output = Result<u32, String>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for PanicsWhenDropped {
  fn drop(&mut self) {
    panic::panic_any((self.payload)());
  }
}

#[test]
fn a_test_kit_dropped_releases_every_future_although_drops_panic_with_payloads_that_panic_too() {
  let held = Arc::new(());
  let released = Arc::downgrade(&held);
  let holder = Mutex::new(Some(held));
  let waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
  let lock_was_free = Arc::new(Mutex::new(None));
  let (slot, dropped) = (Arc::clone(&waker), Arc::clone(&lock_was_free));
  let first_slot: WakerSlot = Arc::new(Mutex::new(None));
  let second_slot: WakerSlot = Arc::new(Mutex::new(None));
  let kept_slots = (Arc::clone(&first_slot), Arc::clone(&second_slot));
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, _: String| {
    context
      .pipe_to_self(PanicsWhenDropped { waker: Arc::clone(&kept_slots.0), payload: || Box::new("first") }, |result| {
        format!("{result:?}")
      });
    context.pipe_to_self(
      PanicsWhenDropped { waker: Arc::clone(&kept_slots.1), payload: || Box::new(PanicsWhenItsPayloadIsDropped) },
      |result| format!("{result:?}"),
    );
    context.pipe_to_self(
      KeepsItsWaker {
        waker: Arc::clone(&slot),
        lock_was_free: Arc::clone(&dropped),
        _held: holder.lock().unwrap().take().expect("the behavior pipes once"),
      },
      |result| format!("{result:?}"),
    );
    Behaviors::same()
  }));

  testkit.run("pipe".to_owned());
  let unwound = panic::catch_unwind(AssertUnwindSafe(move || drop(testkit)));
  assert!(unwound.is_err(), "the first panic of the drops was not raised");
  assert!(released.upgrade().is_none(), "a panic in the drop of another future kept the last one");
  assert!(first_slot.lock().unwrap().is_some() && second_slot.lock().unwrap().is_some(), "the sources keep the wakers");
}

/// Wakes itself once when first polled and stays pending, holds `_held`,
/// and panics when dropped.
struct WakesItselfAndPanicsWhenDropped {
  woken: bool,
  _held: Arc<()>,
}

impl Future for WakesItselfAndPanicsWhenDropped {
  type Output = Result<u32, String>;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    if !self.woken {
      self.woken = true;
      context.waker().wake_by_ref();
    }
    Poll::Pending
  }
}

impl Drop for WakesItselfAndPanicsWhenDropped {
  fn drop(&mut self) {
    panic!("the piped future panics when dropped");
  }
}

#[test]
fn a_test_kit_dropped_with_queued_runs_of_futures_whose_drops_panic_releases_them_all_without_aborting() {
  let (first, second) = (Arc::new(()), Arc::new(()));
  let released = (Arc::downgrade(&first), Arc::downgrade(&second));
  let holders = Mutex::new(vec![first, second]);
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, _: String| {
    for held in holders.lock().unwrap().drain(..) {
      context
        .pipe_to_self(WakesItselfAndPanicsWhenDropped { woken: false, _held: held }, |result| format!("{result:?}"));
    }
    Behaviors::same()
  }));

  testkit.run("pipe".to_owned());
  assert!(testkit.self_inbox().has_messages(), "the wakes queued no runs");
  let unwound = panic::catch_unwind(AssertUnwindSafe(move || drop(testkit)));
  assert!(unwound.is_err(), "the first panic of the drops was not raised");
  assert!(released.0.upgrade().is_none() && released.1.upgrade().is_none(), "a future was kept");
}

/// A panic payload that counts its drops on `drops` and, while `remaining`
/// is above zero, panics with the next link when dropped.
struct PanicChain {
  remaining: usize,
  drops: Arc<AtomicUsize>,
}

impl Drop for PanicChain {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.remaining > 0 {
      panic::panic_any(PanicChain { remaining: self.remaining - 1, drops: Arc::clone(&self.drops) });
    }
  }
}

/// Stays pending with its waker kept outside, and panics with a chain of
/// `links` payloads when dropped.
struct PanicsWithAChain {
  waker: WakerSlot,
  links: usize,
  drops: Arc<AtomicUsize>,
}

impl Future for PanicsWithAChain {
  type Output = Result<u32, String>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().unwrap().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

impl Drop for PanicsWithAChain {
  fn drop(&mut self) {
    panic::panic_any(PanicChain { remaining: self.links - 1, drops: Arc::clone(&self.drops) });
  }
}

/// A kit piping one future per entry of `links`, each panicking with a chain
/// of that many payloads counted on `drops` when dropped, with the slots
/// that keep their wakers.
fn piping_chains(links: &'static [usize], drops: &Arc<AtomicUsize>) -> (BehaviorTestKit<String>, Vec<WakerSlot>) {
  let slots: Vec<WakerSlot> = links.iter().map(|_| Arc::new(Mutex::new(None))).collect();
  let (counted, kept_slots) = (Arc::clone(drops), slots.clone());
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, _: String| {
    for (slot, links) in kept_slots.iter().zip(links) {
      context.pipe_to_self(
        PanicsWithAChain { waker: Arc::clone(slot), links: *links, drops: Arc::clone(&counted) },
        |result| format!("{result:?}"),
      );
    }
    Behaviors::same()
  }));
  testkit.run("pipe".to_owned());
  (testkit, slots)
}

#[test]
fn a_test_kit_dropped_while_its_thread_unwinds_drops_the_payloads_of_the_futures_whose_drops_panic() {
  let drops = Arc::new(AtomicUsize::new(0));
  let (testkit, slots) = piping_chains(&[1, 1], &drops);
  let unwound = panic::catch_unwind(AssertUnwindSafe(move || {
    let _dropped_while_unwinding = testkit;
    panic::panic_any("the test unwinds");
  }));
  assert!(unwound.is_err(), "the panic of the test was not raised");
  drop(slots);
  assert_eq!(drops.load(Ordering::SeqCst), 2, "a payload of a release during unwinding was leaked, not dropped");
  assert_eq!(Arc::strong_count(&drops), 1, "a payload of a release is still alive");
}

#[test]
fn a_test_kit_dropped_leaks_only_the_payload_thrown_by_the_drop_of_a_discarded_payload() {
  let drops = Arc::new(AtomicUsize::new(0));
  let (testkit, slots) = piping_chains(&[1, 3], &drops);
  let unwound = panic::catch_unwind(AssertUnwindSafe(move || drop(testkit)));
  drop(unwound.expect_err("the first panic of the drops was not raised"));
  drop(slots);
  assert_eq!(drops.load(Ordering::SeqCst), 2, "the raised payload and the discarded one each drop once");
  assert_eq!(Arc::strong_count(&drops), 2, "the payload the discarded drop threw is leaked, not dropped");
}
