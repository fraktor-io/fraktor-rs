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

//! Unit tests of the slot pool of `MapAsyncUnorderedStage`.

extern crate std;

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomPinned,
  mem::size_of,
  pin::{pin, Pin},
  ptr::from_ref,
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel_domain::async_slots::{MapAsyncParallelism, SlotTenancy};
use fraktor_testkit_itf::replay::ReplayMode;
use quint_connect::runner::run_test;

use super::{
  Completion, MapAsyncUnorderedStage, SlotLease, SomeFuture, UnorderedCore, UnorderedState, INITIAL_POOL_CAP,
};
use crate::{
  async_map::{
    slot_lease_mbt_test::{live_run, outcome, replay_cached, slot_leases, Futures, LeasingStage},
    StageFuture,
  },
  kernel::{
    error::StreamError,
    stage::{StageContext, StageLogic, WakeGate},
    sync::Arc,
  },
};

fn pending() -> StageFuture<Option<i32>> {
  Box::pin(poll_fn(|_| Poll::Pending))
}

fn parallelism(value: i32) -> MapAsyncParallelism {
  MapAsyncParallelism::validate(value).expect("a positive parallelism")
}

/// Leases a slot as `start` does.
fn lease(pool: &mut UnorderedState<i32>) -> SlotLease {
  match pool.acquire_free() {
    | Ok(lease) => lease,
    | Err(index) => {
      let lease = pool.push_new_slot(Waker::noop().clone(), WakeGate::new());
      assert_eq!(lease.index, index);
      lease
    },
  }
}

fn run(pool: &mut UnorderedState<i32>) -> SlotLease {
  let lease = lease(pool);
  assert!(pool.store_running(&lease, pending()).is_none());
  lease
}

/// Ends the running future of `lease` with `result` as a wake does.
fn finish(
  pool: &mut UnorderedState<i32>,
  lease: &SlotLease,
  result: Result<Option<i32>, StreamError>,
  out_available: bool,
) -> Completion<i32> {
  assert!(pool.take_running(lease.index).is_ok());
  pool.complete(lease, result, out_available)
}

#[test]
fn a_huge_parallelism_makes_only_the_slots_in_use() {
  let mut pool = UnorderedState::new(parallelism(i32::MAX));
  assert!(pool.slots.is_empty());
  assert!(pool.slots.capacity() <= INITIAL_POOL_CAP);
  for element in 0..1_000 {
    let lease = run(&mut pool);
    assert_eq!((lease.index, lease.generation), (0, element + 1));
    assert!(matches!(finish(&mut pool, &lease, Ok(Some(7)), true), Completion::Emit(7)));
  }
  assert_eq!((pool.slots.len(), pool.in_flight, pool.budget.held()), (1, 0, 0));
}

#[test]
fn an_earlier_element_does_not_touch_the_next_one_in_its_slot() {
  let mut pool = UnorderedState::new(parallelism(1));
  let earlier = run(&mut pool);
  assert!(matches!(finish(&mut pool, &earlier, Ok(Some(1)), true), Completion::Emit(1)));
  let next = run(&mut pool);
  assert_eq!(next.index, earlier.index);
  assert!(pool.store_running(&earlier, pending()).is_some(), "the caller drops the future");
  assert!(matches!(pool.complete(&earlier, Ok(Some(1)), true), Completion::Stale(Ok(Some(1)))));
  assert_eq!((pool.in_flight, pool.budget.held()), (1, 1));
  assert!(pool.take_running(next.index).is_ok(), "the next future still runs");
}

#[test]
fn a_later_element_leaves_first_and_frees_its_slot() {
  let mut pool = UnorderedState::new(parallelism(2));
  assert!(matches!(pool.take_running(0), Err(None)), "no such slot");
  let first = run(&mut pool);
  let second = run(&mut pool);
  assert!(matches!(finish(&mut pool, &second, Ok(Some(2)), true), Completion::Emit(2)));
  assert!(matches!(pool.take_running(second.index), Err(Some(_))), "a free slot");
  let third = run(&mut pool);
  assert_eq!((third.index, pool.slots.len()), (second.index, 2));
  assert!(matches!(finish(&mut pool, &first, Ok(None), true), Completion::Skipped { todo_is_zero: false }));
  let failure = Err(StreamError::from_message("boom"));
  assert!(matches!(finish(&mut pool, &third, failure, true), Completion::Failed { todo_is_zero: true, .. }));
}

#[test]
fn a_result_without_demand_frees_its_slot_and_keeps_its_place() {
  let mut pool = UnorderedState::new(parallelism(2));
  for element in 1..=2 {
    let lease = run(&mut pool);
    assert_eq!(lease.index, 0);
    assert!(matches!(finish(&mut pool, &lease, Ok(Some(element)), false), Completion::Buffered));
  }
  assert_eq!((pool.in_flight, pool.buffer.len(), pool.budget.has_room()), (0, 2, false));
}

/// Notes its address in every poll and is ready in the second one.
struct Pinned {
  polled_at: Vec<usize>,
  _pinned: PhantomPinned,
}

impl Future for Pinned {
  type Output = Result<usize, StreamError>;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    let address = from_ref(&*self).addr();
    // SAFETY: only the list changes, and nothing is moved out of `self`.
    let polled_at = unsafe { &mut self.get_unchecked_mut().polled_at };
    polled_at.push(address);
    match polled_at.as_slice() {
      | [first, second] => Poll::Ready(Ok(usize::from(first == second))),
      | _ => Poll::Pending,
    }
  }
}

#[test]
fn some_future_keeps_the_pin_of_its_future() {
  let mut future = pin!(SomeFuture(Pinned { polled_at: Vec::new(), _pinned: PhantomPinned }));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(future.as_mut().poll(&mut cx).is_pending());
  assert!(matches!(future.as_mut().poll(&mut cx), Poll::Ready(Ok(Some(1)))), "polled at one address");
}

#[test]
fn some_future_passes_a_failure_on_and_adds_nothing_to_the_size() {
  let failed = pin!(SomeFuture(ready(Err::<i32, _>(StreamError::from_message("boom")))));
  let Poll::Ready(Err(error)) = failed.poll(&mut Context::from_waker(Waker::noop())) else {
    panic!("a failure");
  };
  assert_eq!(error.to_string(), "boom");
  type Inner = Ready<Result<i32, StreamError>>;
  assert_eq!(size_of::<SomeFuture<Inner>>(), size_of::<Inner>());
}

impl LeasingStage for Arc<UnorderedCore<i64>> {
  fn tenancies(&self) -> Vec<SlotTenancy> {
    self.state.with(|pool| pool.slots.iter().map(|slot| slot.tenancy).collect())
  }

  fn settle(&self, cx: &mut StageContext<'_>, index: usize, generation: u64, element: i64) -> Result<(), StreamError> {
    let lease = SlotLease { index, generation, waker: Waker::noop().clone(), gate: WakeGate::new() };
    self.complete_slot(cx, &lease, Ok(Some(element)))
  }
}

/// The stage with two slots, wired as in a graph.
fn leasing_stage(futures: Futures) -> (StageLogic, Box<dyn LeasingStage>) {
  let stage = MapAsyncUnorderedStage::new(2, move |id| Ok(futures.of(id))).expect("a valid parallelism");
  let core = stage.core(stage.decider.clone(), stage.failure_log.clone());
  (stage.wire(core.clone(), 0, 1), Box::new(core))
}

/// Replays `run`, and gives its number of states with what came out, or the first divergence.
fn replay(run: &str, mode: ReplayMode) -> Result<(usize, Vec<i64>), String> {
  let (driver, progress) = slot_leases(leasing_stage);
  let result = match mode {
    | ReplayMode::Cache => replay_cached(run, driver),
    | ReplayMode::Live => run_test(driver, live_run(run)),
  };
  outcome(run, result, &progress)
}

fn assert_a_stale_lease_is_refused(mode: ReplayMode) {
  assert_eq!(replay("aStaleLeaseIsRefusedWithoutOrderTest", mode), Ok((10, vec![2, 3])));
}

/// The spec lets the first result end the second element, and the stage does not.
fn assert_an_admitted_stale_lease_is_caught(mode: ReplayMode) {
  let divergence = r#"step 5 SettleLate.elements.2.phase: expected {"tag":"Emitted"}, got {"tag":"Running"}"#;
  assert_eq!(replay("mutantStaleLeaseIsAdmittedWithoutOrderTest", mode), Err(divergence.to_string()));
}

#[test]
fn unordered_slot_lease_follows_the_cached_run() {
  assert_a_stale_lease_is_refused(ReplayMode::Cache);
}

#[test]
fn unordered_slot_lease_rejects_the_cached_mutant() {
  assert_an_admitted_stale_lease_is_caught(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unordered_slot_lease_follows_the_run() {
  assert_a_stale_lease_is_refused(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unordered_slot_lease_rejects_the_mutant() {
  assert_an_admitted_stale_lease_is_caught(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
