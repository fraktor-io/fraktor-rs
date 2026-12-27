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

//! Unit tests for the steps of a thread pool, without its threads.

use std::{
  io,
  num::NonZeroUsize,
  sync::mpsc::{channel, Sender, TryRecvError},
  time::Duration,
};

use fraktor_actor_port::{ExecutionFailure, Runnable};

use super::{Next, SubmitOutcome, Task, ThreadPoolState};
use crate::tests::handed_back;
use crate::thread_numbers::OwnThreadNumbers;
use crate::thread_pool::ThreadPoolConfig;

mod thread_pool_sections_mbt_test;

const KEEP_ALIVE: Duration = Duration::from_secs(7);

/// A pool without a thread.
fn new_state(core: usize, core_timeout: bool) -> ThreadPoolState {
  ThreadPoolState::new(
    ThreadPoolConfig::new(core).with_keep_alive_time(KEEP_ALIVE).with_allow_core_timeout(core_timeout),
    OwnThreadNumbers::shared(),
  )
}

/// Hands over a task for which the pool starts a thread, which begins it.
/// Returns the number of the thread.
fn grow(state: &mut ThreadPoolState) -> usize {
  let mut started = None;
  let start = |number| {
    started = Some(number);
    Ok(())
  };
  assert!(matches!(state.submit(Runnable::new(|| {}), start).unwrap(), SubmitOutcome::Started), "the task waits");
  let number = started.expect("the pool starts a thread for the task");
  assert!(matches!(state.begin(number), Next::Run(_)), "the thread begins the task it was started for");
  number
}

/// Hands over a task for which the pool starts no thread.
fn queue_up(state: &mut ThreadPoolState) {
  assert!(matches!(
    state.submit(Runnable::new(|| {}), |number| panic!("the pool starts the thread {number}")).unwrap(),
    SubmitOutcome::Queued
  ));
}

/// An operating system that starts no thread.
fn refuse(_: usize) -> io::Result<()> {
  Err(io::Error::other("no thread is left"))
}

#[test]
fn a_thread_that_may_end_sleeps_for_the_keep_alive_time() {
  let cases =
    [(1, true, Some(KEEP_ALIVE)), (1, false, None), (0, true, Some(KEEP_ALIVE)), (0, false, Some(KEEP_ALIVE))];
  for (core, core_timeout, expected) in cases {
    let mut state = new_state(core, core_timeout);
    grow(&mut state);
    match state.finish() {
      | Next::Sleep(limit) => assert_eq!(limit, expected, "core {core}, core timeout {core_timeout}"),
      | Next::Run(_) | Next::End => panic!("a thread without a task sleeps first"),
    }
  }
}

#[test]
fn a_thread_whose_time_is_over_runs_the_task_that_came_meanwhile() {
  let mut state = new_state(1, true);
  grow(&mut state);
  assert!(matches!(state.finish(), Next::Sleep(_)));
  queue_up(&mut state);

  assert!(matches!(state.look(true), Next::Run(_)), "the thread ended and left the task behind");
  assert!(matches!(state.finish(), Next::Sleep(_)));
  assert!(matches!(state.look(true), Next::End));
  assert_eq!(grow(&mut state), 2, "the pool still counts the thread that ended");
}

#[test]
fn a_task_comes_back_when_its_thread_is_refused_also_beside_other_threads() {
  let mut state = new_state(3, true);
  let refused = |state: &mut ThreadPoolState, full| {
    let failure = state.submit(Runnable::new(|| {}), refuse).expect_err("the task waits for another thread");
    let rejection = handed_back(failure);
    assert_eq!(rejection.cause().expect("the system gave a reason").to_string(), "no thread is left");
    assert_eq!(state.is_at_full_throttle(), full, "the pool counts a thread that did not start");
  };

  refused(&mut state, true);
  assert_eq!(grow(&mut state), 2, "a refused thread uses up its number");
  refused(&mut state, true);
  assert_eq!(grow(&mut state), 4);
  assert!(matches!(state.finish(), Next::Sleep(_)), "a refused task is in the queue");
  refused(&mut state, false);
}

#[test]
fn a_refused_thread_after_a_panic_leaves_the_pool_with_the_others() {
  let mut state = new_state(2, true);
  grow(&mut state);
  grow(&mut state);
  queue_up(&mut state);

  assert_eq!(state.replace(refuse).unwrap_err().to_string(), "no thread is left");

  assert!(state.is_at_full_throttle(), "the pool counts a thread that did not start");
  assert!(matches!(state.finish(), Next::Run(_)), "the other thread leaves the task in the queue");
  assert_eq!(grow(&mut state), 4, "the pool does not grow back");
}

#[test]
fn a_task_that_no_thread_is_left_for_runs_after_the_next_one() {
  let mut state = new_state(1, true);
  grow(&mut state);
  queue_up(&mut state);
  state.replace(refuse).unwrap_err();
  assert!(state.is_at_full_throttle(), "the pool counts a thread that did not start");

  grow(&mut state);

  assert!(matches!(state.finish(), Next::Run(_)), "the task that waited is lost");
}

#[test]
fn after_the_shutdown_only_a_task_that_waits_needs_a_thread_after_a_panic() {
  let mut state = new_state(1, true);
  grow(&mut state);
  queue_up(&mut state);
  state.shut_down();

  let mut started = None;
  let start = |number| {
    started = Some(number);
    Ok(())
  };
  state.replace(start).unwrap();
  assert!(matches!(state.begin(started.expect("the pool leaves the task behind")), Next::Run(_)));
  state.replace(|number| panic!("the pool starts the thread {number}")).unwrap();
  assert!(state.is_at_full_throttle(), "the pool counts a thread that ended");
}

#[test]
fn bounded_queue_grows_to_max_pool_size_then_runs_on_caller_and_rejects_after_shutdown() {
  let config = ThreadPoolConfig::new(1)
    .with_max_pool_size(2)
    .with_task_queue_size(NonZeroUsize::new(1))
    .with_keep_alive_time(KEEP_ALIVE)
    .with_allow_core_timeout(false);
  let mut state = ThreadPoolState::new(config, OwnThreadNumbers::shared());

  // Task 1 starts the core thread.
  assert_eq!(grow(&mut state), 1);
  // Task 2 fits into the bounded queue of capacity 1.
  queue_up(&mut state);
  // Task 3 overflows the queue and starts a second thread up to max_pool_size = 2.
  assert_eq!(grow(&mut state), 2);
  // Task 4 finds both queue and max_pool_size full -> RunOnCaller.
  let outcome = state.submit(Runnable::new(|| {}), |n| panic!("must not start thread {n}")).unwrap();
  assert!(matches!(outcome, SubmitOutcome::RunOnCaller(_)));

  // After shutdown, submission is rejected instead of running on caller.
  state.shut_down();
  assert!(state.submit(Runnable::new(|| {}), |n| panic!("must not start thread {n}")).is_err());
}

/// Hands over the task `task`. The operating system starts its thread, or refuses it.
fn hand_over(
  state: &mut ThreadPoolState,
  ran: &Sender<u32>,
  task: u32,
  starts: bool,
) -> Result<SubmitOutcome, ExecutionFailure> {
  let ran = ran.clone();
  state.submit(Runnable::new(move || ran.send(task).unwrap()), |number| if starts { Ok(()) } else { refuse(number) })
}

/// The thread `number` begins and runs tasks until it would sleep.
fn run_all(state: &mut ThreadPoolState, number: usize) {
  let mut next = state.begin(number);
  while let Next::Run(task) = next {
    task.run();
    next = state.finish();
  }
}

/// The pool of the published `pekko-actor` 2.0.0 runs the tasks it kept first
/// (`AbstractDispatcher.scala:527-537, 582-593`).
#[test]
fn a_pool_without_a_core_keeps_the_tasks_whose_threads_are_refused() {
  let mut state = new_state(0, true);
  let (ran, runs) = channel();

  for task in [1, 2] {
    let Err(ExecutionFailure::NoThread(refused)) = hand_over(&mut state, &ran, task, false) else {
      panic!("the pool does not say that it keeps the task {task}");
    };
    assert_eq!(refused.cause().to_string(), "no thread is left");
    assert!(state.is_at_full_throttle(), "the pool counts a thread that did not start");
  }
  assert!(matches!(hand_over(&mut state, &ran, 3, true), Ok(SubmitOutcome::Started)));
  run_all(&mut state, 3);

  assert_eq!(runs.try_iter().collect::<Vec<_>>(), [1, 2, 3]);
}

/// A full queue takes no task, so there the refused one comes back, and the next one
/// passes the task that was kept, as in the published pool.
#[test]
fn a_pool_without_a_core_hands_a_refused_task_back_when_its_queue_is_full() {
  let config = ThreadPoolConfig::new(0).with_max_pool_size(2).with_task_queue_size(NonZeroUsize::new(1));
  let mut state = ThreadPoolState::new(config, OwnThreadNumbers::shared());
  let (ran, runs) = channel();

  assert!(matches!(hand_over(&mut state, &ran, 1, false), Err(ExecutionFailure::NoThread(_))));
  let Err(ExecutionFailure::Rejected(refused)) = hand_over(&mut state, &ran, 2, false) else {
    panic!("the pool does not hand the task back");
  };
  assert_eq!(refused.cause().map(ToString::to_string).as_deref(), Some("no thread is left"));
  assert!(matches!(hand_over(&mut state, &ran, 3, true), Ok(SubmitOutcome::Started)));
  run_all(&mut state, 3);
  assert_eq!(runs.try_iter().collect::<Vec<_>>(), [3, 1]);

  refused.into_task().run();
  assert_eq!(runs.try_iter().collect::<Vec<_>>(), [2], "the task that came back is another one");
}

#[test]
fn a_pool_with_a_core_hands_a_refused_task_back_and_keeps_none() {
  for core in [1, 2] {
    let mut state = new_state(core, true);
    let (ran, runs) = channel();

    let Err(ExecutionFailure::Rejected(refused)) = hand_over(&mut state, &ran, 1, false) else {
      panic!("a pool with a core of {core} does not hand the task back");
    };
    assert_eq!(refused.cause().map(ToString::to_string).as_deref(), Some("no thread is left"));
    assert!(matches!(hand_over(&mut state, &ran, 2, true), Ok(SubmitOutcome::Started)));
    run_all(&mut state, 2);
    assert_eq!(runs.try_iter().collect::<Vec<_>>(), [2], "the pool kept the refused task");

    refused.into_task().run();
    assert_eq!(runs.try_iter().collect::<Vec<_>>(), [1]);
  }
}

/// The published pool never ends then, and does not run the task.
#[test]
fn a_shutdown_leaves_a_kept_task_in_the_queue() {
  let mut state = new_state(0, true);
  let (ran, runs) = channel();
  assert!(matches!(hand_over(&mut state, &ran, 1, false), Err(ExecutionFailure::NoThread(_))));

  state.shut_down();

  assert!(matches!(hand_over(&mut state, &ran, 2, true), Err(ExecutionFailure::Rejected(_))));
  drop(ran);
  assert_eq!(runs.try_recv(), Err(TryRecvError::Empty), "the pool dropped the task or ran it");
  drop(state);
  assert_eq!(runs.try_recv(), Err(TryRecvError::Disconnected), "the task outlives its pool");
}
