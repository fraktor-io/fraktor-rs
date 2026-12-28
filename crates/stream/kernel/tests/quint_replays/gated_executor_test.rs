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

//! The hold of a [`GatedExecutor`] starts only once no earlier run is left, and a shutdown loses none
//! of the runs that it keeps.

use std::{sync::mpsc, thread, time::Duration};

use fraktor_actor_port::{DispatcherExecutorFactory, ExecutionFailure, Runnable};

use crate::{gated_executor::GatedExecutor, test_time::TestTime};

#[test]
fn hold_waits_for_the_run_that_came_before_it() {
  let limit = TestTime::dilated(Duration::from_secs(5));
  let gated = GatedExecutor::new();
  let threads = gated.create("gated");
  let (started, start) = mpsc::channel();
  let (finish, finished) = mpsc::channel::<()>();
  let earlier = Runnable::new(move || {
    started.send(()).expect("the test waits for the run");
    finished.recv().expect("the test ends the run");
  });
  threads.execute(earlier).expect("the threads take the run");
  start.recv_timeout(limit).expect("the run starts");

  let (held, hold) = mpsc::channel();
  let holding = gated.clone();
  let holder = thread::spawn(move || {
    holding.hold();
    held.send(()).expect("the test waits for the hold");
  });
  gated.await_waiting_hold();
  assert_eq!(
    hold.try_recv(),
    Err(mpsc::TryRecvError::Empty),
    "the hold began while an earlier run could take messages"
  );
  finish.send(()).expect("the run waits for its end");
  hold.recv_timeout(limit).expect("the hold begins once the run has ended");
  holder.join().expect("holder");

  let (ran, run) = mpsc::channel();
  threads.execute(Runnable::new(move || ran.send(()).expect("the test waits for the run"))).expect("the gate keeps it");
  assert_eq!(gated.held_runs(), 1, "the closed gate did not keep the run");
  assert_eq!(run.try_recv(), Err(mpsc::TryRecvError::Empty), "a run passed the closed gate");
  gated.release();
  run.recv_timeout(limit).expect("the run that was kept runs after the release");
  threads.shutdown();
}

// Dispatcher.scala:135-140, ThreadPoolBuilder.scala:316-321: the shutdown of an executor is orderly (#3391).
#[test]
fn a_shutdown_refuses_new_runs_and_loses_none_that_the_gate_keeps() {
  let gated = GatedExecutor::new();
  let threads = gated.create("gated");
  gated.hold();
  let (ran, runs) = mpsc::channel();
  for number in 0..2 {
    let ran = ran.clone();
    let kept = Runnable::new(move || ran.send(number).expect("the test waits for the run"));
    threads.execute(kept).expect("the gate keeps it");
  }

  threads.shutdown();
  let late = threads.execute(Runnable::new(|| {}));
  assert!(matches!(late, Err(ExecutionFailure::Rejected(_))), "a run came after the shutdown: {late:?}");
  assert_eq!(gated.held_runs(), 2, "the gate keeps what came before the shutdown, and nothing else");

  gated.release();
  let limit = TestTime::dilated(Duration::from_secs(5));
  let mut numbers = [(); 2].map(|()| runs.recv_timeout(limit).expect("a run that was kept runs after the release"));
  numbers.sort_unstable();
  assert_eq!(numbers, [0, 1]);
}
