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

//! The hold of a [`GatedExecutor`] starts only once no earlier run is left.

use std::{sync::mpsc, thread, time::Duration};

use fraktor_actor_port::{DispatcherExecutorFactory, Runnable};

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
