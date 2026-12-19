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

//! Unit tests for the clock of tokio.

use crate::tests::dilated;
use core::time::Duration;
use std::thread;

use fraktor_actor_port::Clock;
use tokio::runtime::{Builder, Runtime};

use super::TokioClock;

use tokio::runtime::Handle;
use tokio::time::advance;
fn paused_runtime() -> Runtime {
  Builder::new_current_thread().enable_time().start_paused(true).build().expect("the runtime builds")
}

#[test]
fn a_paused_clock_moves_only_as_far_as_the_test_advances_it() {
  let runtime = paused_runtime();
  let clock = TokioClock::new(runtime.handle());
  assert_eq!(clock.monotonic(), Duration::ZERO, "a paused clock does not move by itself");

  runtime.block_on(advance(Duration::from_secs(5)));
  assert_eq!(clock.monotonic(), Duration::from_secs(5));
}

#[test]
fn every_thread_reads_the_paused_clock_of_the_runtime() {
  let runtime = paused_runtime();
  let clock = runtime.block_on(async { TokioClock::new(&Handle::current()) });

  runtime.block_on(advance(Duration::from_secs(5)));
  let read_elsewhere =
    thread::scope(|scope| scope.spawn(|| clock.monotonic()).join().expect("the reader does not panic"));
  thread::sleep(dilated(Duration::from_millis(20)));

  assert_eq!(read_elsewhere, Duration::from_secs(5), "a thread outside the runtime reads the runtime's clock");
  assert_eq!(clock.monotonic(), Duration::from_secs(5), "the real time that passed does not move it");
}
