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

//! The contract of `Clock`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::SystemClock;
#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::TokioClock;
use fraktor_actor_port::Clock;
#[cfg(feature = "tokio")]
use tokio::runtime::{Builder, Runtime};

contract_tests! {
  [
    the_time_never_goes_back,
    the_time_moves_on_as_the_thread_sleeps,
  ],
  adaptor_std => SystemClock::new(),
  #[cfg(feature = "tokio")]
  adaptor_tokio => TokioClockOnRuntime::new(),
}

/// The tokio clock with the runtime it reads. The fields drop in order, so
/// the clock is dropped before the runtime.
#[cfg(feature = "tokio")]
struct TokioClockOnRuntime {
  clock: TokioClock,
  _runtime: Runtime,
}

#[cfg(feature = "tokio")]
impl TokioClockOnRuntime {
  fn new() -> Self {
    let runtime = Builder::new_current_thread().enable_time().build().expect("the runtime builds");
    Self { clock: TokioClock::new(runtime.handle()), _runtime: runtime }
  }
}

#[cfg(feature = "tokio")]
impl Clock for TokioClockOnRuntime {
  fn monotonic(&self) -> Duration {
    self.clock.monotonic()
  }
}

fn the_time_never_goes_back<C: Clock>(new: impl Fn() -> C) {
  let clock = new();
  let mut last = clock.monotonic();

  for _ in 0..1000 {
    let now = clock.monotonic();
    assert!(now >= last, "the time went back from {last:?} to {now:?}");
    last = now;
  }
}

fn the_time_moves_on_as_the_thread_sleeps<C: Clock>(new: impl Fn() -> C) {
  const SLEEP: Duration = Duration::from_millis(20);
  let clock = new();
  let before = clock.monotonic();

  let slept = TestTimeFactor::from_env().dilated(SLEEP);
  thread::sleep(slept);
  assert!(clock.monotonic() - before >= slept);
}
