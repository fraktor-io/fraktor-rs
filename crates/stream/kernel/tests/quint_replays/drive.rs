// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Waits for what happens on a dispatcher thread while this thread drives the rest of a system.

use std::{
  env, thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor >= 1.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

/// Drives `system` until `done` holds, and returns whether it did. A guardian starts an actor in a
/// run of its own on the internal dispatcher (`ActorCell.scala:712-733`), so an idle caller's
/// thread does not mean that the actor has started.
pub(crate) fn drive_until(system: &mut ActorSystem, done: impl Fn(&ActorSystem) -> bool) -> bool {
  let deadline = Instant::now() + dilated(Duration::from_secs(10));
  loop {
    system.run_until_idle();
    if done(system) {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}
