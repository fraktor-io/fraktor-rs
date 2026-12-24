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

//! A handle on a running state machine that reads and sets its state.
//!
//! Mirrors `org.apache.pekko.testkit.TestFSMRef`.

mod test_fsm_ref_impl;

#[cfg(test)]
mod fsm_timer_boundaries_mbt_test;
#[cfg(test)]
mod fsm_timer_cadence_mbt_test;
#[cfg(test)]
mod fsm_timing_clock_mbt_test;
#[cfg(test)]
mod fsm_timing_mbt_test;
#[cfg(test)]
mod held_scheduler_test;
#[cfg(test)]
mod test_fsm_ref_mbt_test;
#[cfg(test)]
mod traced_system_test;

use core::marker::PhantomData;
use core::time::Duration;

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::test_support::fsm::FsmHandle;

#[cfg(test)]
#[path = "test_fsm_ref_test.rs"]
mod tests;

/// A handle on a running state machine that reads its state name and data,
/// sets its state, and starts and cancels its timers from outside the
/// machine. The executor fires the timers; the handle's records of them
/// are for reading.
///
/// Mirrors `org.apache.pekko.testkit.TestFSMRef`.
pub struct TestFsmRef<S, D> {
  actor_ref: ActorRef,
  handle: FsmHandle<S, D>,
  name: String,
  supervisor: ActorRef,
  stop_driver: Arc<AtomicBool>,
  system: WeakActorSystem,
  dead_letters: ActorRef,
  tick_duration: Duration,
  _machine: PhantomData<(S, D)>,
}
