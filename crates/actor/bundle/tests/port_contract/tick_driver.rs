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

//! The contract of a driver that moves a wheel through `SchedulerTick`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::RevolverSchedulerDriver;
#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::TokioTickDriver;
use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick, TickOutcome};
#[cfg(feature = "tokio")]
use tokio::runtime::{Builder, Runtime};

/// A wheel that reports the scripted outcomes in turn and a short sleep once
/// they run out. It counts the steps it is asked for and its closes, and
/// reports that it stopped once closed.
struct ScriptedWheel {
  outcomes: Mutex<VecDeque<TickOutcome>>,
  steps: AtomicUsize,
  closes: AtomicUsize,
}

impl ScriptedWheel {
  fn new(outcomes: impl IntoIterator<Item = TickOutcome>) -> Arc<Self> {
    Arc::new(Self {
      outcomes: Mutex::new(outcomes.into_iter().collect()),
      steps: AtomicUsize::new(0),
      closes: AtomicUsize::new(0),
    })
  }

  fn steps(&self) -> usize {
    self.steps.load(Ordering::SeqCst)
  }
}

impl SchedulerTick for ScriptedWheel {
  fn next_tick(&self) -> TickOutcome {
    self.steps.fetch_add(1, Ordering::SeqCst);
    if self.is_closed() {
      return TickOutcome::Stopped;
    }
    self.outcomes.lock().unwrap().pop_front().unwrap_or(TickOutcome::Sleep(Duration::from_millis(5)))
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closes.load(Ordering::SeqCst) > 0
  }
}

/// What the contract needs of a driver: starting it on a wheel, and closing it.
trait TickDriver {
  fn start(wheel: Arc<ScriptedWheel>) -> Self;
  fn close(&self);
}

impl TickDriver for RevolverSchedulerDriver {
  fn start(wheel: Arc<ScriptedWheel>) -> Self {
    RevolverSchedulerDriver::start(wheel)
  }

  fn close(&self) {
    RevolverSchedulerDriver::close(self);
  }
}

/// The tokio driver with the runtime its task runs on. The fields drop in
/// order, so the driver is dropped before the runtime.
#[cfg(feature = "tokio")]
struct TokioDriverOnRuntime {
  driver: TokioTickDriver,
  runtime: Runtime,
}

#[cfg(feature = "tokio")]
impl TickDriver for TokioDriverOnRuntime {
  fn start(wheel: Arc<ScriptedWheel>) -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("the runtime builds");
    let driver = TokioTickDriver::start(runtime.handle(), wheel);
    Self { driver, runtime }
  }

  fn close(&self) {
    self.runtime.block_on(self.driver.shutdown()).expect("the driver joins");
  }
}

fn wait_for(what: &str, condition: impl Fn() -> bool) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while !condition() {
    assert!(Instant::now() < deadline, "{what} within 5 seconds");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
}

fn the_driver_steps_the_wheel_past_a_sleep_and_closes_it_once_or_more<D: TickDriver>() {
  let wheel =
    ScriptedWheel::new([TickOutcome::Sleep(Duration::from_millis(1)), TickOutcome::Advanced, TickOutcome::Advanced]);
  let driver = D::start(Arc::clone(&wheel));

  wait_for("the driver steps the wheel past its sleep", || wheel.steps() >= 4);
  driver.close();
  driver.close();
  assert!(wheel.is_closed());
}

fn dropping_the_driver_closes_the_wheel_once<D: TickDriver>() {
  let wheel = ScriptedWheel::new([]);

  drop(D::start(Arc::clone(&wheel)));
  assert_eq!(wheel.closes.load(Ordering::SeqCst), 1);
}

fn the_driver_steps_a_closed_wheel_no_more<D: TickDriver>() {
  let wheel = ScriptedWheel::new([]);
  let driver = D::start(Arc::clone(&wheel));

  wait_for("the driver steps the wheel", || wheel.steps() >= 1);
  driver.close();
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  let steps = wheel.steps();
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
  assert_eq!(wheel.steps(), steps, "the driver stepped the wheel after it closed");
}

mod adaptor_std {
  use super::*;

  #[test]
  fn the_driver_steps_the_wheel_past_a_sleep_and_closes_it_once_or_more() {
    super::the_driver_steps_the_wheel_past_a_sleep_and_closes_it_once_or_more::<RevolverSchedulerDriver>();
  }

  #[test]
  fn dropping_the_driver_closes_the_wheel_once() {
    super::dropping_the_driver_closes_the_wheel_once::<RevolverSchedulerDriver>();
  }

  #[test]
  fn the_driver_steps_a_closed_wheel_no_more() {
    super::the_driver_steps_a_closed_wheel_no_more::<RevolverSchedulerDriver>();
  }
}

#[cfg(feature = "tokio")]
mod adaptor_tokio {
  use super::*;

  #[test]
  fn the_driver_steps_the_wheel_past_a_sleep_and_closes_it_once_or_more() {
    super::the_driver_steps_the_wheel_past_a_sleep_and_closes_it_once_or_more::<TokioDriverOnRuntime>();
  }

  #[test]
  fn dropping_the_driver_closes_the_wheel_once() {
    super::dropping_the_driver_closes_the_wheel_once::<TokioDriverOnRuntime>();
  }

  #[test]
  fn the_driver_steps_a_closed_wheel_no_more() {
    super::the_driver_steps_a_closed_wheel_no_more::<TokioDriverOnRuntime>();
  }
}
