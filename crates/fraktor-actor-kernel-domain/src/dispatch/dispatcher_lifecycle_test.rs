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

use super::{DispatcherLifecycle, LifecycleStep, ShutdownSchedule};

fn running() -> DispatcherLifecycle {
  let mut lifecycle = DispatcherLifecycle::new();
  lifecycle.attach();
  assert_eq!(lifecycle.ensure_executor(), LifecycleStep::CreateExecutor);
  lifecycle
}

#[test]
fn the_last_inhabitant_leaving_schedules_a_shutdown() {
  let mut lifecycle = running();
  assert_eq!(lifecycle.detach(), LifecycleStep::ScheduleShutdown);
  assert_eq!(lifecycle.schedule(), ShutdownSchedule::Scheduled);
  assert_eq!(lifecycle.shutdown_timer_fired(), LifecycleStep::ShutdownExecutor);
  assert_eq!(lifecycle.schedule(), ShutdownSchedule::Unscheduled);
  assert!(!lifecycle.is_live());
}

#[test]
fn an_inhabitant_that_comes_back_keeps_the_executor() {
  let mut lifecycle = running();
  assert_eq!(lifecycle.detach(), LifecycleStep::ScheduleShutdown);
  lifecycle.attach();
  assert_eq!(lifecycle.shutdown_timer_fired(), LifecycleStep::Nothing);
  assert!(lifecycle.is_live());
  assert_eq!(lifecycle.schedule(), ShutdownSchedule::Unscheduled);
}

#[test]
fn leaving_again_while_scheduled_reschedules_once() {
  let mut lifecycle = running();
  assert_eq!(lifecycle.detach(), LifecycleStep::ScheduleShutdown);
  lifecycle.attach();
  assert_eq!(lifecycle.detach(), LifecycleStep::Nothing);
  assert_eq!(lifecycle.schedule(), ShutdownSchedule::Rescheduled);
  assert_eq!(lifecycle.detach(), LifecycleStep::Nothing, "a detach with no inhabitant changes nothing");
  assert_eq!(lifecycle.shutdown_timer_fired(), LifecycleStep::ScheduleShutdown);
  assert_eq!(lifecycle.schedule(), ShutdownSchedule::Scheduled);
  assert_eq!(lifecycle.shutdown_timer_fired(), LifecycleStep::ShutdownExecutor);
}

#[test]
fn a_refused_timer_shuts_an_idle_executor_down_at_once() {
  let mut lifecycle = running();
  assert_eq!(lifecycle.detach(), LifecycleStep::ScheduleShutdown);
  assert_eq!(lifecycle.schedule_refused(), LifecycleStep::ShutdownExecutor);
  assert_eq!(lifecycle.schedule(), ShutdownSchedule::Unscheduled);
}

#[test]
fn a_refused_timer_keeps_a_busy_executor() {
  let mut lifecycle = running();
  lifecycle.attach();
  assert_eq!(lifecycle.schedule_refused(), LifecycleStep::Nothing);
  assert!(lifecycle.is_live());
}

#[test]
fn work_after_a_shutdown_makes_the_executor_again() {
  let mut lifecycle = running();
  lifecycle.detach();
  lifecycle.shutdown_timer_fired();
  assert_eq!(lifecycle.ensure_executor(), LifecycleStep::Nothing, "no inhabitant, no executor");
  lifecycle.attach();
  assert_eq!(lifecycle.ensure_executor(), LifecycleStep::CreateExecutor);
  assert_eq!(lifecycle.ensure_executor(), LifecycleStep::Nothing, "made once");
}

#[test]
fn termination_shuts_down_whatever_the_inhabitants() {
  let mut lifecycle = running();
  assert_eq!(lifecycle.terminate(), LifecycleStep::ShutdownExecutor);
  assert_eq!(lifecycle.terminate(), LifecycleStep::Nothing);
  assert_eq!(lifecycle.inhabitants(), 1);
  assert_eq!(lifecycle.ensure_executor(), LifecycleStep::CreateExecutor);
}
