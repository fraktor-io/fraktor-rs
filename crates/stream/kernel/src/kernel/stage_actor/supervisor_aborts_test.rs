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

use alloc::boxed::Box;

use portable_atomic::{AtomicBool, Ordering};

use super::{AbortHook, SupervisorAborts};
use crate::kernel::{
  materializer::RetainedRegistry,
  stage_actor::StreamSupervisorActor,
  sync::{Arc, LockCell},
};

fn counting(count: &Arc<LockCell<u32>>) -> AbortHook {
  let count = count.clone();
  Box::new(move || count.with(|value| *value += 1))
}

fn run(hooks: impl IntoIterator<Item = AbortHook>) {
  for hook in hooks {
    hook();
  }
}

#[test]
fn the_stop_takes_each_held_hook_once() {
  let count = Arc::new(LockCell::new(0));
  let mut aborts = SupervisorAborts::new();
  assert!(aborts.hold(counting(&count)).is_ok());
  assert!(aborts.hold(counting(&count)).is_ok());

  run(aborts.take_all());
  run(aborts.take_all());

  assert_eq!(count.with(|value| *value), 2);
}

#[test]
fn a_hook_offered_after_the_stop_comes_back_to_run_at_once() {
  let count = Arc::new(LockCell::new(0));
  let mut aborts = SupervisorAborts::new();
  run(aborts.take_all());

  let Err(hook) = aborts.hold(counting(&count)) else { panic!("the stopped supervisor must not hold the hook") };
  hook();
  run(aborts.take_all());

  assert_eq!(count.with(|value| *value), 1);
}

#[test]
fn a_released_hook_does_not_run_on_the_stop() {
  let count = Arc::new(LockCell::new(0));
  let mut aborts = SupervisorAborts::new();
  let Ok(released) = aborts.hold(counting(&count)) else { panic!("the running supervisor holds the hook") };
  assert!(aborts.hold(counting(&count)).is_ok());

  assert!(aborts.release(released).is_some());
  assert!(aborts.release(released).is_none());
  run(aborts.take_all());

  assert_eq!(count.with(|value| *value), 1);
}

#[test]
fn a_restarted_supervisor_holds_hooks_again() {
  let count = Arc::new(LockCell::new(0));
  let mut aborts = SupervisorAborts::new();
  run(aborts.take_all());
  aborts.reopen();

  assert!(aborts.hold(counting(&count)).is_ok());
  assert_eq!(count.with(|value| *value), 0);
  run(aborts.take_all());

  assert_eq!(count.with(|value| *value), 1);
}

/// The end of the supervisor reaches every stage, also behind a hook that panics (#3909).
#[test]
fn a_hook_that_panics_keeps_no_later_hook_from_running() {
  let count = Arc::new(LockCell::new(0));
  let aborts = LockCell::new(SupervisorAborts::new());
  let failing: AbortHook = Box::new(|| panic!("the abort of a stage"));
  for hook in [failing, counting(&count)] {
    assert!(aborts.with(|aborts| aborts.hold(hook)).is_ok());
  }
  let have_shut_down = AtomicBool::new(false);

  StreamSupervisorActor::shutdown_state(&aborts, &have_shut_down, &RetainedRegistry::new());

  assert!(have_shut_down.load(Ordering::Acquire));
  assert_eq!(count.with(|value| *value), 1);
}
