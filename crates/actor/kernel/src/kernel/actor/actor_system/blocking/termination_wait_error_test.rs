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

//! Unit tests for the blocking wait on a termination future.

use crate::kernel::tests::dilated;
use alloc::string::ToString;
use core::error::Error;
use core::time::Duration;
use std::sync::Arc;

use crate::kernel::actor::actor_system::termination::TerminationFailure;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::tests::ChannelBoundary;

use super::TerminationWaitError;

#[test]
fn wait_limit_reports_its_reason() {
  assert_eq!(
    TerminationWaitError::WaitTimedOut.to_string(),
    "the actor system did not terminate within the wait limit"
  );
}

#[test]
fn wait_times_out_while_the_system_still_runs() {
  let mut system =
    ActorSystem::with_setup("TerminationWaitUnitSpec", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let future = system.when_terminated();

  assert_eq!(future.try_await_result(dilated(Duration::from_millis(10))), Err(TerminationWaitError::WaitTimedOut));
  assert!(!future.is_completed());

  let terminated =
    system.terminate_and_run().result().expect("terminate completes the future").expect("no report failed");
  assert!(terminated.existence_confirmed());
  assert_eq!(future.try_await_result(dilated(Duration::from_millis(10))), Ok(terminated));
}

#[test]
fn a_failed_end_reports_its_reason_and_keeps_what_was_raised_as_its_source() {
  let failure = TerminationFailure::new(ActorError::message("handler"));
  let error = TerminationWaitError::Failed(failure.clone());
  assert_eq!(error.to_string(), "the actor system terminated with a failure");
  assert_eq!(error.source().map(ToString::to_string).as_deref(), Some("handler"));
  assert_eq!(error, TerminationWaitError::Failed(failure));
  assert!(TerminationWaitError::WaitTimedOut.source().is_none());
}
