// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

mod setup_stage_mbt_test;

use alloc::boxed::Box;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::{io, panic, sync::Barrier, thread};

use crate::shutdown_hooks::setup_stage::SetupStage;

#[test]
fn failed_registration_stays_pending_and_reports_its_error() {
  let stage = SetupStage::new();
  let error = stage.ensure_registered(|| Err(io::Error::other("rejected"))).expect_err("failure is returned");
  assert_eq!(error.to_string(), "rejected");
  let mut retried = false;
  stage
    .ensure_registered(|| {
      retried = true;
      Ok(())
    })
    .expect("retry succeeds");
  assert!(retried, "a failed stage stays pending and is registered by the next call");
}

#[test]
fn concurrent_callers_register_a_stage_once() {
  let stage = SetupStage::new();
  let attempts = AtomicUsize::new(0);
  let barrier = Barrier::new(8);
  thread::scope(|scope| {
    for _ in 0..8 {
      scope.spawn(|| {
        barrier.wait();
        let result = stage.ensure_registered(|| {
          attempts.fetch_add(1, Ordering::AcqRel);
          Ok(())
        });
        if let Err(error) = result {
          assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "only a racing caller sees an error");
        }
      });
    }
  });
  stage.ensure_registered(|| panic!("a registered stage is not registered again")).expect("already registered");
  assert_eq!(attempts.load(Ordering::Acquire), 1);
}

#[test]
fn unwound_registration_returns_the_stage_to_pending() {
  let stage = SetupStage::new();
  let unwound = panic::catch_unwind(|| stage.ensure_registered(|| panic::resume_unwind(Box::new("unwound"))));
  assert!(unwound.is_err(), "the unwind reaches the caller");
  let mut retried = false;
  stage
    .ensure_registered(|| {
      retried = true;
      Ok(())
    })
    .expect("retry succeeds");
  assert!(retried, "an unwound registration leaves the stage pending");
}
