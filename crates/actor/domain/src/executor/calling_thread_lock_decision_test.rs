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

//! Unit tests for [`CallingThreadLockDecision`](super::CallingThreadLockDecision).

use crate::executor::CallingThreadLockDecision;

#[test]
fn same_thread_reentry_always_enqueues_only() {
  for is_free in [false, true] {
    for has_work in [false, true] {
      assert!(CallingThreadLockDecision::decide(true, is_free, has_work) == CallingThreadLockDecision::EnqueueOnly);
    }
  }
}

#[test]
fn non_reentrant_cases_cover_done_acquire_and_wait() {
  assert!(CallingThreadLockDecision::decide(false, true, false) == CallingThreadLockDecision::Done);
  assert!(CallingThreadLockDecision::decide(false, false, false) == CallingThreadLockDecision::Done);
  assert!(CallingThreadLockDecision::decide(false, true, true) == CallingThreadLockDecision::AcquireAndProcess);
  assert!(CallingThreadLockDecision::decide(false, false, true) == CallingThreadLockDecision::WaitAndRetry);
}
