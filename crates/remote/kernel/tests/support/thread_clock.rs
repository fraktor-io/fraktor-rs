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

use std::cell::Cell;

use fraktor_remote_port::RemoteClockPort;

thread_local! {
  static NOW: Cell<u64> = const { Cell::new(0) };
}

/// A clock with one time for each thread. A copy of its owner follows the thread that uses the copy.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ThreadClock;

impl ThreadClock {
  pub(crate) fn now() -> u64 {
    NOW.get()
  }

  pub(crate) fn set(nanos: u64) {
    NOW.set(nanos);
  }
}

impl RemoteClockPort for ThreadClock {
  fn now_nanos(&self) -> u64 {
    Self::now()
  }
}
