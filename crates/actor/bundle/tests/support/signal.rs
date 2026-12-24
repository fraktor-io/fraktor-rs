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

//! A signal from one thread to another.

use std::sync::{Condvar, Mutex};
use std::time::Duration;

use fraktor_testkit::test_kit_extension::TestTimeFactor;

const LIMIT: Duration = Duration::from_secs(5);

/// What one thread tells another once.
#[derive(Default)]
pub(crate) struct Signal {
  given: Mutex<bool>,
  changed: Condvar,
}

impl Signal {
  pub(crate) fn give(&self) {
    *self.given.lock().expect("lock the signal") = true;
    self.changed.notify_all();
  }

  /// Waits for the signal, and returns whether it came in time.
  pub(crate) fn comes(&self) -> bool {
    let given = self.given.lock().expect("lock the signal");
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    *self.changed.wait_timeout_while(given, limit, |given| !*given).expect("wait for the signal").0
  }
}
