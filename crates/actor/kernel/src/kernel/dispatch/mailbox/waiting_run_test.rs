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

use super::*;

impl WaitingRun {
  /// Returns how many numbers have been drawn, and whether the run of the last
  /// one waits here.
  pub(crate) fn last(&self) -> (u64, bool) {
    let word = WaitingRunWord::from_raw(self.0.load(Ordering::SeqCst));
    (word.raw() / WaitingRunWord::NUMBER_UNIT, word.is_waiting())
  }

  /// Returns the number of the last run that drew one.
  pub(crate) fn last_number(&self) -> RunNumber {
    WaitingRunWord::from_raw(self.0.load(Ordering::SeqCst)).number()
  }
}
