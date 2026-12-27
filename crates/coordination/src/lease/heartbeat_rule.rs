// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which heartbeat interval goes with a heartbeat timeout.

/// The shortest interval that is derived from a timeout, in nanoseconds.
const LEAST_DERIVED_INTERVAL: u128 = 5_000_000_000;

/// Returns the heartbeat interval for `timeout`, or `None` when it is not shorter than half the
/// timeout. All values are nanoseconds.
///
/// Without a `configured` interval it is a tenth of the timeout, and at least five seconds
/// (`TimeoutSettings.scala:24-29`). As in Pekko, both divisions cut off the rest.
#[must_use]
pub(super) const fn heartbeat_interval(timeout: u128, configured: Option<u128>) -> Option<u128> {
  let interval = match configured {
    | Some(interval) => interval,
    | None => {
      let tenth = timeout / 10;
      if tenth > LEAST_DERIVED_INTERVAL {
        tenth
      } else {
        LEAST_DERIVED_INTERVAL
      }
    },
  };
  if interval < timeout / 2 {
    Some(interval)
  } else {
    None
  }
}
