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

//! Unit tests for [`Timeout`](super::Timeout).

use core::time::Duration;

use super::Timeout;

#[test]
fn returns_the_wrapped_duration() {
  let timeout = Timeout::new(Duration::from_secs(5));

  assert_eq!(timeout.duration(), Duration::from_secs(5));
}

#[test]
fn compares_by_value() {
  let five_seconds = Timeout::new(Duration::from_secs(5));
  let also_five_seconds = Timeout::new(Duration::from_secs(5));
  let three_seconds = Timeout::new(Duration::from_secs(3));

  assert_eq!(five_seconds, also_five_seconds);
  assert_ne!(five_seconds, three_seconds);
}
