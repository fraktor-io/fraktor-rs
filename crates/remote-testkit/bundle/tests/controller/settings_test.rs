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

//! `pekko.testconductor` (`reference.conf` of `multi-node-testkit`, `Extension.scala`).

use std::time::Duration;

use fraktor_remote_testkit::testconductor::TestConductorSettings;

#[test]
fn barriers_wait_30_seconds_unless_told_otherwise() {
  let five_seconds = Duration::from_secs(5);
  assert_eq!(TestConductorSettings::new(five_seconds).barrier_timeout(), five_seconds);
  assert_eq!(TestConductorSettings::default(), TestConductorSettings::new(Duration::from_secs(30)));
}
