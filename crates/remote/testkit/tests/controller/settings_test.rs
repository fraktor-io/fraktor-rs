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

use fraktor_config_kernel::Config;
use fraktor_remote_testkit::testconductor::TestConductorSettings;

#[test]
fn the_barrier_timeout_comes_from_the_configuration() {
  let config = Config::parse_str("pekko.testconductor.barrier-timeout = 5s").expect("valid text");
  let settings = TestConductorSettings::from_config(&config).expect("a duration");
  assert_eq!(settings, TestConductorSettings::new(Duration::from_secs(5)));
  assert_eq!(TestConductorSettings::default().barrier_timeout(), Duration::from_secs(30));
  let empty = Config::parse_str("").expect("valid text");
  TestConductorSettings::from_config(&empty).expect_err("the setting is missing");
}
