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

//! Unit tests for the settings of a thread pool.

use std::time::Duration;

use super::ThreadPoolConfig;

#[test]
fn a_thread_ends_after_sixty_idle_seconds_by_default() {
  let config = ThreadPoolConfig::new(3);

  assert_eq!((config.core(), config.keep_alive_time()), (3, Duration::from_secs(60)));
  assert!(config.allows_core_timeout());
}

#[test]
fn the_one_thread_of_a_pinned_dispatcher_does_not_time_out() {
  let config = ThreadPoolConfig::pinned();

  assert_eq!(config.core(), 1);
  assert!(!config.allows_core_timeout());
}
