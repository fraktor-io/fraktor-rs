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

use super::DeadLetterShutdownPolicy;

#[test]
fn only_a_terminating_run_with_logging_off_suppresses() {
  for (log_during_shutdown, run_terminates, suppressed) in [
    (false, None, false),
    (false, Some(false), false),
    (false, Some(true), true),
    (true, None, false),
    (true, Some(false), false),
    (true, Some(true), false),
  ] {
    let verdict = DeadLetterShutdownPolicy::suppresses(log_during_shutdown, run_terminates);
    assert_eq!(verdict, suppressed, "log {log_during_shutdown}, run {run_terminates:?}");
  }
}

#[test]
fn the_listener_stops_first_only_with_logging_off() {
  assert!(DeadLetterShutdownPolicy::stops_listener_first(false));
  assert!(!DeadLetterShutdownPolicy::stops_listener_first(true));
}
