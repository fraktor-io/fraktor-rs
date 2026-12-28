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

use super::{EffectorLifecycle, StashOverflowStrategy};

#[test]
fn only_the_failing_general_strategy_stops_the_actor() {
  assert!(StashOverflowStrategy::Fail.stops_actor());
  assert!(!StashOverflowStrategy::Discard.stops_actor());
  assert!(!StashOverflowStrategy::Reply.stops_actor());
}

#[test]
fn teardown_failures_are_caught_until_running_and_the_verdict_survives_the_end() {
  use EffectorLifecycle::{
    HandlingCommands, PersistingEvents, ReplayingEvents, ReplayingSnapshot, RequestingRecoveryPermit, Stopped,
    StoringSnapshot,
  };
  // (phase, recovering, running, busy, reached running)
  let cases = [
    (RequestingRecoveryPermit, true, false, true, false),
    (ReplayingSnapshot, true, false, true, false),
    (ReplayingEvents, true, false, true, false),
    (HandlingCommands, false, true, false, true),
    (PersistingEvents, false, true, true, true),
    (StoringSnapshot, false, true, true, true),
    (Stopped { reached_running: false }, false, false, false, false),
    (Stopped { reached_running: true }, false, false, false, true),
  ];
  for (phase, recovering, running, busy, reached_running) in cases {
    assert_eq!(phase.is_recovering(), recovering, "{phase:?}");
    assert_eq!(phase.is_running(), running, "{phase:?}");
    assert_eq!(phase.is_busy(), busy, "{phase:?}");
    assert_eq!(phase.has_reached_running(), reached_running, "{phase:?}");
    assert_eq!(phase.catches_teardown_failure(), !reached_running, "{phase:?}");
    assert_eq!(phase.ended(), Stopped { reached_running }, "{phase:?}");
    assert_eq!(phase.ended().ended(), phase.ended(), "{phase:?}");
  }
}
