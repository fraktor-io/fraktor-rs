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

use super::TailChoppingStep;
use crate::routing::TailChoppingSchedule;

#[test]
fn exhaustion_leaves_the_request_open_for_the_first_reply() {
  let mut schedule = TailChoppingSchedule::new(1);
  assert_eq!(schedule.next_candidate(), TailChoppingStep::SendTo(0));
  assert_eq!(schedule.next_candidate(), TailChoppingStep::Exhausted);
  assert_eq!(schedule.next_candidate(), TailChoppingStep::Exhausted);

  assert!(schedule.complete());
  assert_eq!(schedule.next_candidate(), TailChoppingStep::AlreadyCompleted);
}
