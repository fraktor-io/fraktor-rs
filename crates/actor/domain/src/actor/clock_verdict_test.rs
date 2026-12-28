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

use super::ClockVerdict::{self, Accept, Refuse};

#[test]
fn a_system_is_refused_only_without_any_clock() {
  let cases = [
    ((false, false, false), Refuse),
    ((false, false, true), Accept),
    ((false, true, false), Accept),
    ((false, true, true), Accept),
    ((true, false, false), Accept),
    ((true, false, true), Accept),
    ((true, true, false), Accept),
    ((true, true, true), Accept),
  ];
  for ((boundary, clock, scheduler), expected) in cases {
    let verdict = ClockVerdict::decide(boundary, clock, scheduler);
    assert_eq!(verdict, expected, "boundary: {boundary}, ClockSetup: {clock}, SchedulerSetup: {scheduler}");
  }
}
