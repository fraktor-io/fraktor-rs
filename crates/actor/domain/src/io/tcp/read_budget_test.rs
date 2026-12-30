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

//! Unit tests for [`ReadBudget`](super::ReadBudget).

use crate::io::tcp::{ReadBudget, ReadStep};

#[test]
fn a_turn_goes_on_while_the_buffer_is_full() {
  let mut budget = ReadBudget::new(false, 4, u32::MAX);
  assert_eq!((budget.space(), budget.read(4)), (Some(4), ReadStep::Again));
  assert_eq!((budget.space(), budget.read(3)), (Some(4), ReadStep::Wait));
}

#[test]
fn a_turn_ends_with_its_limit() {
  let mut budget = ReadBudget::new(false, 4, 6);
  assert_eq!(budget.read(4), ReadStep::Again);
  assert_eq!((budget.space(), budget.read(2)), (Some(2), ReadStep::Again));
  assert_eq!(budget.space(), None);
}

#[test]
fn a_limit_of_zero_reads_nothing() {
  assert_eq!(ReadBudget::new(false, 4, 0).space(), None);
}

#[test]
fn a_turn_in_pull_mode_has_one_part() {
  for (bytes, step) in [(4, ReadStep::Stop), (3, ReadStep::Stop), (0, ReadStep::Wait)] {
    assert_eq!(ReadBudget::new(true, 4, u32::MAX).read(bytes), step, "{bytes} bytes");
  }
}
