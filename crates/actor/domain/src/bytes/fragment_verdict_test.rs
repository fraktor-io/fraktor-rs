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

//! Fragments with bytes, and empty ones at each place.

use super::FragmentVerdict::{self, Keep, LeaveOut, Refuse};

#[test]
fn a_fragment_with_bytes_is_kept_at_every_place() {
  for (count, index) in [(1, 0), (2, 1), (3, 0), (i32::MAX, i32::MAX - 1)] {
    assert_eq!(FragmentVerdict::decide(count, index, 1), Keep, "{index} of {count}");
  }
}

#[test]
fn only_an_empty_first_fragment_of_three_or_more_is_refused() {
  for (count, index, expected) in
    [(1, 0, LeaveOut), (2, 0, LeaveOut), (2, 1, LeaveOut), (3, 0, Refuse), (3, 1, LeaveOut), (i32::MAX, 0, Refuse)]
  {
    assert_eq!(FragmentVerdict::decide(count, index, 0), expected, "{index} of {count}");
  }
}
