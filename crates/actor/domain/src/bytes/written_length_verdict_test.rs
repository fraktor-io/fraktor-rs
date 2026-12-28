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

//! Lengths up to the largest `i32`, and past it.

use super::WrittenLengthVerdict::{self, Fits, Overflow};

#[test]
fn a_length_up_to_the_largest_i32_fits() {
  for length in [0, 1, i32::MAX - 1, i32::MAX] {
    let given = usize::try_from(length).expect("a length that is not negative");
    assert_eq!(WrittenLengthVerdict::decide(given), Fits(length));
  }
}

#[test]
fn a_larger_length_overflows() {
  let largest = usize::try_from(i32::MAX).expect("a length that is not negative");
  for length in [largest + 1, usize::MAX] {
    assert_eq!(WrittenLengthVerdict::decide(length), Overflow, "{length}");
  }
}
