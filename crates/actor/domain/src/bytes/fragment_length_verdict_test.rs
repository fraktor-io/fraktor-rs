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

//! Lengths that fit, that pass the end, and that are negative.

use super::FragmentLengthVerdict::{self, Complete, EndOfStream, Negative};

#[test]
fn a_length_that_the_input_holds_is_complete() {
  for (length, remaining) in [(0, 0), (0, 9), (2, 2), (2, 3), (1, usize::MAX)] {
    let expected = Complete(usize::try_from(length).expect("a length that is not negative"));
    assert_eq!(FragmentLengthVerdict::decide(length, remaining), expected, "{length} of {remaining} bytes");
  }
}

#[test]
fn a_length_past_the_end_is_an_end_of_stream() {
  for (length, remaining) in [(1, 0), (3, 2), (i32::MAX, 2)] {
    assert_eq!(FragmentLengthVerdict::decide(length, remaining), EndOfStream, "{length} of {remaining} bytes");
  }
}

#[test]
fn a_negative_length_is_negative_however_many_bytes_there_are() {
  for length in [-1, i32::MIN] {
    for remaining in [0, 4, usize::MAX] {
      assert_eq!(FragmentLengthVerdict::decide(length, remaining), Negative, "{length} of {remaining} bytes");
    }
  }
}
