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

//! Reads that fit, that pass the end, and that start at an extreme offset.

use super::NumericReadVerdict::{self, OutOfBounds, Readable};

#[test]
fn a_read_that_ends_inside_or_at_the_end_is_readable() {
  for (len, offset, size) in [(8, 0, 8), (10, 2, 8), (10, 0, 2), (4, 0, 4), (usize::MAX, usize::MAX - 8, 8)] {
    assert_eq!(NumericReadVerdict::decide(len, offset, size), Readable, "{size} bytes from {offset} of {len}");
  }
}

#[test]
fn a_read_that_passes_the_end_is_out_of_bounds() {
  for (len, offset, size) in [(0, 0, 2), (1, 0, 2), (7, 0, 8), (10, 3, 8), (10, 10, 2), (usize::MAX, usize::MAX - 7, 8)]
  {
    assert_eq!(NumericReadVerdict::decide(len, offset, size), OutOfBounds, "{size} bytes from {offset} of {len}");
  }
}

#[test]
fn an_offset_whose_end_does_not_fit_in_usize_is_out_of_bounds() {
  for size in [2, 4, 8] {
    for offset in [usize::MAX, usize::MAX - 1, usize::MAX - size + 1] {
      assert_eq!(NumericReadVerdict::decide(10, offset, size), OutOfBounds, "{size} bytes from {offset}");
    }
  }
}

#[test]
fn no_bytes_are_readable_up_to_the_end_only() {
  assert_eq!(NumericReadVerdict::decide(3, 3, 0), Readable);
  assert_eq!(NumericReadVerdict::decide(3, 4, 0), OutOfBounds);
}
