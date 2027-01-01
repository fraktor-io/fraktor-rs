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
// Copyright 2015 Ben Manes. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks that a frequency sketch of depth zero allocates no row.

// What building a frequency sketch allocates (PR #205).
//
// Not a port of a Pekko case and not counted in the ledger. The global
// allocator of the kernel's unit tests records the largest request this thread
// makes while the sketch is built.

use super::{FrequencySketch, FrequencySketchSettings};
use crate::kernel::tests::measure_allocations;

// A sketch with no rows counts nothing (I6 of the design: `frequency` is
// `i32::MAX` and `size` stays 0), so it allocates no row of counters. One row
// here would be 2^20 64-bit counters, 8 MiB.
#[test]
fn a_sketch_of_depth_zero_allocates_no_row() {
  let settings = FrequencySketchSettings { width_multiplier: 1, reset_multiplier: 10.0, depth: 0, counter_bits: 64 };
  let (sketch, counts) = measure_allocations(|| FrequencySketch::<str>::new(1 << 20, settings));
  let mut sketch = sketch.expect("valid settings");
  let largest = counts.largest;
  assert!(largest < 1 << 20, "building the sketch requested {largest} bytes at once");
  sketch.increment("a");
  assert_eq!(sketch.frequency("a"), i32::MAX);
  assert_eq!(sketch.size(), 0);
}

// The control of the test above: the same sketch with one row requests that
// row, so the measurement does see a row that is built.
#[test]
fn a_sketch_of_depth_one_allocates_its_row_at_once() {
  let settings = FrequencySketchSettings { width_multiplier: 1, reset_multiplier: 10.0, depth: 1, counter_bits: 64 };
  let (sketch, counts) = measure_allocations(|| FrequencySketch::<str>::new(1 << 20, settings));
  assert!(sketch.is_ok());
  assert_eq!(counts.largest, 8 << 20);
}
