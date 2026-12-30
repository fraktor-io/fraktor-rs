// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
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

//! The numbers of the enhanced double hash.
//!
//! The expected ids are those that `IdGenerator.EnhancedDoubleHashGenerator` of the published
//! `pekko-actor` 2.0.0 drew from the same two seeds.

use super::EnhancedDoubleHash;

fn assert_ids<const N: usize>(index: i64, increment: i64, expected: [i16; N]) {
  let mut state = EnhancedDoubleHash::new(index, increment);
  let drawn = expected.map(|_| {
    let id = state.id();
    state = state.next();
    id
  });
  assert_eq!(drawn, expected, "the ids of the seeds {index} and {increment}");
}

#[test]
fn small_seeds_give_the_ids_of_pekko() {
  assert_ids(0, 0, [0, 0, 1, 4, 10, 20, 35, 56]);
  assert_ids(1, 0, [1, 1, 2, 5, 11, 21, 36, 57]);
  assert_ids(1, 2, [1, -1, -2, -1, 3, 11, 24, 43, 69, 103, 146, 199]);
  assert_ids(-1, -1, [-1, 0, 2, 6, 13, 24, 40, 62]);
}

#[test]
fn seeds_whose_sums_wrap_around_give_the_ids_of_pekko() {
  assert_ids(i64::MIN, 1, [0, -1, -1, 1, 6, 15, 29, 49]);
  assert_ids(i64::MAX, i64::MIN, [-1, -1, 0, 3, 9, 19, 34, 55]);
  assert_ids(i64::MIN, i64::MAX, [0, 1, 3, 7, 14, 25, 41, 63]);
}

#[test]
fn large_seeds_give_the_ids_of_pekko() {
  assert_ids(
    0x0123_4567_89AB_CDEF,
    -0x0123_4567_89AB_CDF0,
    [-12817, -25633, 27088, 14275, 1465, -11341, -24142, 28599, 15811, 3031, -9740, -22501],
  );
}
