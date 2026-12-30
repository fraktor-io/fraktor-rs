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

//! The shared state of the enhanced double hash generator.
//!
//! The expected ids are those that `IdGenerator.EnhancedDoubleHashGenerator` of the published
//! `pekko-actor` 2.0.0 drew from the same two seeds.

use alloc::vec::Vec;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread;

use fraktor_actor_port::id::{IdGenerationError, IdGenerator};

use super::EnhancedDoubleHashGenerator;

fn draw(generator: &EnhancedDoubleHashGenerator, count: usize) -> Vec<i16> {
  (0..count).map(|_| generator.next_id().expect("the state is available")).collect()
}

#[test]
fn fixed_seeds_give_the_ids_of_pekko() {
  assert_eq!(draw(&EnhancedDoubleHashGenerator::new(1, 2), 12), [1, -1, -2, -1, 3, 11, 24, 43, 69, 103, 146, 199]);
  assert_eq!(draw(&EnhancedDoubleHashGenerator::new(i64::MIN, 1), 8), [0, -1, -1, 1, 6, 15, 29, 49]);
  assert_eq!(draw(&EnhancedDoubleHashGenerator::new(i64::MIN, i64::MAX), 8), [0, 1, 3, 7, 14, 25, 41, 63]);
}

// Threads share one sequence: together they draw what one thread draws.
#[test]
fn threads_draw_one_sequence_together() {
  let expected = {
    let mut ids = draw(&EnhancedDoubleHashGenerator::new(3, 5), 4000);
    ids.sort_unstable();
    ids
  };
  let generator = EnhancedDoubleHashGenerator::new(3, 5);
  let mut ids = thread::scope(|scope| {
    let workers = [(); 4].map(|()| scope.spawn(|| draw(&generator, 1000)));
    workers.into_iter().flat_map(|worker| worker.join().expect("the worker draws")).collect::<Vec<_>>()
  });
  ids.sort_unstable();
  assert_eq!(ids, expected);
}

#[test]
fn a_poisoned_state_is_not_an_entropy_failure() {
  let generator = EnhancedDoubleHashGenerator::new(1, 2);
  let caught = catch_unwind(AssertUnwindSafe(|| {
    let _state = generator.state.lock().expect("the first lock");
    panic!("a thread that holds the state");
  }));
  assert!(caught.is_err());
  assert_eq!(generator.next_id(), Err(IdGenerationError::StateUnavailable));
}
