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

//! An identifier generator that hashes its own counter.

use std::sync::Mutex;

use fraktor_actor_domain::dns::EnhancedDoubleHash;
use fraktor_actor_port::id::{IdGenerationError, IdGenerator};

#[cfg(test)]
#[path = "enhanced_double_hash_generator_test.rs"]
mod tests;

/// Produces DNS message identifiers by enhanced double hashing.
///
/// Mirrors `IdGenerator.EnhancedDoubleHashGenerator`, which takes its two numbers from a random generator.
/// The identifiers follow from the two seeds alone, so give the same seeds only to repeat a sequence.
/// [`RandomIdGenerator`](super::RandomIdGenerator) seeds one from the operating system's entropy.
#[derive(Debug)]
pub(crate) struct EnhancedDoubleHashGenerator {
  state: Mutex<EnhancedDoubleHash>,
}

impl EnhancedDoubleHashGenerator {
  /// Creates a generator from its two seeds.
  pub(crate) const fn new(index: i64, increment: i64) -> Self {
    Self { state: Mutex::new(EnhancedDoubleHash::new(index, increment)) }
  }
}

impl IdGenerator for EnhancedDoubleHashGenerator {
  fn next_id(&self) -> Result<i16, IdGenerationError> {
    let mut state = self.state.lock().map_err(|_| IdGenerationError::StateUnavailable)?;
    let id = state.id();
    *state = state.next();
    Ok(id)
  }
}
