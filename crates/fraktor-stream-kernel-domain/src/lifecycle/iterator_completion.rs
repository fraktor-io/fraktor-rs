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

//! Completion of a demand-driven iterator after a successful push.

/// Whether the remaining upper bound proves that the iterator is exhausted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IteratorCompletion {
  /// No element can follow the one just pushed.
  Complete,
  /// Determining whether another element exists requires downstream demand.
  AwaitDemand,
}

impl IteratorCompletion {
  /// A zero lower bound alone cannot rule out more elements.
  #[must_use]
  pub const fn after_push(upper_bound: Option<usize>) -> Self {
    match upper_bound {
      | Some(0) => Self::Complete,
      | Some(_) | None => Self::AwaitDemand,
    }
  }
}
