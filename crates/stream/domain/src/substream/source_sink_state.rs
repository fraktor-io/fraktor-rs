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

//! Demand and cancellation of `Sink.source` (`SourceSink.scala:57-117`).

use super::SourceSinkPull;

/// Remembers whether the source of `Sink.source` has been pulled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSinkState {
  pulled: bool,
}

impl SourceSinkState {
  /// Describes a source that nobody has pulled.
  #[must_use]
  pub const fn new() -> Self {
    Self { pulled: false }
  }

  /// Counts a pull of the source (`subHandler().onPull`, then `onPull`).
  #[must_use]
  pub const fn pull(self) -> (Self, SourceSinkPull) {
    let pull = if self.pulled { SourceSinkPull::Later } else { SourceSinkPull::First };
    (Self { pulled: true }, pull)
  }

  /// Returns whether a receiver that leaves cancels the stage. It does unless the upstream is gone
  /// (`onDownstreamFinish`).
  #[must_use]
  pub const fn cancels_upstream(upstream_closed: bool) -> bool {
    !upstream_closed
  }
}

impl Default for SourceSinkState {
  fn default() -> Self {
    Self::new()
  }
}
