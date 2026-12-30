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

//! Who gets the end of the upstream of `Sink.source` (`SourceSink.scala:99-109`).

/// Names the one that passes the end of the upstream on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceSinkEnd {
  /// The source ends as the upstream did, and the stage itself completes.
  ThroughSource,
  /// The source has already ended, so the stage alone ends as the upstream did.
  StageAlone,
}

impl SourceSinkEnd {
  /// Decides for a source that is `source_closed` when the upstream ends.
  #[must_use]
  pub const fn of_upstream(source_closed: bool) -> Self {
    if source_closed {
      Self::StageAlone
    } else {
      Self::ThroughSource
    }
  }
}
