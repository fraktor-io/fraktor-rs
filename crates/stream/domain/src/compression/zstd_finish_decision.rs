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

//! What the zstd decoder does when the upstream finishes
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdDecompressor.scala:110-139`,
//! `io_zstd_decompression.qnt` `zstdFinishDecision` and `zstdOutputPending`).

/// The zstd decoder's reaction to the end of its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZstdFinishDecision {
  /// Nothing is left to decompress and the frame is complete: the stage completes.
  Complete,
  /// Nothing is left to decompress but a frame is open: `Truncated zstd stream`.
  Truncated,
  /// Input or held output is left and the output is pulled: decompress now.
  Decompress,
  /// Input or held output is left: decompress on the next pull.
  Wait,
}

impl ZstdFinishDecision {
  /// Decides on upstream completion; `has_input` and `output_pending` say what is left,
  /// `frame_complete` whether the last call ended a frame and `out_available` whether the output
  /// is pulled.
  #[must_use]
  pub const fn on_upstream_finish(
    has_input: bool,
    output_pending: bool,
    frame_complete: bool,
    out_available: bool,
  ) -> Self {
    if !has_input && !output_pending {
      Self::finish(frame_complete)
    } else if out_available {
      Self::Decompress
    } else {
      Self::Wait
    }
  }

  /// Ends the stream after the last frame call (`finish`).
  #[must_use]
  pub const fn finish(frame_complete: bool) -> Self {
    if frame_complete {
      Self::Complete
    } else {
      Self::Truncated
    }
  }

  /// Returns `true` when zstd may still hold decompressed bytes: the frame is open and the last
  /// call filled the output buffer.
  #[must_use]
  pub const fn output_pending(frame_complete: bool, output_full: bool) -> bool {
    !frame_complete && output_full
  }
}
