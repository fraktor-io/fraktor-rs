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

//! The drain of accepted plaintext behind a cancelled plaintext output
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:429-434`,
//! `io_tls_impl.qnt` `draining`).

/// What decides whether accepted plaintext is still wrapped before the outbound side closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsDrainState {
  /// The plaintext output has cancelled.
  pub output_cancelled: bool,
  /// The closing mode ignores that cancel, so the outbound side stays open anyway.
  pub cancel_ignored: bool,
  /// The first handshake has finished.
  pub session_established: bool,
  /// Accepted plaintext waits to be wrapped.
  pub plaintext_waits: bool,
}

impl TlsDrainState {
  /// Returns `true` while neither the end of the transport input nor the `close_notify` of the peer may
  /// cut off the wraps (`drainingAcceptedUserInput`).
  #[must_use]
  pub const fn drains_accepted(self) -> bool {
    self.output_cancelled && !self.cancel_ignored && self.session_established && self.plaintext_waits
  }
}
