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

//! What the flush of the outbound side does next
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:205`, `223`,
//! `312-316`, `io_tls_impl.qnt` `flushNeedsWrap` and `flushCloseNotify`).

/// The next step of a TLS stage that flushes its outbound side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsFlushStep {
  /// Nothing more can be sent: the stage completes.
  Complete,
  /// The engine has bytes for the peer and the transport output asks for them.
  Wrap,
  /// The flush waits for demand or for the engine.
  Wait,
}

impl TlsFlushStep {
  /// Decides the step (`outboundHalfClosedCompleted` before `outboundHalfClosedReady`).
  #[must_use]
  pub const fn next(outbound_done: bool, output_closed: bool, needs_wrap: bool, output_demand: bool) -> Self {
    if outbound_done || output_closed {
      Self::Complete
    } else if needs_wrap && output_demand {
      Self::Wrap
    } else {
      Self::Wait
    }
  }
}
