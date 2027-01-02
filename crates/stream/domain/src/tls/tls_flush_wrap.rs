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

//! What follows a wrap of the flush of the outbound side (`doWrap`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-476`,
//! `io_tls_impl.qnt` `flushed` and `flushNeedsWrap`).

/// The answer of a TLS stage to one wrap of the flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsFlushWrap {
  /// Both sides are closed: the stage completes.
  Complete,
  /// Only the outbound side is closed: the stage waits for the `close_notify` of the peer.
  AwaitClose,
  /// The engine has not closed the outbound side yet: the flush goes on.
  Continue,
  /// The engine asks for another wrap without producing bytes: the stage fails.
  Stuck,
}

impl TlsFlushWrap {
  /// Judges a wrap; `closed` says whether its status was `CLOSED`, `produced` whether it gave bytes and
  /// `needs_wrap` whether its handshake status was `NEED_WRAP`.
  #[must_use]
  pub const fn judge(closed: bool, inbound_done: bool, produced: bool, needs_wrap: bool) -> Self {
    if closed {
      if inbound_done {
        Self::Complete
      } else {
        Self::AwaitClose
      }
    } else if needs_wrap && !produced {
      Self::Stuck
    } else {
      Self::Continue
    }
  }
}
