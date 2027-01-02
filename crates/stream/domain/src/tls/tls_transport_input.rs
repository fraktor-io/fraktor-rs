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

//! What is left of the transport input (`isEmpty` and `isDepleted`, `TransportInputSlot` in
//! `stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala`, `io_tls_impl.qnt`
//! `held`).

/// The transport input of a TLS stage and the bytes that the stage holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsTransportInput {
  /// The transport input has completed.
  pub ended: bool,
  /// The stage holds bytes that the engine has not consumed.
  pub holds_bytes: bool,
  /// The held bytes are the start of a record whose rest is missing.
  pub incomplete: bool,
}

impl TlsTransportInput {
  /// Returns `true` when only more bytes let the engine go on: no complete record is held.
  #[must_use]
  pub const fn needs_bytes(self) -> bool {
    !self.holds_bytes || self.incomplete
  }

  /// Returns `true` when no record is left and none is to come.
  #[must_use]
  pub const fn is_depleted(self) -> bool {
    self.ended && self.needs_bytes()
  }
}
