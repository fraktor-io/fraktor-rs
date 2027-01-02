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

//! Pure judgments of the TLS stage
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:178-476`,
//! `io_tls_impl.qnt`).

mod record_header;
mod tls_drain_state;
mod tls_flush_step;
mod tls_flush_wrap;
mod tls_phase;
mod tls_transport_input;
pub mod unwrap;

#[cfg(test)]
#[path = "tls_test.rs"]
mod tests;

pub use record_header::RecordHeader;
pub use tls_drain_state::TlsDrainState;
pub use tls_flush_step::TlsFlushStep;
pub use tls_flush_wrap::TlsFlushWrap;
pub use tls_phase::TlsPhase;
pub use tls_transport_input::TlsTransportInput;
