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

//! The handshake status of an unwrap (`doUnwrap`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:512-541`).

/// What an engine asks for behind one unwrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsUnwrapHandshake {
  /// No handshake runs (`NOT_HANDSHAKING`).
  NotHandshaking,
  /// The handshake has just finished (`FINISHED`).
  Finished,
  /// The engine has to wrap first (`NEED_WRAP`).
  NeedWrap,
  /// The engine has to unwrap more (`NEED_UNWRAP`).
  NeedUnwrap,
  /// The engine has to run a delegated task (`NEED_TASK`).
  NeedTask,
}
