// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The handshake status of an unwrap (`doUnwrap`, `TlsGraphStage.scala:512-541`).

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
