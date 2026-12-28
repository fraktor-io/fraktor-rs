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

/// Work to perform after a TCP input or acknowledgement (`TcpStages.scala:342-388,474-486`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TcpWriteAction {
  /// Leave the outstanding operation alone.
  BufferOnly,
  /// Send the entire buffer and wait for the transport acknowledgement.
  FlushNow,
  /// Send an empty write and wait for its transport acknowledgement.
  ScheduleDelay,
  /// The transport has acknowledged all outstanding bytes.
  MarkIdle,
}
