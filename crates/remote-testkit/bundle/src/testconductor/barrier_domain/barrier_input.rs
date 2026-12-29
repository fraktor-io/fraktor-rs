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

/// What the barrier coordinator is told.
///
/// `registered` is the number of the clients, and `arrived` the number of those whose connection has
/// entered the barrier. Both count what the message itself has changed: the client that enters has
/// arrived, and the client that is removed is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) enum BarrierInput {
  /// `NodeInfo`. `is_known` tells that the name of the client is taken.
  RegisterNode { is_known: bool },
  /// `EnterBarrier`. `is_known` tells that the connection belongs to a client.
  EnterBarrier { barrier: u32, is_known: bool, registered: u64, arrived: u64, deadline_nanos: u64 },
  /// `FailBarrier`.
  FailBarrier { barrier: u32 },
  /// `RemoveClient`. `is_known` tells that the client was registered.
  RemoveClient { is_known: bool, registered: u64, arrived: u64 },
  /// `ClientDisconnected`. `is_known` tells that the client was registered.
  ClientDisconnected { is_known: bool },
  /// `StateTimeout`.
  StateTimeout,
}
