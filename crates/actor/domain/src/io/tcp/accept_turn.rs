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

//! Where a listener is with the connection that it asked for.

/// Where a listener is with the connection that it asked for. It asks for one at a time.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(super) enum AcceptTurn {
  /// No request is at the host, and the next one begins a turn.
  Idle,
  /// The host has a request.
  Asked,
  /// The host has a request that is taken back, and has not answered.
  Cancelling,
  /// The host has accepted a connection, which nobody has taken.
  Arrived,
  /// The turn goes on after a connection was taken.
  Taking,
}
