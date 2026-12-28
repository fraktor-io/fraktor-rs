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

/// How far an end is on the way to its node (`ThrottlerTransportAdapter.scala:425-445`). The end of a node
/// that connects is `Throttling` from the start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stage {
  /// The node does not know the connection yet. A command for what it receives decides about it.
  WaitMode,
  /// The listener has the connection, and nobody has registered for it.
  WaitUpstreamListener,
  Throttling,
}
