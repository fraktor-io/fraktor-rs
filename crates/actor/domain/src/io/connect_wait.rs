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

//! Whether a socket connects, and whether its owner waits for the end.

/// Whether a socket connects, and whether its owner waits for the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectWait {
  /// The socket does not connect. It is connected, or it is no socket of a connection.
  NoConnect,
  /// The connect goes on, and the owner has been told so. It has not asked again yet.
  Unasked,
  /// The connect goes on, and the owner waits for its end.
  Asked,
}
