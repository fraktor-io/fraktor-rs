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

//! A connect that has not ended.

use std::net::SocketAddr;

use fraktor_actor_port::io::ids::OperationId;
use fraktor_actor_port::io::options::SocketOptions;

/// A connect that has not ended.
pub struct Connecting {
  /// The request, or `None` between a `ConnectPending` and the next look.
  pub op: Option<OperationId>,
  /// The address of the peer.
  pub remote: SocketAddr,
  /// The options that are applied when it has ended.
  pub options: SocketOptions,
}
