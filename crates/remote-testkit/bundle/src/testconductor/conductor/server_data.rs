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

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use crate::testconductor::RoleName;

/// What the connection to a client remembers.
#[derive(Clone, Debug, Default)]
pub(super) struct ServerData {
  /// The role of the client once it has said hello.
  pub(super) role: Option<RoleName>,
  /// Who waits for the client to confirm an operation.
  pub(super) awaits_ack: Option<ActorRef>,
}
