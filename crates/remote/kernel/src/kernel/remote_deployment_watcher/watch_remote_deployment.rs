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

//! Registration for an extra death watch notification.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Registers the current supervisor of a remotely deployed child.
#[derive(Debug, Clone)]
pub struct WatchRemoteDeployment {
  /// The child at its deployment address.
  pub actor: ActorRef,
  /// The supervisor that must remove the child when it terminates.
  pub supervisor: ActorRef,
}
