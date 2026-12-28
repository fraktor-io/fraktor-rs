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

//! Command protocol accepted by the home actor.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::ReadyToLeaveHome;

/// Commands handled by [`super::home`].
#[derive(Clone, Debug)]
pub enum HomeCommand {
  /// Starts a per-session child to gather keys and a wallet for `who`.
  LeaveHome {
    /// Person preparing to leave home.
    who: String,
    /// Requester notified once both items are collected.
    reply_to: ActorRef<ReadyToLeaveHome>,
  },
}
