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

//! A message that goes through a journal without being stored.

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

/// A message that comes back in its place among the responses to the writes, as
/// `defer` needs it (`Persistent.scala:44-46`).
#[derive(Clone)]
pub struct NonPersistentRepr {
  /// What comes back.
  pub payload: Message,
  /// The sender of the command that is being handled.
  pub sender: Option<ActorRef>,
}
