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

//! What the actor tells itself about its store (`InternalProtocol.scala:28-48`).

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use super::store_failure::StoreFailure;

/// The payload of an [`IncarnationReply`](crate::internal::IncarnationReply) to a state-sourced
/// aggregate.
#[derive(Clone)]
pub(super) enum StateReply {
  /// The stored state, if there is one, with its revision.
  Loaded(Result<(Option<Message>, u64), ActorError>),
  /// The outcome of a write or of a deletion.
  Written(Result<(), StoreFailure>),
  /// The store did not return the state in time.
  RecoveryTimeout,
}
