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

//! What the hidden store actor tells the aggregate.

use alloc::vec::Vec;

use fraktor_actor_typed::actor_ref::ActorRef;

use crate::{internal::StoreMessage, EffectorError};

/// A reply with the store actor that sent it.
pub(crate) type StoreAnswer<S, E> = (ActorRef<StoreMessage<E>>, StoreReply<S, E>);

/// The one answer to a recovery or a write.
pub(crate) enum StoreReply<S, E> {
  /// Recovery finished with this state.
  Recovered(S),
  /// The journal stored the events, which return to the aggregate.
  Persisted(Vec<E>),
  /// Recovery or the write failed, and the store actor stops.
  Failed(EffectorError),
}
