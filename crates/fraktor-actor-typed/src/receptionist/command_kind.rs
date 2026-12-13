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

//! Concrete receptionist messages behind its public command type.

use core::convert::Infallible;

use crate::{
  actor_ref::ActorRef,
  receptionist::{Deregistered, Listing, Registered, ServiceKeyId},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CommandKind {
  Register(Registered, Option<ActorRef<Registered>>),
  Deregister(Deregistered, Option<ActorRef<Deregistered>>),
  Find(ServiceKeyId, ActorRef<Listing>),
  Subscribe(ServiceKeyId, ActorRef<Listing>),
  /// The termination message of a service watch (`RegisteredActorTerminated`).
  RegisteredActorTerminated(ActorRef<Infallible>),
  /// The termination message of a subscriber watch (`SubscriberTerminated`).
  SubscriberTerminated(ActorRef<Infallible>),
}
