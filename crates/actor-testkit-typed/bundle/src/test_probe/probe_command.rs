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

//! What the actor of a test probe is asked to do.

use std::convert::Infallible;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use crate::test_probe::probe_message::ProbeMessage;

/// A message to the actor of a test probe.
///
/// Mirrors the messages of `TestProbeImpl.testActor`: Pekko casts its
/// private `WatchActor` and `Stop` into the probe's `ActorRef[M]`, and the
/// port names the three kinds in one type instead.
pub(crate) enum ProbeCommand<M> {
  /// A message for the test to receive.
  Message(ProbeMessage<M>),
  /// Watch the actor, to queue its `Terminated`.
  Watch(ActorRef<Infallible>),
  /// Stop the probe's actor.
  Stop,
}
