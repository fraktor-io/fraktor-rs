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

//! The message that asks an actor to stop with a failure.

/// The message that ends the actor that receives it with a failure.
///
/// Mirrors `org.apache.pekko.actor.Kill`, a case object: an actor that
/// receives it throws [`ActorKilledException`](super::error::ActorKilledException)
/// with the message `Kill`, and its parent decides over that failure. A
/// plain string `"Kill"` is an ordinary message and does not do this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Kill;
