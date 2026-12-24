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

//! Actor kind metadata recorded on [`Props`](crate::kernel::actor::Props).

/// Whether an actor is a classic actor or a typed actor adapter.
///
/// Mirrors the `props.producer.actorClass == classOf[ActorAdapter[?]]` check
/// in Pekko's `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:244-250`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ActorKind {
  /// A classic actor created from normal [`Props`](crate::kernel::actor::Props).
  #[default]
  Classic,
  /// A typed actor backed by a typed actor adapter.
  Typed,
}
