// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Marker trait for typed actor system extensions.

use core::any::Any;

/// Marker trait for typed extensions registered in an
/// [`ActorSystem`](crate::actor_system::ActorSystem).
///
/// Mirrors `org.apache.pekko.actor.typed.Extension` (`Extensions.scala:26`).
/// Each registered extension has at most one instance per actor system per
/// [`ExtensionId`](crate::extension::ExtensionId) key and must be thread-safe.
pub trait Extension: Any + Send + Sync {}
