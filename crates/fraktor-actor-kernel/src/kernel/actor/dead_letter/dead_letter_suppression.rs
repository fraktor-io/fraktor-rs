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

//! The marker for messages whose dead letter report stays out of the log.

/// Marks a message type whose dead letters are reported as
/// [`SuppressedDeadLetter`](super::SuppressedDeadLetter) instead of
/// [`DeadLetter`](super::DeadLetter).
///
/// Mirrors `org.apache.pekko.actor.DeadLetterSuppression`. Pekko tests the
/// marker with `isInstanceOf` at run time; Rust cannot test trait
/// membership at run time, so a type that implements this trait must also
/// be registered with
/// [`ActorSystem::register_dead_letter_suppression`](crate::kernel::actor::actor_system::ActorSystem::register_dead_letter_suppression),
/// which records its `TypeId` in the table the routing rules read. The
/// trait itself carries no behaviour; it exists so the intent is visible at
/// the type, as in Pekko.
pub trait DeadLetterSuppression {}
