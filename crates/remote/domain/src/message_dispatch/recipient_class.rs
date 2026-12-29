// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The recipients that the dispatcher tells apart.

/// What the recipient of a message is to the system that got the message (`MessageDispatcher.scala:62-116`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipientClass {
  /// The daemon that creates actors for other systems (`:64`).
  RemoteDaemon,
  /// The root guardian of this system (`:77, 84`).
  LocalRootGuardian,
  /// Any other actor of this system (`:77`).
  LocalOther,
  /// An actor of another system (`:106`).
  Remote,
  /// A reference that is none of these (`:116`).
  Unknown,
}
