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

//! The actor system that a logger belongs to.

use alloc::string::String;

/// The facts of the logger's own actor system that `Slf4jLogger.withMdc` puts in
/// the MDC of each event (`event/slf4j/Slf4jLogger.scala:148-152`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slf4jSystem {
  /// The name of the system.
  pub name: String,
  /// The address of the system.
  pub address: String,
  /// The uid of the system.
  pub uid: String,
}
