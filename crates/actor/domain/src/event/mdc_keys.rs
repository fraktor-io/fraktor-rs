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

//! The names of the values that a logger puts in the diagnostic context itself.

/// The names under which `Slf4jLogger` puts the facts of a log event in the MDC
/// (`event/slf4j/Slf4jLogger.scala:70-75`).
///
/// `ActorMdc` of the typed actors uses the same names for the facts that it
/// shares with `Slf4jLogger` (`actor/typed/internal/ActorMdc.scala:25-31`). This is the only
/// place that spells them, and `syn-check` rejects them as literals elsewhere.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MdcKeys;

impl MdcKeys {
  /// The source of the event (`mdcPekkoSourceAttributeName`).
  pub const SOURCE: &'static str = "pekkoSource";
  /// The name of the thread that made the event (`mdcThreadAttributeName`).
  pub const THREAD: &'static str = "sourceThread";
  /// The UTC time of the event (`mdcPekkoTimestamp`).
  pub const TIMESTAMP: &'static str = "pekkoTimestamp";
  /// The name of the actor system (`mdcActorSystemAttributeName`).
  pub const ACTOR_SYSTEM: &'static str = "sourceActorSystem";
  /// The address of the actor system (`mdcPekkoAddressAttributeName`).
  pub const ADDRESS: &'static str = "pekkoAddress";
  /// The uid of the actor system (`mdcPekkoUidAttributeName`).
  pub const UID: &'static str = "pekkoUid";
}
