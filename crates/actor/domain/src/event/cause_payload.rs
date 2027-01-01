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

//! The class of the value that a failure raised, as far as the kernel knows it.

/// What the kernel knows of the class of the value that a failure raised.
///
/// The kernel reads the concrete type of the value, and whether the value was
/// declared a `NoStackTrace`, and passes only this on.
#[derive(Clone, Copy)]
pub enum CausePayload {
  /// `ActorKilledException` (`actor/Actor.scala:177`).
  ActorKilled,
  /// `DeathPactException` (`actor/Actor.scala:282-284`).
  DeathPact,
  /// `AskTimeoutException` (`pattern/AskSupport.scala:39`).
  AskTimeout,
  /// A value of an application that mixes in `scala.util.control.NoStackTrace`,
  /// as `MyCause` of `LoggerSpec.scala:331` does.
  ApplicationNoStackTrace,
  /// A value of any other type, or no value.
  Other,
}
