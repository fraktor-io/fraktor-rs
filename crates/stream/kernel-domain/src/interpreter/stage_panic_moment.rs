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

//! What a stage was running when its code panicked.

/// The callback of a stage that a panic unwound out of (`GraphInterpreter.scala:365-372,508-513,585-604,860-868`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagePanicMoment {
  /// `preStart` (`GraphInterpreter.scala:365-371`).
  PreStart,
  /// A port event: a push, a pull, or a termination (`GraphInterpreter.scala:508-513`).
  PortEvent,
  /// The handler of an async input (`GraphInterpreter.scala:585-604`).
  AsyncCallback,
  /// `postStop` (`GraphInterpreter.scala:860-868`).
  PostStop,
}
