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

//! What the interpreter does about a panic in the code of a stage.

/// How the interpreter answers a panic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagePanicVerdict {
  /// No code of a stage ran, so the panic goes on to the caller of the interpreter
  /// (`GraphInterpreter.scala:455,509-515`).
  ReThrow,
  /// The stage fails without a log (`GraphInterpreter.scala:597-604`, `Ops.scala:73-81`).
  FailSilently,
  /// The error is logged. A stage that is still running fails with it
  /// (`GraphInterpreter.scala:369,454-471,866`).
  LogAndFail,
}
