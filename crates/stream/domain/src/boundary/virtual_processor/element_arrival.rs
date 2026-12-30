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

//! What becomes of an element (`StreamLayout.scala:347-383`).

/// The answer to `onNext`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElementArrival {
  /// The subscriber gets it.
  Forward,
  /// Nobody asked for it: the publisher hears that, and a later subscriber does.
  RefuseAndKeep,
  /// Nobody asked for it: the publisher and the subscriber that waits hear that.
  RefuseAndTell,
  /// The stream has ended already.
  Ignore,
}
