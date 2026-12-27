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

/// What the controller tells its clients when one registers (`Conductor.scala:485-497`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) enum StartupOutcome {
  /// Nothing, as participants are still missing.
  Wait,
  /// The new client may go on.
  Admit,
  /// All clients may go on.
  ReleaseAll,
  /// The startup has failed for the new client.
  RejectNew,
  /// The startup has failed for the registered clients and for the new one.
  RejectAll,
}
