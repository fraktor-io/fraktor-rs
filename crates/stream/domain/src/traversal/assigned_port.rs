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

//! A port that gets its connection (`assignPort`, `createPublisher`,
//! `PhasedFusingActorMaterializer.scala:777-820`).

/// A port by its slot: the inlets and the outlets of a traversal are numbered on their own, in the order of
/// its visit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssignedPort {
  /// The inlet with this slot.
  Inlet(usize),
  /// The outlet with this slot.
  Outlet(usize),
}
