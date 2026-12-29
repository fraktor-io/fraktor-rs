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

use super::{EnterBarrier, FailBarrier, GetAddress};

/// What a client sends to the controller side (`ServerOp` in `DataTypes.scala:28`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerOp {
  /// The client waits at a barrier.
  EnterBarrier(EnterBarrier),
  /// The client gives a barrier up for all.
  FailBarrier(FailBarrier),
  /// The client asks for the address of a node.
  GetAddress(GetAddress),
  /// The client has done what it was asked for.
  Done,
}
