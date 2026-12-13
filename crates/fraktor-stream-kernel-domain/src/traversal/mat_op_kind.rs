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

//! Materialized-value VM stack instruction kind (`TraversalBuilder.scala:134-184`).

/// Stack operation kind executed by the materializer on `matValueStack`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatOpKind {
  /// Materialize an atomic stage and push its materialized value (+1).
  MaterializeAtomic,
  /// Discard the top materialized value (-1).
  Pop,
  /// Push a `NotUsed` sentinel (+1).
  PushNotUsed,
  /// Transform the top materialized value in place (0).
  Transform,
  /// Pop two materialized values and push their combined result (-1).
  Compose,
}
