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

/// How `FlatMapPrefix` reacts to a downstream cancellation (`FlatMapPrefix.scala:113-129`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlatMapPrefixDownstreamAction {
  /// Cancels the output of the nested flow. The nested flow decides what happens to the upstream.
  CancelSubSink,
  /// Keeps the cause and pulls the next element of the prefix.
  DeferAndPull,
  /// Keeps the cause. The next element of the prefix was already asked for.
  DeferAndAwaitInput,
  /// Keeps the cause and materializes the nested flow, which needs no element (`n = 0`).
  DeferAndMaterializeNow,
  /// Fails the materialized value with `NeverMaterializedException` and cancels the stage.
  FailNeverMaterializedAndCancel,
}
