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

/// What an early downstream cancellation does to a stage that has not materialized its nested flow
/// (`Attributes.NestedMaterializationCancellationPolicy`, `Attributes.scala:634-670`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NestedCancelPolicy {
  /// Cancels at once, without materializing the nested flow (`EagerCancellation`, the default).
  EagerCancellation,
  /// Keeps the cancellation and hands it to the nested flow once that is materialized
  /// (`PropagateToNested`).
  PropagateToNested,
}
