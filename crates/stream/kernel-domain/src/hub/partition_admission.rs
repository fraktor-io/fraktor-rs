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

//! What a `PartitionHub` does with an offered element (`Hub.scala:1332-1359`).

/// Answer of a `PartitionHub` to an offered element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionAdmission {
  /// Upstream keeps the element.
  Refuse,
  /// The hub keeps the element until a consumer is attached.
  Wait,
  /// The partitioner chooses a consumer for the element.
  Route,
}
