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

//! How many replicas a read or a write by majority needs.

/// More than half of `node_count` nodes and `additional` more, at least `min_cap`, and never more than
/// all of them (`Replicator.scala:2618-2626`).
///
/// `node_count` includes the node that asks. The arguments and the sum are 32-bit numbers as in Pekko, so an
/// `additional` close to [`i32::MAX`] wraps the sum, and then only `min_cap` counts.
#[must_use]
pub const fn majority_size(node_count: i32, min_cap: i32, additional: i32) -> i32 {
  let majority = (node_count / 2 + 1).wrapping_add(additional);
  let wanted = if majority < min_cap { min_cap } else { majority };
  if wanted < node_count {
    wanted
  } else {
    node_count
  }
}
