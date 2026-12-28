// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Control markers in parallel inbound streams (Codecs.scala:762-777,829-843).

/// Counts outputs for a handshake without an association, a flush, or an ordinary envelope.
#[must_use]
pub const fn duplication_count(lanes: usize, is_handshake_req: bool, is_flush: bool) -> usize {
  if lanes > 1 && (is_handshake_req || is_flush) {
    lanes
  } else {
    1
  }
}
