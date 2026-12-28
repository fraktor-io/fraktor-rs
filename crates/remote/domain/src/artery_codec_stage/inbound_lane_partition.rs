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

//! Inbound destination hashing (ArteryTransport.scala:484-497,1039-1042).

/// Routes the destination and peer incarnation using the magnitude of Pekko's signed hash.
/// An unpartitioned stream uses lane zero.
#[must_use]
pub const fn partition_inbound_lane(lanes: usize, recipient_hash: u64, origin_uid: u64) -> usize {
  if lanes <= 1 {
    return 0;
  }
  let origin = (origin_uid ^ (origin_uid >> 32)) as u32;
  let hash = 23u32.wrapping_mul(23u32.wrapping_add(recipient_hash as u32)).wrapping_add(origin);
  let magnitude = if hash > 0x7fff_ffff { 0u32.wrapping_sub(hash) } else { hash };
  magnitude as usize % lanes
}
