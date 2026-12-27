// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{duplication_count, partition_inbound_lane};

#[test]
fn partitions_match_signed_int_remainders() {
  for n in [0, 1, 2, 3, 7, usize::MAX] {
    for key in [0, 2, i32::MAX as u64, u64::MAX] {
      for origin in [0, 4, 1 << 32, u64::MAX, 0x7fff_fdef] {
        let signed = (529 + 23 * (key as u32 as i64) + ((origin ^ (origin >> 32)) as u32 as i64)) as i32;
        assert_eq!(partition_inbound_lane(n, key, origin), signed.unsigned_abs() as usize % n.max(1));
      }
    }
    for (h, f) in [(true, false), (false, true), (true, true), (false, false)] {
      assert_eq!(duplication_count(n, h, f), if h || f { n.max(1) } else { 1 });
    }
  }
}
