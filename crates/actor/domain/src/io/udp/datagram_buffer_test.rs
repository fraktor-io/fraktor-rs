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

//! Unit tests for [`DatagramBuffer`](super::DatagramBuffer).

use super::DatagramBuffer;

const LIMIT: u64 = 2_147_483_647;

/// `Udp.scala:224-228`: 0 is a size, and `Int.MaxValue` is none.
#[test]
fn a_size_is_below_two_gibibytes() {
  let sizes =
    [0, 1, LIMIT - 1, LIMIT, 1 << 32, u64::MAX].map(|bytes| DatagramBuffer::new(bytes).map(DatagramBuffer::bytes));
  assert_eq!(sizes, [Some(0), Some(1), Some(2_147_483_646), None, None, None]);
}

/// `ByteString.scala:451-456`: a buffer takes what it has room for.
#[test]
fn a_longer_datagram_is_cut() {
  let buffer = DatagramBuffer::new(4).expect("4 is a size");
  assert_eq!([0, 3, 4, 5, usize::MAX].map(|bytes| buffer.carried(bytes)), [0, 3, 4, 4, 4]);
  let empty = DatagramBuffer::new(0).expect("0 is a size");
  assert_eq!([0, 1].map(|bytes| empty.carried(bytes)), [0, 0]);
}
