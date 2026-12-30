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

//! Unit tests for [`SocketBufferSize`](super::SocketBufferSize).

use super::SocketBufferSize;

#[test]
fn only_a_positive_size_is_a_size() {
  let sizes = [i32::MIN, -1, 0, 1, i32::MAX].map(|bytes| SocketBufferSize::new(bytes).map(SocketBufferSize::bytes));
  assert_eq!(sizes, [None, None, None, Some(1), Some(i32::MAX)]);
}
