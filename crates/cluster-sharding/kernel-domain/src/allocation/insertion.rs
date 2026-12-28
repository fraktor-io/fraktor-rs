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

use alloc::vec::Vec;

/// The order with `index` at `place`, or at the end when the order is shorter.
///
/// `Vec::insert` does the same in place, but the model of Aeneas refuses its insertion at the end.
pub(super) fn insert_at(order: &[usize], place: usize, index: usize) -> Vec<usize> {
  let mut next = Vec::new();
  let mut position = 0;
  while position < order.len() && position < place {
    next.push(order[position]);
    position += 1;
  }
  next.push(index);
  while position < order.len() {
    next.push(order[position]);
    position += 1;
  }
  next
}
