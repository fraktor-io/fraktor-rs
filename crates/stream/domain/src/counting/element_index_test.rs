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

//! Unit tests of the index of `zipWithIndex`.

use super::ElementIndex;

#[test]
fn the_index_starts_at_zero() {
  let mut index = ElementIndex::default();
  assert_eq!([(); 3].map(|()| index.advance()), [0, 1, 2]);
}

#[test]
fn the_index_wraps_as_a_long_does() {
  let mut index = ElementIndex { index: i64::MAX };
  assert_eq!([(); 2].map(|()| index.advance()), [i64::MAX, i64::MIN]);
}
