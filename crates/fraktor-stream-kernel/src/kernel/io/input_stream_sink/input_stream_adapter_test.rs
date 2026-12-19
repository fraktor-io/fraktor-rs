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

use super::valid_read;

#[test]
fn read_bounds_preserve_the_full_slice_range() {
  let end = i32::MAX as usize + 1;
  assert!(valid_read(end, end - 1, 1));
  assert!(valid_read(end, end, 0));
  assert!(!valid_read(end, end + 1, 0));
  assert!(!valid_read(end, end - 1, usize::MAX));
  assert!(!valid_read(0, 0, 0));
}
