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

use alloc::vec;

use super::append_chunk;

#[test]
fn chunks_after_overflow_do_not_grow_the_frame() {
  let mut frame = vec![1];
  let room = append_chunk(&mut frame, Some(3), &[2, 3]);
  assert_eq!(room, Some(1));
  let capacity = frame.capacity();
  let mut remaining = append_chunk(&mut frame, room, &[4, 5]);
  for chunk in [&[6][..], &[][..], &[7; 64][..]] {
    remaining = append_chunk(&mut frame, remaining, chunk);
    assert_eq!(remaining, None);
    assert_eq!(frame, [1, 2, 3]);
    assert_eq!(frame.capacity(), capacity);
  }
}
