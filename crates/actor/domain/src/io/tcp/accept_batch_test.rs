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

//! Unit tests for [`AcceptBatch`](super::AcceptBatch).

use crate::io::tcp::{AcceptBatch, AcceptStep};

#[test]
fn a_turn_takes_as_many_connections_as_the_limit() {
  let mut batch = AcceptBatch::new(2);
  let steps = [(); 4].map(|()| batch.accepted());
  assert_eq!(steps, [AcceptStep::Try, AcceptStep::Wait, AcceptStep::Try, AcceptStep::Wait]);
}

#[test]
fn a_turn_that_ends_early_gives_the_next_one_the_full_limit() {
  let mut batch = AcceptBatch::new(3);
  assert_eq!(batch.accepted(), AcceptStep::Try);
  batch.end_turn();
  assert_eq!(batch, AcceptBatch::new(3));
}
