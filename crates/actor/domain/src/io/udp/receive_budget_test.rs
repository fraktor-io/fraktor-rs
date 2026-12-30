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

//! Unit tests for [`ReceiveBudget`](super::ReceiveBudget).

use super::ReceiveBudget;

/// `UdpListener.scala:103-108`: the first read is outside the count.
#[test]
fn a_listener_reads_as_often_again_as_its_count_says() {
  let follow = |reads_left| {
    let mut budget = ReceiveBudget::Listener { reads_left };
    (0..10).take_while(|_| budget.read_again()).count()
  };
  assert_eq!([i32::MIN, -1, 0, 1, 3, i32::MAX].map(follow), [0, 0, 0, 1, 3, 10]);
}

/// `UdpConnection.scala:132-138`.
#[test]
fn a_connection_reads_again_after_every_datagram() {
  let mut budget = ReceiveBudget::Connection;
  assert_eq!((0..1000).take_while(|_| budget.read_again()).count(), 1000);
}
