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

use super::{take_wakes, wake_pair, wake_up};

#[test]
fn tells_whether_the_other_socket_is_ready() {
  let (receiver, sender) = wake_pair().expect("a pair");
  while sender.send(&[1]).is_ok() {}
  assert!(wake_up(&sender), "a socket without room has been made ready before");
  take_wakes(&receiver);
  assert!(wake_up(&sender));
  drop(receiver);
  assert!(!wake_up(&sender), "nobody is woken");
}
