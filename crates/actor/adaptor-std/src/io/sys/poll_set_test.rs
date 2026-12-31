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

use std::time::Duration;

use super::PollSet;
use crate::io::sys::{wake_pair, wake_up, Readiness};
use crate::tests::dilated;

#[test]
fn waits_no_longer_than_it_may() {
  let (receiver, sender) = wake_pair().expect("a pair");
  let waits = Readiness { read: true, write: false };
  let mut set = PollSet::default();
  set.push(&receiver, waits);
  set.wait(dilated(Duration::from_millis(1))).expect("the host waits");
  assert_eq!(set.found().collect::<Vec<_>>(), [Readiness::default()], "nobody wrote");
  assert!(wake_up(&sender));
  set.wait(Duration::MAX).expect("the host waits");
  assert_eq!(set.found().collect::<Vec<_>>(), [waits]);
}
