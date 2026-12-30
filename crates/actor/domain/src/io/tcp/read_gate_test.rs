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

//! Unit tests for [`ReadGate`](super::ReadGate).

use crate::io::tcp::ReadGate;

#[test]
fn only_push_mode_forgets_a_suspension_at_the_registration() {
  for is_pull in [false, true] {
    let mut gate = ReadGate::new(is_pull);
    assert_eq!((gate.is_open(), gate.reads_on()), (!is_pull, !is_pull));
    gate.suspend();
    assert_eq!(gate.register(), !is_pull);
    gate.resume();
    assert!(gate.register());
    assert!(gate.is_open());
  }
}
