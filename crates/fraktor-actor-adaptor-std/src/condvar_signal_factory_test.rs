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

//! Unit tests for the factory of condvar wake signals.

use crate::tests::dilated;
use std::time::Duration;

use fraktor_actor_port::WakeSignalFactory;

use super::CondvarSignalFactory;

#[test]
fn each_signal_is_its_own() {
  let first = CondvarSignalFactory.new_signal();
  let second = CondvarSignalFactory.new_signal();

  first.notify();

  assert!(!second.wait(dilated(Duration::from_millis(1))), "a notify of one signal raised another");
  assert!(first.wait(dilated(Duration::from_millis(1))));
}
