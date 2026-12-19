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

//! Unit tests for [`TokioSignal`](super::TokioSignal) beyond the port's
//! contract.

use core::time::Duration;

use fraktor_actor_port::WakeSignal;

use super::TokioSignal;

mod tokio_signal_mbt_test;

#[test]
fn a_wait_with_the_longest_max_returns_at_once_for_a_raised_signal() {
  let signal = TokioSignal::new();

  signal.notify();
  assert!(signal.wait(Duration::MAX));
}
