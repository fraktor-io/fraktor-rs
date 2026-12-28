// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::FiringVerdict;

#[test]
fn the_schedule_that_owns_the_key_fires() {
  assert_eq!(FiringVerdict::of(Some(7), 7, false), FiringVerdict::Last);
  assert_eq!(FiringVerdict::of(Some(7), 7, true), FiringVerdict::Repeats);
}

#[test]
fn a_firing_that_was_overtaken_is_stale() {
  for repeating in [false, true] {
    assert_eq!(FiringVerdict::of(None, 7, repeating), FiringVerdict::Stale);
    assert_eq!(FiringVerdict::of(Some(8), 7, repeating), FiringVerdict::Stale);
  }
}
