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

use super::StateRevision;

#[test]
fn next_revision_is_one_above_the_stored_one() {
  assert_eq!(StateRevision::ZERO.value(), 0);
  assert_eq!(StateRevision::ZERO.next(), Some(StateRevision::new(1)));
  assert!(StateRevision::new(41) < StateRevision::new(41).next().expect("successor"));
  assert_eq!(StateRevision::new(u64::MAX).next(), None);
}
