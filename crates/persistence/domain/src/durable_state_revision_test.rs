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

use super::DurableStateRevision;

#[test]
fn next_revision_is_one_above_the_stored_one() {
  assert_eq!(DurableStateRevision::ZERO.value(), 0);
  assert_eq!(DurableStateRevision::ZERO.next(), Some(DurableStateRevision::new(1)));
  assert_eq!(DurableStateRevision::new(u64::MAX).next(), None);
}

#[test]
fn a_write_is_accepted_only_with_the_next_revision() {
  let stored = DurableStateRevision::new(4);
  assert!(stored.accepts(DurableStateRevision::new(5)));
  for stale_or_skipped in [3, 4, 6] {
    assert!(!stored.accepts(DurableStateRevision::new(stale_or_skipped)));
  }
  assert!(DurableStateRevision::ZERO.accepts(DurableStateRevision::new(1)));
  assert!(!DurableStateRevision::new(u64::MAX).accepts(DurableStateRevision::ZERO));
}
