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

//! Unit tests for [`PreReleaseKind`](super::PreReleaseKind).

use super::PreReleaseKind;

#[test]
fn splits_the_kind_from_its_number() {
  assert_eq!(PreReleaseKind::split("RC10"), Some((PreReleaseKind::ReleaseCandidate, "10")));
  assert_eq!(PreReleaseKind::split("M9"), Some((PreReleaseKind::Milestone, "9")));
}

// The kind letters are case sensitive and nothing else is a kind, so these
// leave the qualifier unread.
#[test]
fn reads_no_kind_from_other_qualifiers() {
  assert_eq!(PreReleaseKind::split(""), None);
  assert_eq!(PreReleaseKind::split("R1"), None);
  assert_eq!(PreReleaseKind::split("rc1"), None);
  assert_eq!(PreReleaseKind::split("SNAPSHOT"), None);
  assert_eq!(PreReleaseKind::split("é1"), None);
}
