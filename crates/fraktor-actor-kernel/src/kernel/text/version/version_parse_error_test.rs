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

//! Unit tests for [`VersionParseError`](super::VersionParseError).

use alloc::string::ToString;

use super::VersionParseError;

#[test]
fn tells_its_variants_apart() {
  assert_ne!(VersionParseError::Empty, VersionParseError::UnsupportedSegmentCount);
  assert_ne!(VersionParseError::Empty, VersionParseError::InvalidNumber);
  assert_ne!(VersionParseError::UnsupportedSegmentCount, VersionParseError::InvalidNumber);
}

#[test]
fn displays_a_message_for_each_variant() {
  assert!(!VersionParseError::Empty.to_string().is_empty());
  assert!(!VersionParseError::UnsupportedSegmentCount.to_string().is_empty());
  assert!(!VersionParseError::InvalidNumber.to_string().is_empty());
}
