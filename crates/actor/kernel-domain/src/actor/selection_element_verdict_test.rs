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

//! Unit tests for [`SelectionElementVerdict`](super::SelectionElementVerdict).

use super::SelectionElementVerdict;

#[test]
fn a_lookup_reads_the_uid_alone() {
  assert_eq!(SelectionElementVerdict::for_lookup(true), SelectionElementVerdict::Name);
  assert_eq!(SelectionElementVerdict::for_lookup(false), SelectionElementVerdict::InvalidUid);
}

#[test]
fn a_received_path_reports_the_uid_before_the_separator() {
  assert_eq!(SelectionElementVerdict::for_received_path(true, false), SelectionElementVerdict::Name);
  assert_eq!(SelectionElementVerdict::for_received_path(true, true), SelectionElementVerdict::PathSeparator);
  assert_eq!(SelectionElementVerdict::for_received_path(false, false), SelectionElementVerdict::InvalidUid);
  assert_eq!(SelectionElementVerdict::for_received_path(false, true), SelectionElementVerdict::InvalidUid);
}

#[test]
fn a_told_path_never_reports_a_uid() {
  assert_eq!(SelectionElementVerdict::for_told_path(false), SelectionElementVerdict::Name);
  assert_eq!(SelectionElementVerdict::for_told_path(true), SelectionElementVerdict::PathSeparator);
}
