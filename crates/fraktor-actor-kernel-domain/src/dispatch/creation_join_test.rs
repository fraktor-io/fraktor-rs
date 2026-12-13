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

use super::CreationJoin;

#[test]
fn a_caller_on_another_context_waits_on_a_host_that_can_block() {
  assert_eq!(CreationJoin::of(Some(1), Some(2), true), CreationJoin::Wait);
}

#[test]
fn the_making_context_called_back_from_the_factory_is_refused() {
  assert_eq!(CreationJoin::of(Some(1), Some(1), true), CreationJoin::Refuse);
  assert_eq!(CreationJoin::of(Some(1), Some(1), false), CreationJoin::Refuse);
}

#[test]
fn a_host_that_cannot_block_races() {
  assert_eq!(CreationJoin::of(Some(1), Some(2), false), CreationJoin::Race);
}

#[test]
fn a_host_that_names_no_context_races() {
  assert_eq!(CreationJoin::of(None, None, true), CreationJoin::Race);
  assert_eq!(CreationJoin::of(None, None, false), CreationJoin::Race);
  assert_eq!(CreationJoin::of(Some(1), None, true), CreationJoin::Race);
}
