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

//! Unit tests for [`SelectionAnchor`](super::SelectionAnchor).

use super::SelectionAnchor;

#[test]
fn relative_path_anchor_matches_pekko_actor_ref_factory() {
  assert_eq!(SelectionAnchor::for_relative(false, false), SelectionAnchor::DeadLetters);
  assert_eq!(SelectionAnchor::for_relative(false, true), SelectionAnchor::DeadLetters);
  assert_eq!(SelectionAnchor::for_relative(true, true), SelectionAnchor::RootGuardian);
  assert_eq!(SelectionAnchor::for_relative(true, false), SelectionAnchor::LookupRoot);
}

#[test]
fn absolute_address_anchor_matches_root_guardian_at() {
  assert_eq!(SelectionAnchor::for_address_match(true), SelectionAnchor::RootGuardian);
  assert_eq!(SelectionAnchor::for_address_match(false), SelectionAnchor::DeadLetters);
}

#[test]
fn unparseable_selection_anchors_at_dead_letters() {
  assert_eq!(SelectionAnchor::for_unparseable(), SelectionAnchor::DeadLetters);
}
