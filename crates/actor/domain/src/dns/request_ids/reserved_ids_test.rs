// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The table of the reserved ids.

use super::ReservedIds;

#[test]
fn a_reserved_id_is_not_reserved_twice() {
  let mut ids = ReservedIds::new();
  assert!(ids.reserve(7));
  assert!(!ids.reserve(7));
  ids.release(7);
  assert!(ids.reserve(7));
}

#[test]
fn every_id_has_a_place_of_its_own() {
  let mut ids = ReservedIds::new();
  for id in i16::MIN..=i16::MAX {
    assert!(ids.reserve(id), "{id} is free");
  }
  ids.release(-1);
  for id in i16::MIN..=i16::MAX {
    assert_eq!(ids.contains(id), id != -1, "{id}");
  }
}

#[test]
fn releasing_a_free_id_changes_nothing() {
  let mut ids = ReservedIds::new();
  ids.reserve(3);
  let before = ids.clone();
  ids.release(4);
  assert_eq!(ids, before);
}
