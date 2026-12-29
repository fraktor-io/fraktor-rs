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

use super::MappingRemoval;

#[test]
fn no_mapping_is_removed_from_an_absent_or_empty_entry() {
  assert_eq!(MappingRemoval::decide(None), MappingRemoval::Unchanged);
  for contains in [false, true] {
    assert_eq!(MappingRemoval::decide(Some((0, contains))), MappingRemoval::Unchanged);
  }
}

#[test]
fn only_a_matching_singleton_loses_its_key() {
  assert_eq!(MappingRemoval::decide(Some((1, true))), MappingRemoval::RemoveKey);
  assert_eq!(MappingRemoval::decide(Some((1, false))), MappingRemoval::Unchanged);
  for size in [2, 3, usize::MAX] {
    assert_eq!(MappingRemoval::decide(Some((size, true))), MappingRemoval::RemoveValue);
    assert_eq!(MappingRemoval::decide(Some((size, false))), MappingRemoval::Unchanged);
  }
}
