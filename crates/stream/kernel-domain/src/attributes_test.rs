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

use super::{AttributeEntry, AttributeKind, AttributeLookup};

#[test]
fn lookup_selects_the_first_or_last_matching_value() {
  let entries = [
    AttributeEntry::new(AttributeKind::Name, 8),
    AttributeEntry::new(AttributeKind::InputBuffer, 0),
    AttributeEntry::new(AttributeKind::InputBuffer, 1),
    AttributeEntry::new(AttributeKind::InputBuffer, u32::MAX),
    AttributeEntry::new(AttributeKind::Custom, 9),
  ];

  assert_eq!(AttributeLookup::resolve_most_specific(&entries, AttributeKind::InputBuffer), Some(0));
  assert_eq!(AttributeLookup::resolve_least_specific(&entries, AttributeKind::InputBuffer), Some(u32::MAX));
}

#[test]
fn lookup_returns_none_for_missing_attributes() {
  let entries = [AttributeEntry::new(AttributeKind::InputBuffer, 9)];

  for attributes in [&[][..], &entries[..]] {
    assert_eq!(AttributeLookup::resolve_most_specific(attributes, AttributeKind::Name), None);
    assert_eq!(AttributeLookup::resolve_least_specific(attributes, AttributeKind::Name), None);
  }
}

#[test]
fn either_async_marker_or_dispatcher_makes_attributes_async() {
  let synchronous = [
    AttributeEntry::new(AttributeKind::InputBuffer, 1),
    AttributeEntry::new(AttributeKind::Name, 2),
    AttributeEntry::new(AttributeKind::Custom, 3),
  ];
  assert!(!AttributeLookup::is_async(&[]));
  assert!(!AttributeLookup::is_async(&synchronous));

  for kind in [AttributeKind::AsyncBoundary, AttributeKind::Dispatcher] {
    let entries = [synchronous[0], AttributeEntry::new(kind, 0)];
    assert!(AttributeLookup::is_async(&entries), "{kind:?}");
  }
}
