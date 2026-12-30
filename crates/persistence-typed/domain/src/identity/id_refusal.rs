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

//! Why the parts of an identifier are refused (`PersistenceId.scala:60-72,159-160`).

use super::text_scan::{contains_separator, is_blank};

/// The check that refuses the parts of an identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IdRefusal {
  /// The entity id contains the separator.
  EntityId,
  /// The entity type hint contains the separator.
  EntityTypeHint,
  /// The parts and the separator together have no visible character.
  Blank,
}

impl IdRefusal {
  /// Returns the first check that refuses `entity_type_hint` and `entity_id` joined with `separator`.
  pub(super) const fn of(entity_type_hint: &[u8], entity_id: &[u8], separator: &[u8]) -> Option<Self> {
    if contains_separator(entity_id, separator) {
      return Some(Self::EntityId);
    }
    if contains_separator(entity_type_hint, separator) {
      return Some(Self::EntityTypeHint);
    }
    if is_blank(entity_type_hint) && is_blank(separator) && is_blank(entity_id) {
      return Some(Self::Blank);
    }
    None
  }
}
