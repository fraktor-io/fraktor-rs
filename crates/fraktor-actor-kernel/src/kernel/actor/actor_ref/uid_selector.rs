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

//! The uid a path element asks for.

use super::actor_uid::ActorUid;

/// The uid a selection path element asks for, the part after `#`.
///
/// Mirrors the requested `uid` of Pekko's `Children.getSingleChild`: zero,
/// whether written as `#0` or left out, accepts any incarnation; any other
/// value accepts only the incarnation with that uid. It is a separate type
/// from [`ActorUid`] so a requested uid cannot be passed where a child's
/// uid is meant.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UidSelector {
  raw: i32,
}

impl UidSelector {
  /// The selector of an element without `#`.
  pub(crate) const ANY: Self = Self { raw: 0 };

  /// The selector of an element whose fragment parsed to `raw`.
  pub(crate) const fn from_raw(raw: i32) -> Self {
    Self { raw }
  }

  /// Returns whether this selector accepts the incarnation `actual`:
  /// `uid == undefinedUid || uid == child.uid` in Pekko.
  pub(crate) const fn admits(self, actual: ActorUid) -> bool {
    self.raw == 0 || self.raw == actual.get()
  }
}
