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

//! Which child a selection step reaches.

use super::{actor_uid::ActorUid, parent_cell::ParentCell, uid_selector::UidSelector};

#[cfg(test)]
#[path = "single_child_test.rs"]
mod tests;

/// The child a selection step names, as Pekko's `getSingleChild` picks it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SingleChild {
  /// The cell child with the element's name.
  Cell,
  /// The function reference with the element's name.
  FunctionRef,
  /// No child: the message goes to dead letters.
  Nobody,
}

impl SingleChild {
  /// Picks the child of one step from a live cell.
  ///
  /// `cell` is the uid of the created child with the element's name, and
  /// `function_ref` the uid of the function reference with that name. The
  /// cell child wins when the selector admits it; otherwise the function
  /// reference is tried with the same selector, as Pekko's
  /// `getSingleChild` falls back to `getFunctionRefOrNobody`.
  pub(crate) const fn pick(cell: Option<ActorUid>, function_ref: Option<ActorUid>, requested: UidSelector) -> Self {
    if let Some(uid) = cell {
      if requested.admits(uid) {
        return Self::Cell;
      }
    }
    match function_ref {
      | Some(uid) => {
        if requested.admits(uid) {
          Self::FunctionRef
        } else {
          Self::Nobody
        }
      },
      | None => Self::Nobody,
    }
  }

  /// Picks the child of one step from `parent`.
  ///
  /// A step from a terminated cell reaches nobody, whatever children live at
  /// its path now; a step from the current cell picks as [`Self::pick`].
  pub(crate) const fn pick_from(
    parent: ParentCell,
    cell: Option<ActorUid>,
    function_ref: Option<ActorUid>,
    requested: UidSelector,
  ) -> Self {
    if parent.sees_children() {
      Self::pick(cell, function_ref, requested)
    } else {
      Self::Nobody
    }
  }
}
