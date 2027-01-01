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

//! Materialized values that the [`Mat`](super::Mat) handles of a [`GraphDsl`](super::GraphDsl) name.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::kernel::{error::StreamError, traversal::MatValue};

/// The values that a builder has produced and not used yet, by the slot of their handle.
///
/// A handle can be used in any order, and a traversal keeps its materialized values on a stack. So the
/// traversal of a builder keeps one `MatSlots` on that stack, and each operation of the builder is a
/// `Transform` of it, or a `Compose` with the value that a stage or an embedded graph has pushed.
#[derive(Default)]
pub(crate) struct MatSlots(DropOneByOne<Vec<Option<MatValue>>>);

impl MatSlots {
  /// Runs `update` on the slots that `value` holds.
  pub(crate) fn update(
    mut value: MatValue,
    update: impl FnOnce(&mut Self) -> Result<(), StreamError>,
  ) -> Result<MatValue, StreamError> {
    update(Self::of(&mut value)?)?;
    Ok(value)
  }

  /// Takes the value of `slot` out of the slots that `slots` holds and drops the other ones.
  pub(crate) fn into_root(mut slots: MatValue, slot: usize) -> Result<MatValue, StreamError> {
    Self::of(&mut slots)?.take(slot)
  }

  /// Puts `value` into `slot`.
  pub(crate) fn put(&mut self, slot: usize, value: MatValue) {
    if self.0.len() <= slot {
      self.0.resize_with(slot + 1, || None);
    }
    self.0[slot] = Some(value);
  }

  /// Takes the value of `slot`, which a handle allows only once.
  pub(crate) fn take(&mut self, slot: usize) -> Result<MatValue, StreamError> {
    self.0.get_mut(slot).and_then(Option::take).ok_or_else(|| StreamError::from_message("missing materialized value"))
  }

  fn of(value: &mut MatValue) -> Result<&mut Self, StreamError> {
    value.downcast_mut::<Self>().ok_or_else(|| StreamError::from_message("missing materialized value slots"))
  }
}
