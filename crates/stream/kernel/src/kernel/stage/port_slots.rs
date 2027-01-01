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

//! The per-port values of one stage, without a heap block for a stage with at most one port.

use alloc::vec::Vec;
use core::{
  ops::{Deref, DerefMut},
  slice,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

#[cfg(test)]
#[path = "port_slots_test.rs"]
mod tests;

/// One `T` for each inlet or each outlet of a stage, used as a slice.
///
/// Most stages have one inlet and one outlet, so a single value is stored in place. The number of
/// ports never changes.
pub(crate) enum PortSlots<T> {
  Empty,
  One(T),
  Many(DropOneByOne<Vec<T>>),
}

impl<T> PortSlots<T> {
  /// Takes the values of `values`, whose heap block is kept only for two or more.
  pub(crate) fn from_vec(mut values: Vec<T>) -> Self {
    if values.len() > 1 {
      return Self::Many(DropOneByOne(values));
    }
    values.pop().map_or(Self::Empty, Self::One)
  }

  /// Makes the values of `len` ports with `make`, called once for each index in order.
  pub(crate) fn from_fn(len: usize, mut make: impl FnMut(usize) -> T) -> Self {
    match len {
      | 0 => Self::Empty,
      | 1 => Self::One(make(0)),
      | _ => Self::from_vec((0..len).map(make).collect()),
    }
  }

  pub(crate) const fn as_slice(&self) -> &[T] {
    match self {
      | Self::Empty => &[],
      | Self::One(value) => slice::from_ref(value),
      | Self::Many(values) => values.0.as_slice(),
    }
  }

  pub(crate) const fn as_mut_slice(&mut self) -> &mut [T] {
    match self {
      | Self::Empty => &mut [],
      | Self::One(value) => slice::from_mut(value),
      | Self::Many(values) => values.0.as_mut_slice(),
    }
  }
}

impl<T> Deref for PortSlots<T> {
  type Target = [T];

  fn deref(&self) -> &[T] {
    self.as_slice()
  }
}

impl<T> DerefMut for PortSlots<T> {
  fn deref_mut(&mut self) -> &mut [T] {
    self.as_mut_slice()
  }
}
