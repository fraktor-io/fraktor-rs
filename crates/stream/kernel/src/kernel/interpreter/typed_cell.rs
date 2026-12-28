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

//! The [`ElementCell`] of one element type.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_stream_kernel_domain::interpreter::CellReuse;

use super::{element_cell::ElementCell, element_run::ElementRun, typed_run::TypedRun};

/// Holds one `T` or nothing.
pub(super) struct TypedCell<T>(Option<T>);

impl<T: Send + 'static> TypedCell<T> {
  /// Whether a connection keeps a cell for `T`, decided when `T` is compiled.
  pub(super) const IS_REUSED: bool = CellReuse::is_reused(size_of::<T>());

  /// Creates a cell that holds `element`.
  pub(super) const fn new(element: T) -> Self {
    Self(Some(element))
  }

  /// Returns `spare` with `element` in it, or a new cell if `spare` is for another type.
  pub(super) fn filled(spare: &mut Option<Box<dyn ElementCell>>, element: T) -> Box<dyn ElementCell> {
    if let Some(mut spare) = spare.take() {
      if let Some(cell) = spare.as_any_mut().downcast_mut::<Self>() {
        cell.put(element);
        return spare;
      }
    }
    Box::new(Self::new(element))
  }

  /// Fills the empty cell with `element`.
  pub(super) fn put(&mut self, element: T) {
    self.0 = Some(element);
  }

  /// Moves the element out.
  pub(super) const fn take(&mut self) -> Option<T> {
    self.0.take()
  }
}

impl<T: Send + 'static> ElementCell for TypedCell<T> {
  fn as_any_mut(&mut self) -> &mut dyn Any {
    self
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send>> {
    let element = self.take()?;
    Some(Box::new(element))
  }

  fn append_to(&mut self, run: &mut Option<Box<dyn ElementRun>>, capacity: usize) -> bool {
    let Some(run) = TypedRun::<T>::open(run, capacity) else {
      return false;
    };
    run.extend(self.take());
    true
  }

  fn clear(&mut self) {
    let element = self.take();
    drop(element);
  }
}
