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

//! The [`ElementRun`] of one element type.

use alloc::{boxed::Box, collections::VecDeque};
use core::any::Any;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{
  element_cell::ElementCell, element_payload::ElementPayload, element_run::ElementRun, typed_cell::TypedCell,
};

/// A queue of elements of type `T`.
pub(super) struct TypedRun<T>(DropOneByOne<VecDeque<T>>);

impl<T: Send + 'static> TypedRun<T> {
  /// Returns the queue to which `run` appends a `T`. An empty `run` of another type makes way for a
  /// new one with room for `capacity` elements. Returns `None` if `run` holds elements of another type.
  pub(super) fn open(run: &mut Option<Box<dyn ElementRun>>, capacity: usize) -> Option<&mut VecDeque<T>> {
    let fits = run.as_mut().is_some_and(|run| run.as_any_mut().is::<Self>());
    if !fits {
      if run.as_ref().is_some_and(|run| run.len() > 0) {
        return None;
      }
      *run = Some(Box::new(Self(DropOneByOne(VecDeque::with_capacity(capacity)))));
    }
    run.as_mut()?.as_any_mut().downcast_mut::<Self>().map(|run| &mut *run.0)
  }
}

impl<T: Send + 'static> ElementRun for TypedRun<T> {
  fn as_any_mut(&mut self) -> &mut dyn Any {
    self
  }

  fn len(&self) -> usize {
    self.0.len()
  }

  fn pop(&mut self, spare: &mut Option<Box<dyn ElementCell>>) -> Option<ElementPayload> {
    let element = self.0.pop_front()?;
    Some(ElementPayload::Cell(TypedCell::filled(spare, element)))
  }

  fn move_first(&mut self, other: &mut Option<Box<dyn ElementRun>>, capacity: usize) -> bool {
    let Some(other) = Self::open(other, capacity) else {
      return false;
    };
    other.extend(self.0.pop_front());
    true
  }
}
