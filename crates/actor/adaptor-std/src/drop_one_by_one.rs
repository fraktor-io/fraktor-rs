// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A collection of values of the user whose drops may panic.

use core::{
  any::Any,
  mem::{self, ManuallyDrop},
  ops::{Deref, DerefMut},
  panic::AssertUnwindSafe,
};
use std::panic;

/// A collection that drops what it still holds one value at a time, and keeps the panic of each
/// drop inside.
///
/// A plain collection drops its values in one go. When one of them panics, the rest go while that
/// panic unwinds, and a second panic aborts the process. Pekko leaves such values to the garbage
/// collector, which fails nobody.
///
/// It does what `DropOneByOne` of `fraktor-actor-kernel` does. An adaptor depends on the port and the
/// domain only, and it is what catches a panic for the kernel, so it has a guard of its own.
#[derive(Default)]
pub(crate) struct DropOneByOne<C: Default + IntoIterator>(pub(crate) C);

impl<C: Default + IntoIterator> DropOneByOne<C> {
  /// Hands the collection to the caller, who owns the drop of its values from here on.
  pub(crate) fn into_inner(mut self) -> C {
    mem::take(&mut self.0)
  }
}

impl<C: Default + IntoIterator> Deref for DropOneByOne<C> {
  type Target = C;

  fn deref(&self) -> &C {
    &self.0
  }
}

impl<C: Default + IntoIterator> DerefMut for DropOneByOne<C> {
  fn deref_mut(&mut self) -> &mut C {
    &mut self.0
  }
}

impl<C: Default + IntoIterator> Drop for DropOneByOne<C> {
  fn drop(&mut self) {
    for value in mem::take(&mut self.0) {
      discard_unwind(panic::catch_unwind(AssertUnwindSafe(|| drop(value))));
    }
  }
}

/// Discards a caught panic, whose payload may panic again while it drops.
pub(crate) fn discard_unwind<T>(outcome: Result<T, Box<dyn Any + Send>>) {
  if let Err(payload) = outcome {
    if let Err(drop_failure) = panic::catch_unwind(AssertUnwindSafe(|| drop(payload))) {
      let _leaked = ManuallyDrop::new(drop_failure);
    }
  }
}
