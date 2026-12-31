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

//! One of several values of the user that a struct or a closure holds side by side.

use core::{mem::needs_drop, ops::Deref};

use fraktor_actor_kernel::kernel::ignore_unwind;
use fraktor_actor_port::PanicPayload;

use crate::internal::UserDrop;

#[cfg(test)]
#[path = "user_value_test.rs"]
mod tests;

/// A value of the user that keeps the panic of its `Drop` inside.
///
/// Rust drops the fields of a struct and the captures of a closure in one go. When one of them
/// panics, the others go while that panic unwinds, and a second panic aborts the process. No
/// catcher around the owner helps, so each value brings its own (#3915). An owner that can tell
/// somebody of the panic calls [`release`](Self::release) instead.
pub(crate) struct UserValue<V>(Option<V>);

impl<V> UserValue<V> {
  pub(crate) const fn new(value: V) -> Self {
    Self(Some(value))
  }

  pub(crate) fn into_inner(mut self) -> V {
    self.0.take().expect("the value stays until its owner goes")
  }

  /// Drops the value, and hands the panic of its `Drop` to `lost`.
  pub(crate) fn release(mut self, lost: &mut dyn FnMut(PanicPayload)) {
    UserDrop::release(self.0.take(), lost);
  }
}

impl<V> Deref for UserValue<V> {
  type Target = V;

  #[inline]
  fn deref(&self) -> &V {
    self.0.as_ref().expect("the value stays until its owner goes")
  }
}

impl<V> Drop for UserValue<V> {
  fn drop(&mut self) {
    if needs_drop::<V>() && self.0.is_some() {
      ignore_unwind(|| drop(self.0.take()));
    }
  }
}
