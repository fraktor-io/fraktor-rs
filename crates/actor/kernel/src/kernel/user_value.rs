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

use core::mem::needs_drop;
use core::ops::Deref;

use fraktor_actor_port::PanicPayload;

use crate::kernel::execution_host::{catch_unwind, ignore_unwind};
use crate::kernel::user_slot::UserSlot;

#[cfg(test)]
#[path = "user_value_test.rs"]
mod tests;

/// A value of the user that is always there, and that keeps the panic of its `Drop` inside.
///
/// Rust drops the fields of a struct and the captures of a closure in one go. When one of them
/// panics, the others go while that panic unwinds, and a second panic aborts the process. No
/// catcher around the owner helps, so each value brings its own (#3915). An owner that can tell
/// somebody of the panic calls [`release`](Self::release) instead.
///
/// Pekko leaves such values to the garbage collector. A value that may be missing needs only a
/// [`DropOneByOne`](crate::kernel::drop_one_by_one::DropOneByOne) of the `Option`.
pub struct UserValue<V>(Option<V>);

impl<V> UserValue<V> {
  /// Keeps `value` until the owner goes.
  pub const fn new(value: V) -> Self {
    Self(Some(value))
  }

  /// Hands the value to the caller, who owns its `Drop` from here on.
  pub fn into_inner(mut self) -> V {
    let Some(value) = self.0.take() else { gone() };
    value
  }

  /// Drops the value, and hands the panic of its `Drop` to `lost`.
  pub fn release(mut self, lost: &mut dyn FnMut(PanicPayload)) {
    if const { needs_drop::<V>() } {
      empty(&mut self.0, lost);
    }
  }
}

/// Drops the value in `slot`, and hands the panic of its `Drop` to `lost`.
///
/// Every function that a user hands over has a type of its own, and one test crate has thousands
/// of them. So this is one function for all of them. A generic one gives the compiler a catcher,
/// its closures and their landing pads for each type.
fn empty(slot: &mut dyn UserSlot, lost: &mut dyn FnMut(PanicPayload)) {
  if let Err(payload) = catch_unwind(|| slot.empty()) {
    lost(payload);
  }
}

/// Drops the payload of a panic that nobody hears of. It may panic as well.
fn discard(payload: PanicPayload) {
  ignore_unwind(move || drop(payload));
}

/// Fails for a value that is gone, which only its owner could still read.
#[cold]
fn gone() -> ! {
  panic!("the value stays until its owner goes")
}

impl<V> Deref for UserValue<V> {
  type Target = V;

  #[inline]
  fn deref(&self) -> &V {
    let Some(value) = &self.0 else { gone() };
    value
  }
}

impl<V> Drop for UserValue<V> {
  fn drop(&mut self) {
    // A value that was taken out leaves nothing to catch.
    if const { needs_drop::<V>() } && self.0.is_some() {
      empty(&mut self.0, &mut discard);
    }
  }
}
