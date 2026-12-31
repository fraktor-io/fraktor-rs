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

//! One of several values of the user that a configuration or a closure holds side by side.

use core::ops::Deref;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

#[cfg(test)]
#[path = "user_value_test.rs"]
mod tests;

/// A value of the user that is always there, and that keeps the panic of its `Drop` inside.
///
/// Rust drops the fields of a struct and the captures of a closure in one go. When one of them
/// panics, the others go while that panic unwinds, and a second panic aborts the process. Pekko
/// leaves such values to the garbage collector. A value that may be missing needs only a
/// [`DropOneByOne`] of the `Option`.
pub(crate) struct UserValue<V>(DropOneByOne<Option<V>>);

impl<V> UserValue<V> {
  pub(crate) const fn new(value: V) -> Self {
    Self(DropOneByOne(Some(value)))
  }
}

impl<V> Deref for UserValue<V> {
  type Target = V;

  fn deref(&self) -> &V {
    self.0.as_ref().expect("nobody takes the value out")
  }
}
