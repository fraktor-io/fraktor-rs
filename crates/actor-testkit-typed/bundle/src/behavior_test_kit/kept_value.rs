// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One of several values of the user that an owner holds side by side.

use std::ops::Deref;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// A value of the user that keeps the panic of its drop inside.
///
/// Rust drops the fields of an owner in one go. When one of them panics, the others go while that
/// panic unwinds, and a second panic aborts the test process.
pub(crate) struct KeptValue<V>(DropOneByOne<Option<V>>);

impl<V> KeptValue<V> {
  pub(crate) const fn new(value: V) -> Self {
    Self(DropOneByOne(Some(value)))
  }

  /// Hands the value to the caller, together with its drop.
  pub(crate) fn into_inner(mut self) -> V {
    self.0.take().expect("the value stays until its owner goes")
  }
}

impl<V> Deref for KeptValue<V> {
  type Target = V;

  fn deref(&self) -> &V {
    self.0.as_ref().expect("the value stays until its owner goes")
  }
}
