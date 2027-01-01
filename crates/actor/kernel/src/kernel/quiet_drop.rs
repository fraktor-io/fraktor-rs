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

//! A value of the user whose drop may panic.

use core::mem::ManuallyDrop;
use core::ops::Deref;

use crate::kernel::execution_host::ignore_unwind;

/// Holds a value of the user, and keeps the panic of its drop inside.
///
/// It is for a value that several owners share, where nobody knows which of them drops it last.
/// Pekko leaves such a value to the garbage collector, which fails nobody.
#[derive(Clone)]
pub(crate) struct QuietDrop<T>(ManuallyDrop<T>);

impl<T> QuietDrop<T> {
  pub(crate) const fn new(value: T) -> Self {
    Self(ManuallyDrop::new(value))
  }
}

impl<T> Deref for QuietDrop<T> {
  type Target = T;

  fn deref(&self) -> &T {
    &self.0
  }
}

impl<T> Drop for QuietDrop<T> {
  fn drop(&mut self) {
    // SAFETY: the value is dropped here only, and nobody reaches it behind the drop of its holder.
    ignore_unwind(|| unsafe { ManuallyDrop::drop(&mut self.0) });
  }
}
