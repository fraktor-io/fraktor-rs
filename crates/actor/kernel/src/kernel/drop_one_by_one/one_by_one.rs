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

//! The values that a loop has not taken out of a collection yet.

use crate::kernel::execution_host::ignore_unwind;

/// Hands out the values of a [`DropOneByOne`](super::DropOneByOne). It drops what nobody has taken
/// one value at a time, and keeps the panic of each drop inside.
#[derive(Debug)]
pub struct OneByOne<I: Iterator>(I);

impl<I: Iterator> OneByOne<I> {
  pub(super) const fn new(values: I) -> Self {
    Self(values)
  }
}

impl<I: Iterator> Iterator for OneByOne<I> {
  type Item = I::Item;

  fn next(&mut self) -> Option<I::Item> {
    self.0.next()
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    self.0.size_hint()
  }
}

impl<I: Iterator> Drop for OneByOne<I> {
  fn drop(&mut self) {
    for value in self.0.by_ref() {
      ignore_unwind(|| drop(value));
    }
  }
}
