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

//! Writes that a connection takes or refuses together.

use alloc::vec;
use alloc::vec::Vec;

use super::Write;

/// Writes that a connection takes or refuses together, and sends one after the other.
///
/// Mirrors `Tcp.WriteCommand`: one element is a `Write`, and more of them are a `CompoundWrite`. Nothing
/// of another writer comes between the elements.
#[derive(Clone, Debug)]
pub struct WriteCommand(Vec<Write>);

impl WriteCommand {
  /// The writes in their order.
  #[must_use]
  pub fn elements(&self) -> &[Write] {
    &self.0
  }
}

impl From<Write> for WriteCommand {
  fn from(write: Write) -> Self {
    Self(vec![write])
  }
}

impl FromIterator<Write> for WriteCommand {
  fn from_iter<I: IntoIterator<Item = Write>>(writes: I) -> Self {
    Self(writes.into_iter().collect())
  }
}
