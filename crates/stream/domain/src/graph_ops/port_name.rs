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

//! Name of a port, which the errors of a GraphDSL builder show (`Shape.scala:89,131`).

use core::{any::type_name, fmt};

#[cfg(test)]
#[path = "port_name_test.rs"]
mod tests;

/// The name of an inlet or an outlet, such as `IterableSource.out` or `Merge.in0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortName {
  owner: &'static str,
  port: &'static str,
  index: Option<usize>,
}

impl PortName {
  /// Names the port `port` of the stage `owner`: `<owner>.<port>`.
  #[must_use]
  pub const fn new(owner: &'static str, port: &'static str) -> Self {
    Self { owner, port, index: None }
  }

  /// Names one of several ports of the stage `owner`: `<owner>.<port><index>`.
  #[must_use]
  pub const fn numbered(owner: &'static str, port: &'static str, index: usize) -> Self {
    Self { owner, port, index: Some(index) }
  }

  /// Names port `index` of the `count` ports `port` of the stage `owner`, with a number if there are several.
  #[must_use]
  pub const fn among(owner: &'static str, port: &'static str, index: usize, count: usize) -> Self {
    if count > 1 {
      Self::numbered(owner, port, index)
    } else {
      Self::new(owner, port)
    }
  }

  /// Names port `index` of the `count` ports `port` that the stage type `S` has.
  ///
  /// Pekko writes the name of the stage into each port. Its usual form is the name of the class, without
  /// `Stage` at the end, and an index if there are several ports.
  #[must_use]
  pub fn of_stage<S: ?Sized>(port: &'static str, index: usize, count: usize) -> Self {
    let path = type_name::<S>();
    let path = path.split_once('<').map_or(path, |(path, _)| path);
    let name = path.rsplit_once("::").map_or(path, |(_, name)| name);
    let owner = name.strip_suffix("Stage").filter(|owner| !owner.is_empty()).unwrap_or(name);
    Self::among(owner, port, index, count)
  }

  /// Returns the name of the stage that has the port.
  #[must_use]
  pub const fn owner(self) -> &'static str {
    self.owner
  }
}

impl fmt::Display for PortName {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}.{}", self.owner, self.port)?;
    self.index.map_or(Ok(()), |index| write!(f, "{index}"))
  }
}
