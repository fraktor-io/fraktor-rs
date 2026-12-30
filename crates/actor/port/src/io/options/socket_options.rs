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

//! The options of a socket in the order in which they are applied.

use alloc::vec::Vec;

use super::{OptionPhase, SocketOption};

#[cfg(test)]
#[path = "socket_options_test.rs"]
mod tests;

/// The options of a socket in the order in which they are applied. An option may be there more than once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SocketOptions(Vec<SocketOption>);

impl SocketOptions {
  /// The options that are applied in `phase`, in their order.
  pub fn in_phase(&self, phase: OptionPhase) -> impl Iterator<Item = SocketOption> + '_ {
    let phase = phase.into_domain();
    self.0.iter().copied().filter(move |option| option.kind().applies_in(phase))
  }
}

impl<O: Into<SocketOption>> FromIterator<O> for SocketOptions {
  fn from_iter<I: IntoIterator<Item = O>>(options: I) -> Self {
    Self(options.into_iter().map(Into::into).collect())
  }
}
