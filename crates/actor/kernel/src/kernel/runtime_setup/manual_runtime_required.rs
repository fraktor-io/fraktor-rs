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

//! The refusal of a caller that drives a system which runs itself.

use alloc::string::String;
use core::error::Error;
use core::fmt;

/// A caller tried to drive an actor system whose runtime
/// [runs it](crate::kernel::runtime_setup::PreparedBoundary::running_itself).
///
/// Pekko has no counterpart, because no caller drives a system there
/// (`Dispatcher.scala:146`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManualRuntimeRequired {
  system_name: String,
}

impl ManualRuntimeRequired {
  pub(crate) const fn new(system_name: String) -> Self {
    Self { system_name }
  }
}

impl fmt::Display for ManualRuntimeRequired {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      formatter,
      "the actor system {} runs on the threads of its runtime, so no caller drives it: wait for what it does \
       instead, or create it with ManualRuntimeSetup to drive it by hand",
      self.system_name
    )
  }
}

impl Error for ManualRuntimeRequired {}
