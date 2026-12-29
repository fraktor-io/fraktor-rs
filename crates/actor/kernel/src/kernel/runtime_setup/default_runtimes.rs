// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The runtimes that a binary links as defaults.

#[cfg(not(any(target_os = "none", target_os = "unknown")))]
use linkme::distributed_slice;

use crate::kernel::runtime_setup::RuntimeSource;
use crate::kernel::sync::Arc;

/// Makes the runtime of a system whose caller chose none.
///
/// A crate that is linked into the binary registers a runtime here with
/// `#[linkme::distributed_slice(DEFAULT_RUNTIMES)]`. A binary has at most one: with
/// more, a system whose caller chose none is refused.
///
/// A target without an operating system has no defaults, because the host that
/// drives a system there belongs to the application.
#[cfg(not(any(target_os = "none", target_os = "unknown")))]
#[distributed_slice]
pub static DEFAULT_RUNTIMES: [fn() -> Arc<dyn RuntimeSource>];

/// Returns the default runtimes of the binary.
pub(super) fn linked() -> &'static [fn() -> Arc<dyn RuntimeSource>] {
  #[cfg(not(any(target_os = "none", target_os = "unknown")))]
  let sources = DEFAULT_RUNTIMES.static_slice();
  #[cfg(any(target_os = "none", target_os = "unknown"))]
  let sources = &[];
  sources
}
