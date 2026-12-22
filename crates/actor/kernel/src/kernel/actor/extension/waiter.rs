// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A caller waiting for one weak extension registration.

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_port::{CompletionSignal, WakeSignal};

use super::ExtensionError;

pub(crate) enum ExtensionWaiter {
  Bounded { signal: Box<dyn WakeSignal>, timeout: Duration },
  UntilCompletion(Box<dyn CompletionSignal>),
}

impl ExtensionWaiter {
  pub(crate) fn notify(&self) {
    match self {
      | Self::Bounded { signal, .. } => signal.notify(),
      | Self::UntilCompletion(signal) => signal.notify(),
    }
  }

  pub(crate) fn wait(&self) -> Result<(), ExtensionError> {
    match self {
      | Self::Bounded { signal, timeout } => {
        signal.wait(*timeout).then_some(()).ok_or_else(|| ExtensionError::creation_timed_out(*timeout))
      },
      | Self::UntilCompletion(signal) => {
        signal.wait();
        Ok(())
      },
    }
  }
}
