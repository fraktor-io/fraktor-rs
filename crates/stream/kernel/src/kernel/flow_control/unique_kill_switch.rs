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

//! The kill switch of one materialized flow (`UniqueKillSwitch`, `KillSwitch.scala:216-233`).

use core::fmt;

use super::{KillSwitch, TerminationSignal};
use crate::kernel::{error::StreamError, sync::Arc};

/// Ends the one flow it was created with (`KillSwitches.single`).
#[derive(Clone)]
pub struct UniqueKillSwitch {
  signal: Arc<TerminationSignal>,
}

impl UniqueKillSwitch {
  pub(crate) const fn new(signal: Arc<TerminationSignal>) -> Self {
    Self { signal }
  }

  /// Returns the signal shared with the flow.
  #[must_use]
  pub fn termination_signal(&self) -> &TerminationSignal {
    &self.signal
  }
}

impl KillSwitch for UniqueKillSwitch {
  fn shutdown(&self) {
    self.signal.try_complete(Ok(()));
  }

  fn abort(&self, error: StreamError) {
    self.signal.try_complete(Err(error));
  }
}

impl PartialEq for UniqueKillSwitch {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.signal, &other.signal)
  }
}

impl Eq for UniqueKillSwitch {}

impl fmt::Debug for UniqueKillSwitch {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "SingleKillSwitch({:p})", Arc::as_ptr(&self.signal))
  }
}
