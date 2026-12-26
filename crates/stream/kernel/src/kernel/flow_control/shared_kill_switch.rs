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

//! A kill switch shared by any number of flows (`SharedKillSwitch`, `KillSwitch.scala:257-321`).

use alloc::string::String;
use core::fmt;

use super::{KillSwitch, SharedKillSwitchBidi, SharedKillSwitchFlow, TerminationSignal};
use crate::kernel::{error::StreamError, sync::Arc};

/// Ends every flow it handed out with [`flow`](Self::flow), including flows materialized
/// after it was triggered (`KillSwitches.shared`).
#[derive(Clone)]
pub struct SharedKillSwitch {
  name: Arc<String>,
  signal: Arc<TerminationSignal>,
}

impl SharedKillSwitch {
  pub(crate) fn new(name: impl Into<String>) -> Self {
    Self { name: Arc::new(name.into()), signal: Arc::new(TerminationSignal::new()) }
  }

  /// Returns the name given to the switch.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns a reusable flow controlled by this switch; its materialized value is this switch
  /// (`flow`, `KillSwitch.scala:286-288`).
  #[must_use]
  pub fn flow<T: Send + 'static>(&self) -> SharedKillSwitchFlow<T> {
    SharedKillSwitchFlow::new(self.clone())
  }

  /// Returns a reusable bidirectional stage controlled by this switch; its materialized value is
  /// this switch (`flowBidi`, matching `KillSwitch.scala:286-297`).
  #[must_use]
  pub fn flow_bidi<T1: Send + 'static, T2: Send + 'static>(&self) -> SharedKillSwitchBidi<T1, T2> {
    SharedKillSwitchBidi::new(self.clone())
  }

  pub(crate) fn signal_arc(&self) -> Arc<TerminationSignal> {
    self.signal.clone()
  }

  /// Returns the signal shared with the flows.
  #[must_use]
  pub fn termination_signal(&self) -> &TerminationSignal {
    &self.signal
  }
}

impl KillSwitch for SharedKillSwitch {
  fn shutdown(&self) {
    self.signal.try_complete(Ok(()));
  }

  fn abort(&self, error: StreamError) {
    self.signal.try_complete(Err(error));
  }
}

impl PartialEq for SharedKillSwitch {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.signal, &other.signal)
  }
}

impl Eq for SharedKillSwitch {}

impl fmt::Display for SharedKillSwitch {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "KillSwitch({})", self.name)
  }
}

impl fmt::Debug for SharedKillSwitch {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(self, f)
  }
}
