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

//! Which worker gets a message, and which of its messages a confirmation reaches.

/// The decisions about the workers of a work pulling producer controller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkPullingWorker;

impl WorkPullingWorker {
  /// Whether a worker can get a message. A worker that was chosen for a message which the durable
  /// queue still stores cannot (`WorkPullingProducerControllerImpl.scala:398-405`).
  #[must_use]
  pub const fn is_eligible(has_demand: bool, is_preselected: bool) -> bool {
    has_demand && !is_preselected
  }

  /// Chooses one of `eligible` workers with the random number `draw`
  /// (`WorkPullingProducerControllerImpl.scala:406-411`).
  #[must_use]
  pub const fn choose(draw: u64, eligible: u64) -> Option<u64> {
    if eligible == 0 {
      None
    } else {
      Some(draw % eligible)
    }
  }

  /// Whether the confirmation of `confirmed` reaches the message that the worker has under
  /// `seq_nr` (`WorkPullingProducerControllerImpl.scala:503-506`).
  #[must_use]
  pub const fn is_confirmed(seq_nr: u64, confirmed: u64) -> bool {
    seq_nr <= confirmed
  }
}
