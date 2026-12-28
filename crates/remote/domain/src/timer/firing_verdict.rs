// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The verdict on one firing of a keyed timer (`TimerGraphStageLogic.onInternalTimer`,
//! `GraphStage.scala:1966-1976`).

/// What a firing that the scheduler has sent does when it arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FiringVerdict {
  /// The key was cancelled or scheduled again after the firing was sent.
  Stale,
  /// The timer fires, and the key is free again.
  Last,
  /// The timer fires, and it fires again later.
  Repeats,
}

impl FiringVerdict {
  /// Judges the firing of the schedule `fired`, while the key belongs to the schedule `active`.
  #[must_use]
  pub const fn of(active: Option<u64>, fired: u64, repeating: bool) -> Self {
    match active {
      | Some(active) if active == fired => {
        if repeating {
          Self::Repeats
        } else {
          Self::Last
        }
      },
      | _ => Self::Stale,
    }
  }
}
