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

use alloc::vec::Vec;

use crate::kernel::{
  actor::actor_ref::ActorRef,
  dispatch::{RestartCause, SystemMessage},
  drop_one_by_one::DropOneByOne,
};

#[cfg(test)]
#[path = "supervision_sends_test.rs"]
mod tests;

/// The system messages a supervision decision sends to the children it
/// concerns, in the order it sends them. The executor delivers them as they
/// stand.
use alloc::vec;
pub(in super::super) struct SupervisionSends {
  sends: DropOneByOne<Vec<(ActorRef, SystemMessage)>>,
}

impl SupervisionSends {
  /// Suspends every one of `children` except those in `spared`, in the
  /// order given (Pekko's `suspendChildren(exceptFor)`).
  pub(in super::super) fn suspend(children: Vec<ActorRef>, spared: &[ActorRef]) -> Self {
    let sends = children
      .into_iter()
      .filter(|child| !spared.contains(child))
      .map(|child| (child, SystemMessage::Suspend))
      .collect();
    Self::in_order(sends)
  }

  /// Resumes every one of `children`, in the order given; only
  /// `perpetrator`, the child whose failure is being resumed, gets `cause`
  /// (Pekko's `faultResume` and `resumeChildren(causedByFailure, perp)`).
  pub(in super::super) fn resume(
    children: Vec<ActorRef>,
    perpetrator: Option<&ActorRef>,
    cause: Option<&RestartCause>,
  ) -> Self {
    let sends = children
      .into_iter()
      .map(|child| {
        let cause = if perpetrator == Some(&child) { cause.cloned() } else { None };
        (child, SystemMessage::Resume { cause })
      })
      .collect();
    Self::in_order(sends)
  }

  /// Resumes the failed `child` with the `cause` of its failure.
  pub(in super::super) fn resume_failed(child: &ActorRef, cause: RestartCause) -> Self {
    Self::in_order(vec![(child.clone(), SystemMessage::Resume { cause: Some(cause) })])
  }

  /// Wraps sends that a decision has already put in order.
  pub(in super::super) fn in_order(sends: Vec<(ActorRef, SystemMessage)>) -> Self {
    Self { sends: DropOneByOne(sends) }
  }

  /// The sends, in order.
  pub(in super::super) fn into_sends(self) -> DropOneByOne<Vec<(ActorRef, SystemMessage)>> {
    self.sends
  }
}
