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

//! Pure rule by which a worker of the fork-join pool chooses among the queues
//! that are not its own.
//!
//! Mirrors the choice in `nextForeign` and `nextInTurn` of
//! `crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt`.

/// The place of the worker `peer` among those whose tasks are equally old, for
/// a worker that last took a task from `served`. The smallest place comes first,
/// so the workers after `served` go before the ones up to it.
#[inline]
const fn turn_of(peer: usize, served: usize) -> (bool, usize) {
  (peer <= served, peer)
}

/// Whether the queue `candidate` is served before the queue `chosen`, for a
/// worker that last took a task from the worker `served`.
///
/// A queue is the stamp of its oldest task and the worker it belongs to, or
/// `None` for the queue of the tasks from outside. The older task goes first.
/// Among equally old ones the outside queue goes before every worker, and the
/// workers take turns, so that none of them waits for good.
#[inline]
#[must_use]
pub const fn is_served_before(candidate: (u64, Option<usize>), chosen: (u64, Option<usize>), served: usize) -> bool {
  if candidate.0 != chosen.0 {
    return candidate.0 < chosen.0;
  }
  match (candidate.1, chosen.1) {
    | (Some(peer), Some(other)) => {
      let (peer_wraps, peer) = turn_of(peer, served);
      let (other_wraps, other) = turn_of(other, served);
      if peer_wraps == other_wraps {
        peer < other
      } else {
        other_wraps
      }
    },
    | (None, Some(_)) => true,
    | (_, None) => false,
  }
}
