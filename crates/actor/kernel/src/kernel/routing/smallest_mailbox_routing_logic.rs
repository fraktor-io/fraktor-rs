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

//! Routing logic that prefers the routee with the fewest queued messages.

use fraktor_actor_kernel_domain::routing::{
  MailboxReading, RouteeMailboxLoad, SmallestMailboxChoice, SmallestMailboxScan,
};

use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{RandomRoutingLogic, Routee, RoutingLogic};

#[cfg(test)]
#[path = "smallest_mailbox_routing_logic_test.rs"]
mod tests;

const FALLBACK_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// Routing logic that selects the routee with the smallest mailbox using a
/// worst-case two-pass scan.
///
/// Mirrors `org.apache.pekko.routing.SmallestMailboxRoutingLogic`. Pass 1
/// looks for an idle routee with an empty mailbox (score `0`, returned
/// immediately) without counting queue depth. Pass 2 inspects exact queue
/// counts for non-empty mailboxes. A stopped routee scores `0` as the empty
/// dead-letter mailbox of a stopped Pekko actor does. If the winning candidate
/// is already terminated, a random routee is chosen from the full slice
/// instead.
#[derive(Debug)]
pub struct SmallestMailboxRoutingLogic {
  fallback: RandomRoutingLogic,
}

impl SmallestMailboxRoutingLogic {
  /// Creates a new `SmallestMailboxRoutingLogic`.
  pub const fn new() -> Self {
    Self { fallback: RandomRoutingLogic::with_seed(FALLBACK_SEED) }
  }

  fn select_next<'a>(&self, message: &Message, targets: &'a [Routee]) -> SelectedRoutee<'a> {
    let mut scan = SmallestMailboxScan::new();
    for deep in [false, true] {
      for (index, target) in targets.iter().enumerate() {
        if scan.offer(index, mailbox_load(target, deep)) {
          return SelectedRoutee::One(target);
        }
      }
    }

    let proposal_terminated = scan.proposal().is_some_and(|index| is_terminated(&targets[index]));
    match scan.settle(proposal_terminated) {
      | SmallestMailboxChoice::Routee(index) => SelectedRoutee::One(&targets[index]),
      | SmallestMailboxChoice::AnyRoutee => self.fallback.select(message, targets),
      | SmallestMailboxChoice::NoRoutee => SelectedRoutee::None,
    }
  }
}

impl Default for SmallestMailboxRoutingLogic {
  fn default() -> Self {
    Self::new()
  }
}

impl RoutingLogic for SmallestMailboxRoutingLogic {
  fn select<'a>(&self, message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      SelectedRoutee::None
    } else {
      self.select_next(message, routees)
    }
  }
}

/// Reads a routee's mailbox for one pass. The count is taken only when the
/// reading asks for it, in the second (`deep`) pass.
fn mailbox_load(routee: &Routee, deep: bool) -> RouteeMailboxLoad {
  let Routee::ActorRef(actor_ref) = routee else {
    return MailboxReading::new(false, false, false, false).load(deep, 0);
  };
  let reading = MailboxReading::new(
    actor_ref.mailbox_is_closed(),
    actor_ref.mailbox_is_suspended(),
    actor_ref.is_processing_message(),
    actor_ref.has_mailbox_messages(),
  );
  let count = if reading.counts_messages(deep) {
    i64::try_from(actor_ref.mailbox_message_count()).unwrap_or(i64::MAX)
  } else {
    0
  };
  reading.load(deep, count)
}

fn is_terminated(routee: &Routee) -> bool {
  match routee {
    | Routee::ActorRef(actor_ref) => actor_ref.mailbox_is_closed(),
    | Routee::ActorSelection(_) | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => false,
  }
}
