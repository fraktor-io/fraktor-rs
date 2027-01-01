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

//! Puts the responses to writes into the order of the requests.

mod desequenced;

use alloc::collections::BTreeMap;

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_persistence_domain::journal::ResponseOrder;

pub(super) use desequenced::Desequenced;

/// The child of a journal that holds a response back until all earlier ones are
/// sent (`AsyncWriteJournal.scala:576-600`).
pub(super) struct Resequencer {
  order: ResponseOrder,
  delayed: DropOneByOne<BTreeMap<u64, Desequenced>>,
}

impl Resequencer {
  pub(super) const fn new() -> Self {
    Self { order: ResponseOrder::new(), delayed: DropOneByOne(BTreeMap::new()) }
  }

  fn resequence(&mut self, response: Desequenced) {
    let mut next = Some(response);
    while let Some(response) = next {
      if let Some(order) = self.order.deliver(response.number) {
        self.order = order;
        response.send();
      } else {
        self.delayed.insert(response.number, response);
      }
      next = self.order.awaited().and_then(|number| self.delayed.remove(&number));
    }
  }
}

impl Actor for Resequencer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Desequenced>() {
      | Some(response) => self.resequence(response.clone()),
      | None => context.unhandled(message),
    }
    Ok(())
  }
}
