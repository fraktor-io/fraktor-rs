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

//! Cache routee that keeps the entries routed to it.

use std::collections::HashMap;

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};

use super::{Entry, Evict, Get};

/// Stores entries, answers `Get` with `Option<String>`, and removes evicted keys.
#[derive(Default)]
pub struct Cache {
  cache: HashMap<String, String>,
}

impl Actor for Cache {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(entry) = message.downcast_ref::<Entry>() {
      self.cache.insert(entry.key.clone(), entry.value.clone());
    } else if let Some(get) = message.downcast_ref::<Get>() {
      let sender = ctx.sender();
      ctx.tell(&sender, self.cache.get(&get.key).cloned());
    } else if let Some(evict) = message.downcast_ref::<Evict>() {
      self.cache.remove(&evict.key);
    }
    Ok(())
  }
}
