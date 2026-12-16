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

//! Keep partial replies local to one departure.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext},
  message::Message,
};

use super::{Fetch, Keys, ReadyToLeaveHome, Wallet};

pub(super) struct Session {
  who: String,
  requester: ActorRef,
  cabinet: ActorRef,
  drawer: ActorRef,
  keys: Option<Keys>,
  wallet: Option<Wallet>,
}

impl Session {
  pub(super) fn new(who: String, requester: ActorRef, cabinet: ActorRef, drawer: ActorRef) -> Self {
    Self { who, requester, cabinet, drawer, keys: None, wallet: None }
  }

  fn ready_to_leave(&self) -> Option<ReadyToLeaveHome> {
    let keys = self.keys.as_ref()?;
    let wallet = self.wallet.as_ref()?;
    Some(ReadyToLeaveHome { who: self.who.clone(), keys: keys.clone(), wallet: wallet.clone() })
  }
}

impl Actor for Session {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.tell(&self.cabinet, Fetch::Keys(self.who.clone()));
    ctx.tell(&self.drawer, Fetch::Wallet(self.who.clone()));
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(keys) = message.downcast_ref::<Keys>() {
      self.keys = Some(keys.clone());
    } else if let Some(wallet) = message.downcast_ref::<Wallet>() {
      self.wallet = Some(wallet.clone());
    }
    if let Some(ready) = self.ready_to_leave() {
      ctx.tell(&self.requester, ready);
      let child = ctx.self_ref();
      ctx.stop(&child);
    }
    Ok(())
  }
}
