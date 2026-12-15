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

//! Parent actor for concurrent departures.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use super::{LeaveHome, Session};

/// Starts a fresh anonymous child for each [`LeaveHome`] request.
pub struct Home {
  cabinet: ActorRef,
  drawer: ActorRef,
}

impl Home {
  /// Both collaborators reply directly to the child that asks them.
  pub fn new(cabinet: ActorRef, drawer: ActorRef) -> Self {
    Self { cabinet, drawer }
  }
}

impl Actor for Home {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(LeaveHome(who)) = message.downcast_ref::<LeaveHome>() {
      let who = who.clone();
      let requester = ctx.sender();
      let cabinet = self.cabinet.clone();
      let drawer = self.drawer.clone();
      ctx.actor_of_anonymous(Props::new(move || {
        Session::new(who.clone(), requester.clone(), cabinet.clone(), drawer.clone())
      }));
    }
    Ok(())
  }
}
