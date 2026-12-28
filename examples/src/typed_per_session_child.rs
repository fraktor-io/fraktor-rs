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

//! Per-session child actor pattern that spawns an anonymous child per request to
//! collect replies from multiple collaborators and stop once complete.

mod get_keys;
mod get_wallet;
mod home_command;
mod keys;
mod ready_to_leave_home;
mod session_message;
mod wallet;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
pub use get_keys::GetKeys;
pub use get_wallet::GetWallet;
pub use home_command::HomeCommand;
pub use keys::Keys;
pub use ready_to_leave_home::ReadyToLeaveHome;
pub use session_message::SessionMessage;
pub use wallet::Wallet;

/// Actor that hands out [`Keys`] on request.
pub fn key_cabinet() -> Behavior<GetKeys> {
  Behaviors::receive_message(|GetKeys { reply_to, .. }| {
    reply_to.tell(Keys);
    Behaviors::same()
  })
}

/// Actor that hands out a [`Wallet`] on request.
pub fn drawer() -> Behavior<GetWallet> {
  Behaviors::receive_message(|GetWallet { reply_to, .. }| {
    reply_to.tell(Wallet);
    Behaviors::same()
  })
}

/// Parent actor that owns `key-cabinet` and `drawer` and spawns an anonymous
/// per-session child for each [`HomeCommand::LeaveHome`] request.
pub fn home() -> Behavior<HomeCommand> {
  Behaviors::setup(|ctx| {
    let key_cabinet = ctx.spawn(key_cabinet(), "key-cabinet");
    let drawer = ctx.spawn(drawer(), "drawer");

    Behaviors::receive(move |ctx, command| match command {
      | HomeCommand::LeaveHome { who, reply_to } => {
        let _session = ctx.spawn_anonymous(prepare_to_leave_home(who, reply_to, key_cabinet.clone(), drawer.clone()));
        Behaviors::same()
      },
    })
  })
}

/// Per-session child behavior that requests [`Keys`] and [`Wallet`], combines
/// both replies into [`ReadyToLeaveHome`], and stops itself.
pub fn prepare_to_leave_home(
  who_is_leaving: String,
  reply_to: ActorRef<ReadyToLeaveHome>,
  key_cabinet: ActorRef<GetKeys>,
  drawer: ActorRef<GetWallet>,
) -> Behavior<SessionMessage> {
  Behaviors::setup(move |ctx| {
    let keys_reply = ctx.message_adapter(SessionMessage::Keys);
    let wallet_reply = ctx.message_adapter(SessionMessage::Wallet);

    key_cabinet.tell(GetKeys { whose_keys: who_is_leaving.clone(), reply_to: keys_reply });
    drawer.tell(GetWallet { whose_wallet: who_is_leaving.clone(), reply_to: wallet_reply });

    collect_items(who_is_leaving.clone(), reply_to.clone(), None, None)
  })
}

fn collect_items(
  who_is_leaving: String,
  reply_to: ActorRef<ReadyToLeaveHome>,
  keys: Option<Keys>,
  wallet: Option<Wallet>,
) -> Behavior<SessionMessage> {
  Behaviors::receive_message(move |message| {
    let (next_keys, next_wallet) = match message {
      | SessionMessage::Keys(received_keys) => (Some(received_keys), wallet),
      | SessionMessage::Wallet(received_wallet) => (keys, Some(received_wallet)),
    };

    match (next_keys, next_wallet) {
      | (Some(collected_keys), Some(collected_wallet)) => {
        reply_to.tell(ReadyToLeaveHome { who: who_is_leaving.clone(), keys: collected_keys, wallet: collected_wallet });
        Behaviors::stopped()
      },
      | (pending_keys, pending_wallet) => {
        collect_items(who_is_leaving.clone(), reply_to.clone(), pending_keys, pending_wallet)
      },
    }
  })
}
