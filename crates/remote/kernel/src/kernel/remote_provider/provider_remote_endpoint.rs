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

//! Where the messages to a remote reference go (`RemoteActorRefProvider.scala:766-813`).

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::{ActorRef, RemoteRefEndpoint},
  dispatch::SystemMessage,
  message::Message,
  sync::Weak,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::remote_provider::WatchRoute;

use super::{provider_internals::ProviderInternals, transport::RemoteTransportError, RemoteActorRef};
use crate::kernel::remote_watcher::{UnwatchRemote, WatchRemote};

/// Sends what a remote reference is told through the transport of its provider.
///
/// It does not keep the provider alive, whose caches hold references with this endpoint. A reference that
/// outlives its system drops what it is told: the dead letters and the log went with the system.
pub(super) struct ProviderRemoteEndpoint {
  provider: Weak<ProviderInternals>,
  local_address: Address,
}

impl ProviderRemoteEndpoint {
  pub(super) const fn new(provider: Weak<ProviderInternals>, local_address: Address) -> Self {
    Self { provider, local_address }
  }

  /// Passes `message` on, or to the watcher that speaks for all others (`:785-802`).
  fn route_watch(
    &self,
    provider: &ProviderInternals,
    recipient: &ActorRef,
    message: &SystemMessage,
  ) -> Result<(), RemoteTransportError> {
    let (is_watch, watchee, watcher) = match message {
      | SystemMessage::Watch { watchee, watcher } => (true, watchee, watcher),
      | SystemMessage::Unwatch { watchee, watcher } => (false, watchee, watcher),
      | _ => return self.pass_on(provider, recipient, message),
    };
    let remote_watcher = provider.remote_watcher();
    let is_by_remote_watcher = remote_watcher == Some(watcher);
    match WatchRoute::decide(is_watch, watchee == recipient, is_by_remote_watcher, remote_watcher.is_some()) {
      | WatchRoute::Wire => return self.pass_on(provider, recipient, message),
      | WatchRoute::RemoteWatcher => {
        let (watchee, watcher) = (watchee.clone(), watcher.clone());
        if let Some(remote_watcher) = remote_watcher {
          if is_watch {
            remote_watcher.tell(WatchRemote { watchee, watcher }, remote_watcher.no_sender());
          } else {
            remote_watcher.tell(UnwatchRemote { watchee, watcher }, remote_watcher.no_sender());
          }
        }
      },
      | WatchRoute::DropWithNotice => provider.report_dropped_watch(watchee, watcher),
      | WatchRoute::DropSilently => {},
    }
    Ok(())
  }

  fn pass_on(
    &self,
    provider: &ProviderInternals,
    recipient: &ActorRef,
    message: &SystemMessage,
  ) -> Result<(), RemoteTransportError> {
    let recipient = RemoteActorRef::new(recipient, &self.local_address);
    provider.running_transport()?.send_system_message(message, recipient)
  }
}

impl RemoteRefEndpoint for ProviderRemoteEndpoint {
  fn send(&self, recipient: &ActorRef, message: Message, sender: ActorRef) {
    let Some(provider) = self.provider.upgrade() else {
      return;
    };
    let named = (!sender.is_no_sender()).then_some(&sender);
    let sent = provider
      .running_transport()
      .and_then(|transport| transport.send(&message, named, RemoteActorRef::new(recipient, &self.local_address)));
    if let Err(error) = sent {
      provider.swallow(error, recipient, message, sender);
    }
  }

  fn send_system_message(&self, recipient: &ActorRef, message: SystemMessage) {
    let Some(provider) = self.provider.upgrade() else {
      return;
    };
    if let Err(error) = self.route_watch(&provider, recipient, &message) {
      provider.swallow_system_message(error, recipient, message);
    }
  }
}
