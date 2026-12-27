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

//! What the provider, its references and its caches share (`RemoteActorRefProvider.scala:524-707`).

use alloc::{
  boxed::Box,
  string::{String, ToString},
};
use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{ActorRef, RemoteRefEndpoint},
    actor_ref_provider::{ActorRefProvider, LocalActorRefProvider},
    actor_system::WeakActorSystem,
    address::AddressDisplay,
    dead_letter::DeadLetter,
    logging::{Error, LogClass, LogLevel, LogPublisher},
    supervision::{ActorError, FailureCause},
  },
  dispatch::SystemMessage,
  message::Message,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::remote_provider::{
  AddressMatch, ExternalAddressRoute, PathText, ResolveRoute, RootGuardianRoute, StartupPolicy,
};

use super::{
  provider_remote_endpoint::ProviderRemoteEndpoint,
  provider_start::ProviderStart,
  refused_address::RefusedAddress,
  resolve_cache_pool::ResolveCachePool,
  transport::{RemoteTransport, RemoteTransportError},
  RemoteSettings,
};
use crate::kernel::sync::Arc;

/// The state of a provider. The references and the caches that it hands out refer to it weakly.
pub(super) struct ProviderInternals {
  pub(super) local: LocalActorRefProvider,
  pub(super) settings: RemoteSettings,
  pub(super) policy: StartupPolicy,
  /// Known since `init`. It does not keep the system alive, which owns the provider.
  pub(super) system: spin::Once<WeakActorSystem>,
  pub(super) transport: spin::Once<Arc<dyn RemoteTransport>>,
  pub(super) start: spin::Once<ProviderStart>,
  cache: ResolveCachePool,
}

/// What an address leads to, with what a reference there needs or why there is none.
type Judged = (AddressMatch, Result<Address, RefusedAddress>);

impl ProviderInternals {
  pub(super) fn new(local: LocalActorRefProvider, settings: RemoteSettings) -> Self {
    Self {
      local,
      policy: settings.startup_policy(),
      settings,
      system: spin::Once::new(),
      transport: spin::Once::new(),
      start: spin::Once::new(),
      cache: ResolveCachePool::new(),
    }
  }

  pub(super) fn log(&self) -> Option<LogPublisher> {
    let events = self.system.get()?.event_stream()?;
    Some(LogPublisher::new(&events, "RemoteActorRefProvider", LogClass::new(0)))
  }

  fn log_line(&self, level: LogLevel, template: &str, args: &[&dyn fmt::Display]) {
    if let Some(log) = self.log() {
      log.log(level, template, args);
    }
  }

  /// The transport, once the provider has made it.
  pub(super) fn running_transport(&self) -> Result<&Arc<dyn RemoteTransport>, RemoteTransportError> {
    self.transport.get().ok_or_else(|| RemoteTransportError::new(String::from("The remote transport has not started")))
  }

  pub(super) fn remote_watcher(&self) -> Option<&ActorRef> {
    self.start.get()?.remote_watcher.as_ref()
  }

  /// `hasAddress`: the local address answers before the transport is asked (`:681-682`).
  fn has_address(&self, address: &Address) -> bool {
    address == self.local.default_address()
      || self.transport.get().is_some_and(|transport| transport.addresses().contains(address))
  }

  /// Finds what `path` leads to, in the order in which Pekko asks the transport and checks the path.
  ///
  /// `local_address` is the address of this system towards the other one, when the caller knows it.
  fn judge(&self, path: &ActorPath, local_address: Option<&Address>) -> Judged {
    let address = path.root().address();
    if self.has_address(address) {
      return (AddressMatch::decide(true, true, true, true), Ok(self.local.default_address().clone()));
    }
    let known = match local_address {
      | Some(known) => Ok(known.clone()),
      | None => self.running_transport().and_then(|transport| transport.local_address_for_remote(address)),
    };
    let has_host = !address.has_local_scope();
    let is_accepted = self.settings.artery.accepts_protocol(address.protocol());
    let verdict = AddressMatch::decide(false, known.is_ok(), has_host, is_accepted);
    let known = known.map_err(RefusedAddress::NoLocalAddress).and_then(|known| {
      if !has_host {
        Err(RefusedAddress::local_scope(path))
      } else if !is_accepted {
        Err(RefusedAddress::wrong_protocol(path, &self.settings))
      } else {
        Ok(known)
      }
    });
    (verdict, known)
  }

  fn remote_reference(self: &Arc<Self>, path: ActorPath, local_address: Address) -> ActorRef {
    let endpoint = ProviderRemoteEndpoint::new(Arc::downgrade(self), local_address);
    ActorRef::for_remote_endpoint(path, &self.local, Arc::from(Box::new(endpoint) as Box<dyn RemoteRefEndpoint>))
  }

  /// `rootGuardianAt` (`:524-541`).
  pub(super) fn root_guardian_at(self: &Arc<Self>, address: &Address) -> ActorRef {
    let path = ActorPath::from_root(RootActorPath::new(address.clone()));
    let (verdict, known) = self.judge(&path, None);
    match (RootGuardianRoute::decide(verdict), known) {
      | (RootGuardianRoute::RootGuardian, _) => self.local.root_guardian(),
      | (RootGuardianRoute::Remote, Ok(local_address)) => self.remote_reference(path, local_address),
      | (_, known) => {
        if let (Err(refusal), Some(log)) = (known, self.log()) {
          log.error(Arc::new(refusal), "No root guardian at [{}]", &[AddressDisplay::new(address)]);
        }
        self.local.empty_ref(path)
      },
    }
  }

  /// `resolveActorRef(path: String)`: through a cache of the paths that were asked for lately (`:573-582`).
  pub(super) fn resolve_cached(self: &Arc<Self>, path: &str) -> ActorRef {
    self.cache.resolve(path, Arc::downgrade(self))
  }

  /// `internalResolveActorRef` (`:588-615`).
  pub(super) fn resolve_text(self: &Arc<Self>, text: &str) -> ActorRef {
    self.resolve(text, None)
  }

  /// `resolveActorRefWithLocalAddress` (`:547-571`).
  pub(super) fn resolve_towards(self: &Arc<Self>, text: &str, local_address: &Address) -> ActorRef {
    self.resolve(text, Some(local_address))
  }

  fn resolve(self: &Arc<Self>, text: &str, local_address: Option<&Address>) -> ActorRef {
    let Some(path) = ActorPath::from_string(text) else {
      return self.reference(ResolveRoute::of_text(PathText::Invalid), &text, None);
    };
    if path == ActorRef::ignore().path() {
      return self.reference(ResolveRoute::of_text(PathText::Ignore), &text, None);
    }
    let (verdict, known) = self.judge(&path, local_address);
    self.reference(ResolveRoute::of_text(PathText::Path(verdict)), &text, Some((path, known)))
  }

  /// `resolveActorRef(path: ActorPath)` (`:617-634`).
  pub(super) fn resolve_path(self: &Arc<Self>, path: &ActorPath) -> ActorRef {
    let (verdict, known) = self.judge(path, None);
    self.reference(ResolveRoute::of_path(verdict), path, Some((path.clone(), known)))
  }

  fn reference(
    self: &Arc<Self>,
    route: ResolveRoute,
    text: &dyn fmt::Display,
    place: Option<(ActorPath, Result<Address, RefusedAddress>)>,
  ) -> ActorRef {
    match (route, place) {
      | (ResolveRoute::Ignore, _) => ActorRef::ignore(),
      | (ResolveRoute::Local, Some((path, _))) => self.local.resolve_elements(&path),
      | (ResolveRoute::Remote, Some((path, Ok(local_address)))) => self.remote_reference(path, local_address),
      | (_, Some((path, known))) => {
        if let Err(refusal) = known {
          self.log_line(LogLevel::Warning, "Error while resolving ActorRef [{}] due to [{}]", &[text, &refusal]);
        }
        self.local.empty_ref(path)
      },
      | (_, None) => {
        let template = "Resolve (deserialization) of unknown (invalid) path [{}], using deadLetters.";
        self.log_line(LogLevel::Debug, template, &[text]);
        self.local.dead_letters()
      },
    }
  }

  /// `getExternalAddressFor` (`:654-662`).
  pub(super) fn external_address_for(&self, address: &Address) -> Option<Address> {
    let is_own = self.has_address(address);
    let (has_host, has_port) = (address.host().is_some(), address.port().is_some());
    let known = if is_own || !has_host || !has_port {
      None
    } else {
      self.transport.get().and_then(|transport| transport.local_address_for_remote(address).ok())
    };
    match ExternalAddressRoute::decide(is_own, has_host, has_port, known.is_some()) {
      | ExternalAddressRoute::Local => Some(self.local.default_address().clone()),
      | ExternalAddressRoute::OfTransport => known,
      | ExternalAddressRoute::Unreachable => None,
    }
  }

  /// `warnIfUnsafeDeathwatchWithoutCluster` (`:397-407`).
  pub(super) fn report_dropped_watch(&self, watchee: &ActorRef, watcher: &ActorRef) {
    let level = if self.policy.warns_of_dropped_use { LogLevel::Warning } else { LogLevel::Debug };
    self.log_line(level, "Dropped remote Watch: disabled for [{} -> {}]", &[watcher, watchee]);
  }

  fn publish_swallowed(&self, error: RemoteTransportError, recipient: &ActorRef) {
    if let Some(events) = self.system.get().and_then(WeakActorSystem::event_stream) {
      let cause = FailureCause::from_actor_error(ActorError::from(error));
      let source = recipient.path().to_string();
      events.publish(Error::with_failure_cause(&cause, source, 0, "swallowing exception during message send"));
    }
  }

  /// `handleException` of a message (`:766-774`).
  pub(super) fn swallow(&self, error: RemoteTransportError, recipient: &ActorRef, message: Message, sender: ActorRef) {
    self.publish_swallowed(error, recipient);
    let Some(dead_letters) = recipient.provider_dead_letters() else {
      return;
    };
    let sender = if sender.is_no_sender() { dead_letters.clone() } else { sender };
    let letter = DeadLetter::from_message(message, sender, dead_letters.clone());
    dead_letters.tell(letter, dead_letters.no_sender());
  }

  /// `handleException` of a system message. The dead letters tell the watcher of a `Watch` that the actor is
  /// gone, and ignore an `Unwatch` (`:766-774`, `ActorRef.scala:671, 717-724`).
  pub(super) fn swallow_system_message(
    &self,
    error: RemoteTransportError,
    recipient: &ActorRef,
    message: SystemMessage,
  ) {
    match message {
      | SystemMessage::Watch { watchee, watcher } => {
        self.publish_swallowed(error, recipient);
        watcher.send_death_watch_notification(&watchee, false, false);
      },
      | SystemMessage::Unwatch { .. } => self.publish_swallowed(error, recipient),
      | other => self.swallow(error, recipient, Message::new(other), recipient.no_sender()),
    }
  }

  /// The text of the address, for a provider that may not have started yet (`:696-704`).
  pub(super) fn address_string(&self) -> String {
    self.start.get().map_or_else(|| self.local.address_string(), |start| start.address_string.clone())
  }
}
