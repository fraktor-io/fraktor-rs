// SPDX-License-Identifier: Apache-2.0

//! Supervisor actor hosting listeners and per-device proxy actors for [`super::TokioEdgeHub`].

use std::{collections::HashMap, mem};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::{ActorRef, WeakActorRef},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props, Terminated,
  },
  message::Message,
};
use tokio::{sync::oneshot, task::JoinSet};

use super::{device_proxy_actor::DeviceProxyActor, EdgeDeviceEvent, EdgeDeviceId, LookupDevice, TokioEdgeHub};
use crate::link::{LinkServer, SystemEnd};

/// Internal attach request sent by a listener task once a connection has been authenticated and
/// delivered its first `Handshake` frame.
pub(crate) struct HubAttach {
  pub(crate) device_id: EdgeDeviceId,
  pub(crate) reply: oneshot::Sender<WeakActorRef>,
}

/// Actor that owns all configured listeners and manages one child [`DeviceProxyActor`] per
/// authenticated [`EdgeDeviceId`].
pub(crate) struct HubActor {
  hub: TokioEdgeHub,
  servers: JoinSet<()>,
  proxies: HashMap<EdgeDeviceId, ActorRef>,
  by_path: HashMap<String, EdgeDeviceId>,
  next_generation: u64,
}

impl HubActor {
  pub(crate) fn new(hub: TokioEdgeHub) -> Self {
    Self { hub, servers: JoinSet::new(), proxies: HashMap::new(), by_path: HashMap::new(), next_generation: 0 }
  }

  fn on_attach(&mut self, attach: HubAttach, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let HubAttach { device_id, reply } = attach;
    let proxy = self.proxy_for(&device_id, context)?;
    let weak = proxy.downgrade();
    if reply.send(weak).is_ok() {
      if let Some(listener) = &self.hub.event_listener {
        listener.tell(EdgeDeviceEvent::Connected { device_id, proxy }, context.self_ref());
      }
    }
    Ok(())
  }

  fn proxy_for(&mut self, device_id: &EdgeDeviceId, context: &mut ActorContext<'_>) -> Result<ActorRef, ActorError> {
    if let Some(existing) = self.proxies.get(device_id) {
      if !existing.is_terminated() {
        return Ok(existing.clone());
      }
    }
    self.next_generation = self.next_generation.wrapping_add(1);
    let name = format!("device-{}", self.next_generation);
    let profile = self.hub.profile;
    let offline_policy = self.hub.offline_policy;
    let receiver = self.hub.receiver.clone();
    let disconnect_policy = self.hub.disconnect_policy;
    let props = Props::new(move || DeviceProxyActor::new(profile, offline_policy, receiver.clone(), disconnect_policy));
    let proxy = context.actor_of(props, &name).map_err(|error| ActorError::message(error.to_string()))?;
    context.watch(&proxy);
    let path = proxy.path().to_string_without_address();
    self.proxies.insert(device_id.clone(), proxy.clone());
    self.by_path.insert(path, device_id.clone());
    Ok(proxy)
  }

  fn on_lookup(&self, lookup: &LookupDevice, context: &ActorContext<'_>) {
    let found = self.proxies.get(lookup.device_id()).filter(|proxy| !proxy.is_terminated()).cloned();
    context.sender().tell(found, context.self_ref());
  }

  fn on_terminated(&mut self, terminated: &Terminated, context: &ActorContext<'_>) {
    let target = terminated.target();
    let path = target.path().to_string_without_address();
    if let Some(device_id) = self.by_path.remove(&path) {
      if self.proxies.get(&device_id).is_some_and(|current| current == target) {
        self.proxies.remove(&device_id);
      }
      if let Some(listener) = &self.hub.event_listener {
        listener.tell(EdgeDeviceEvent::Disconnected { device_id, proxy: target.clone() }, context.self_ref());
      }
    }
  }

  fn stop_servers(&mut self) {
    drop(mem::take(&mut self.servers));
    self.proxies.clear();
    self.by_path.clear();
  }
}

impl Actor for HubActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.try_into_inner::<HubAttach>() {
      | Ok(attach) => self.on_attach(attach, context),
      | Err(message) => {
        if let Some(lookup) = message.downcast_ref::<LookupDevice>() {
          self.on_lookup(lookup, context);
        } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
          self.on_terminated(terminated, context);
        } else {
          context.unhandled(message);
        }
        Ok(())
      },
    }
  }

  fn retains_message_during_receive(&self) -> bool {
    false
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let listeners =
      self.hub.listeners().ok_or_else(|| ActorError::message("the listeners of the gateway hub are closed"))?;
    if listeners.is_empty() {
      return Err(ActorError::message("the gateway hub has no listeners"));
    }
    let system = SystemEnd::of(&context.system()).map_err(|error| ActorError::message(error.to_string()))?;
    for entry in listeners {
      let server = LinkServer::for_hub(
        entry.listener,
        entry.tls,
        self.hub.profile,
        context.self_ref().downgrade(),
        self.hub.authenticator.clone(),
        system.clone(),
      );
      self.servers.spawn_on(server.run(), &self.hub.executor);
    }
    Ok(())
  }

  /// Keeps the listeners for the next instance.
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.stop_servers();
    Ok(())
  }

  fn post_stop_with_context(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stop_servers();
    self.hub.release_listeners();
    Ok(())
  }
}
