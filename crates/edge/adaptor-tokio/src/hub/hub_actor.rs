// SPDX-License-Identifier: Apache-2.0

//! Supervisor actor hosting listeners and per-device proxy actors for [`super::TokioEdgeHub`].

#[cfg(test)]
#[path = "hub_actor_test.rs"]
mod tests;

use std::{
  collections::HashMap,
  mem,
  sync::{atomic::AtomicU64, Arc},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::{ActorRef, WeakActorRef},
    logging::LogPublisher,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props, Terminated,
  },
  message::Message,
};
use tokio::{sync::oneshot, task::JoinSet};

use super::{
  device_proxy_actor::{DeviceProxyActor, ProxyRetire},
  EdgeDeviceEvent, EdgeDeviceId, LookupDevice, TokioEdgeHub,
};
use crate::link::{LinkServer, SystemEnd};

/// Internal attach request sent by a listener task once a connection has been authenticated and
/// delivered its first `Handshake` frame.
pub(crate) struct HubAttach {
  pub(crate) device_id: EdgeDeviceId,
  pub(crate) reply: oneshot::Sender<WeakActorRef>,
}

/// Proxy of one device, from its start until the hub has handled its end.
struct DeviceEntry {
  proxy: ActorRef,
  /// Number of connections that have been given the proxy. Each of them offers it one link.
  attached: u64,
  stopping: bool,
  /// Connections that came while the proxy was stopping. They get the next one.
  waiting: Vec<HubAttach>,
}

/// Actor that owns all configured listeners and manages one child [`DeviceProxyActor`] per
/// authenticated [`EdgeDeviceId`].
pub(crate) struct HubActor {
  hub: TokioEdgeHub,
  servers: JoinSet<()>,
  devices: HashMap<EdgeDeviceId, DeviceEntry>,
  by_path: HashMap<String, EdgeDeviceId>,
  next_generation: u64,
}

impl HubActor {
  pub(crate) fn new(hub: TokioEdgeHub) -> Self {
    Self { hub, servers: JoinSet::new(), devices: HashMap::new(), by_path: HashMap::new(), next_generation: 0 }
  }

  fn on_attach(&mut self, attach: HubAttach, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if !self.devices.contains_key(&attach.device_id) {
      let proxy = self.start_proxy(&attach.device_id, context)?;
      let entry = DeviceEntry { proxy, attached: 0, stopping: false, waiting: Vec::new() };
      self.devices.insert(attach.device_id.clone(), entry);
    }
    let Some(entry) = self.devices.get_mut(&attach.device_id) else {
      return Ok(());
    };
    if entry.stopping || entry.proxy.is_terminated() {
      entry.waiting.push(attach);
      return Ok(());
    }
    let HubAttach { device_id, reply } = attach;
    if reply.send(entry.proxy.downgrade()).is_ok() {
      entry.attached += 1;
      if let Some(listener) = &self.hub.event_listener {
        listener.tell(EdgeDeviceEvent::Connected { device_id, proxy: entry.proxy.clone() }, context.self_ref());
      }
    }
    Ok(())
  }

  fn start_proxy(&mut self, device_id: &EdgeDeviceId, context: &mut ActorContext<'_>) -> Result<ActorRef, ActorError> {
    self.next_generation = self.next_generation.wrapping_add(1);
    let name = format!("device-{}", self.next_generation);
    let profile = self.hub.profile;
    let offline_policy = self.hub.offline_policy;
    let receiver = self.hub.receiver.clone();
    let disconnect_policy = self.hub.disconnect_policy;
    let opened = Arc::new(AtomicU64::new(0));
    let props = Props::new(move || {
      DeviceProxyActor::new(profile, offline_policy, receiver.clone(), disconnect_policy, Arc::clone(&opened))
    });
    let proxy = context.actor_of(props, &name).map_err(|error| ActorError::message(error.to_string()))?;
    context.watch(&proxy)?;
    self.by_path.insert(proxy.path().to_string_without_address(), device_id.clone());
    Ok(proxy)
  }

  /// Stops the proxy that sent `retire`, unless one more link is on its way to it.
  fn on_retire(&mut self, retire: &ProxyRetire, context: &mut ActorContext<'_>) {
    let proxy = context.sender();
    let device_id = self.by_path.get(&proxy.path().to_string_without_address());
    let Some(entry) = device_id.and_then(|device_id| self.devices.get_mut(device_id)) else {
      return;
    };
    if !entry.stopping && entry.attached == retire.opened {
      entry.stopping = true;
      context.stop(&proxy);
    }
  }

  fn on_lookup(&self, lookup: &LookupDevice, context: &ActorContext<'_>) {
    let running = |entry: &&DeviceEntry| !entry.stopping && !entry.proxy.is_terminated();
    let found = self.devices.get(lookup.device_id()).filter(running).map(|entry| entry.proxy.clone());
    context.sender().tell(found, context.self_ref());
  }

  fn on_terminated(&mut self, terminated: &Terminated, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let path = terminated.target().path().to_string_without_address();
    let Some(device_id) = self.by_path.remove(&path) else {
      return Ok(());
    };
    let ended = self.devices.remove(&device_id);
    if let Some(listener) = &self.hub.event_listener {
      let proxy = terminated.target().clone();
      listener.tell(EdgeDeviceEvent::Disconnected { device_id, proxy }, context.self_ref());
    }
    for attach in ended.into_iter().flat_map(|entry| entry.waiting) {
      self.on_attach(attach, context)?;
    }
    Ok(())
  }

  fn stop_servers(&mut self) {
    drop(mem::take(&mut self.servers));
    self.devices.clear();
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
        } else if let Some(retire) = message.downcast_ref::<ProxyRetire>() {
          self.on_retire(retire, context);
        } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
          self.on_terminated(terminated, context)?;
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
      self.hub.lend_listeners().ok_or_else(|| ActorError::message("the listeners of the gateway hub are closed"))?;
    if listeners.is_empty() {
      return Err(ActorError::message("the gateway hub has no listeners"));
    }
    let system = SystemEnd::of(&context.system()).map_err(|error| ActorError::message(error.to_string()))?;
    for (listener, mode) in listeners {
      let server = LinkServer::for_hub(
        listener,
        mode,
        self.hub.profile,
        context.self_ref().downgrade(),
        self.hub.authenticator.clone(),
        system.clone(),
        LogPublisher::for_actor(context),
      );
      self.servers.spawn_on(server.run(), &self.hub.executor);
    }
    Ok(())
  }

  /// Keeps the listeners for the next instance, which starts without proxies.
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    for proxy in context.children() {
      context.unwatch(&proxy);
      context.stop(&proxy);
    }
    self.stop_servers();
    Ok(())
  }

  fn post_stop_with_context(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.hub.close_listeners();
    self.stop_servers();
    Ok(())
  }
}
