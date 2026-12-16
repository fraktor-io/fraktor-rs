// SPDX-License-Identifier: Apache-2.0

//! Classic IoT tutorial actor factories (Tutorials 1 through 5).

use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  mem,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props, Terminated},
  message::Message,
};

use super::{DeviceMessage, ManagerMessage, TemperatureReading};

const COLLECTION_TIMEOUT_KEY: &str = "collection-timeout";

/// Factory for the classic IoT tutorial actors across Tutorials 1 through 5.
pub struct IotActors;

impl IotActors {
  /// Tutorial 1: spawns `"second-actor"` on `"printit"` and logs its path.
  #[must_use]
  pub fn print_my_actor_ref_props(log: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || PrintMyActorRefActor { log: Arc::clone(&log) })
  }

  /// Tutorial 5 helper: stops itself when queried for temperature.
  #[must_use]
  pub fn stop_on_read_props() -> Props {
    Props::new(|| StopOnReadActor)
  }

  /// Tutorial 5 helper: ignores all messages so queries time out.
  #[must_use]
  pub fn silent_device_props() -> Props {
    Props::new(|| EmptyActor)
  }

  /// Tutorial 1: logs start/stop order with a child actor (`"second"`).
  #[must_use]
  pub fn start_stop_props(log: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || StartStopActor1 { log: Arc::clone(&log) })
  }

  /// Tutorial 2: top-level supervisor logging application start and stop.
  #[must_use]
  pub fn iot_supervisor_props(log: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || LifecycleLogger(Arc::clone(&log), "IoT Application started", "IoT Application stopped"))
  }

  /// Tutorial 3 & 4: device actor storing its latest temperature reading.
  #[must_use]
  pub fn device_props(group_id: impl Into<String>, device_id: impl Into<String>) -> Props {
    let (group_id, device_id) = (group_id.into(), device_id.into());
    Props::new(move || DeviceActor { group_id: group_id.clone(), device_id: device_id.clone(), last: None })
  }

  /// Tutorial 4: device group tracking devices by ID and removing stopped children.
  #[must_use]
  pub fn device_group_props(group_id: impl Into<String>) -> Props {
    let group_id = group_id.into();
    Props::new(move || DeviceGroupActor { group_id: group_id.clone(), devices: ChildRegistry::default() })
  }

  /// Tutorial 4: device coordinator routing group requests and watching group children.
  #[must_use]
  pub fn device_coordinator_props() -> Props {
    Props::new(DeviceCoordinatorActor::default)
  }

  /// Tutorial 5: one-shot query aggregating temperature replies, stops, and timeouts.
  #[must_use]
  pub fn device_group_query_props(
    pending: HashMap<ActorRef, String>,
    request_id: u64,
    requester: ActorRef,
    timeout: Duration,
  ) -> Props {
    Props::new(move || DeviceGroupQueryActor {
      pending: pending.clone(),
      request_id,
      requester: requester.clone(),
      timeout,
      replies: BTreeMap::new(),
    })
  }
}

fn record_event(log: &Arc<Mutex<Vec<String>>>, event: impl Into<String>) {
  log.lock().unwrap_or_else(PoisonError::into_inner).push(event.into());
}

fn is_text(message: &Message, expected: &str) -> bool {
  message.downcast_ref::<String>().is_some_and(|s| s == expected)
    || message.downcast_ref::<&str>().is_some_and(|s| *s == expected)
}

#[derive(Default)]
struct ChildRegistry {
  by_id: BTreeMap<String, ActorRef>,
  by_actor: HashMap<ActorRef, String>,
}

impl ChildRegistry {
  fn remove_terminated(&mut self, target: &ActorRef) {
    if let Some(id) = self.by_actor.remove(target) {
      self.by_id.remove(&id);
    }
  }

  fn get_or_spawn(
    &mut self,
    ctx: &mut ActorContext<'_>,
    id: &str,
    name: &str,
    make_props: impl FnOnce() -> Props,
  ) -> Option<ActorRef> {
    if let Some(existing) = self.by_id.get(id) {
      return Some(existing.clone());
    }
    let created = ctx.actor_of(make_props(), name).ok()?;
    ctx.watch(&created);
    self.by_id.insert(id.to_owned(), created.clone());
    self.by_actor.insert(created.clone(), id.to_owned());
    Some(created)
  }
}

struct EmptyActor;
impl Actor for EmptyActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct StopOnReadActor;
impl Actor for StopOnReadActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if matches!(message.downcast_ref::<DeviceMessage>(), Some(DeviceMessage::ReadTemperature { .. })) {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
}

struct LifecycleLogger(Arc<Mutex<Vec<String>>>, &'static str, &'static str);
impl Actor for LifecycleLogger {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record_event(&self.0, self.1);
    Ok(())
  }
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
  fn post_stop(&mut self) -> Result<(), ActorError> {
    record_event(&self.0, self.2);
    Ok(())
  }
}

struct PrintMyActorRefActor {
  log: Arc<Mutex<Vec<String>>>,
}
impl Actor for PrintMyActorRefActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if is_text(&message, "printit") {
      if let Ok(second_ref) = ctx.actor_of(Props::new(|| EmptyActor), "second-actor") {
        record_event(&self.log, format!("Second: {}", second_ref.path()));
      }
    }
    Ok(())
  }
}

struct StartStopActor1 {
  log: Arc<Mutex<Vec<String>>>,
}
impl Actor for StartStopActor1 {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record_event(&self.log, "first started");
    let log = Arc::clone(&self.log);
    let _second =
      ctx.actor_of(Props::new(move || LifecycleLogger(Arc::clone(&log), "second started", "second stopped")), "second");
    Ok(())
  }
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if is_text(&message, "stop") {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
  fn post_stop(&mut self) -> Result<(), ActorError> {
    record_event(&self.log, "first stopped");
    Ok(())
  }
}

struct DeviceActor {
  group_id: String,
  device_id: String,
  last: Option<f64>,
}
impl Actor for DeviceActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ManagerMessage::RequestTrackDevice { group_id, device_id }) = message.downcast_ref::<ManagerMessage>() {
      if group_id == &self.group_id && device_id == &self.device_id {
        ctx.sender().tell(ManagerMessage::DeviceRegistered { device: ctx.self_ref() }, ctx.self_ref());
      }
      return Ok(());
    }
    if let Some(command) = message.downcast_ref::<DeviceMessage>() {
      match command {
        | DeviceMessage::RecordTemperature { request_id, value } => {
          self.last = Some(*value);
          ctx.sender().tell(DeviceMessage::TemperatureRecorded { request_id: *request_id }, ctx.self_ref());
        },
        | DeviceMessage::ReadTemperature { request_id } => ctx
          .sender()
          .tell(DeviceMessage::RespondTemperature { request_id: *request_id, value: self.last }, ctx.self_ref()),
        | DeviceMessage::Passivate => ctx.stop(&ctx.self_ref()),
        | DeviceMessage::TemperatureRecorded { .. } | DeviceMessage::RespondTemperature { .. } => {},
      }
    }
    Ok(())
  }
}

struct DeviceGroupActor {
  group_id: String,
  devices: ChildRegistry,
}
impl Actor for DeviceGroupActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.devices.remove_terminated(terminated.target());
      return Ok(());
    }
    match message.downcast_ref::<ManagerMessage>() {
      | Some(cmd @ ManagerMessage::RequestTrackDevice { group_id, device_id }) if group_id == &self.group_id => {
        if let Some(device) = self.devices.get_or_spawn(ctx, device_id, &format!("device-{device_id}"), || {
          IotActors::device_props(self.group_id.clone(), device_id.clone())
        }) {
          device.tell(cmd.clone(), ctx.sender());
        }
      },
      | Some(ManagerMessage::RequestDeviceList { request_id, group_id }) if group_id == &self.group_id => {
        let ids: BTreeSet<String> = self.devices.by_id.keys().cloned().collect();
        ctx.sender().tell(ManagerMessage::ReplyDeviceList { request_id: *request_id, ids }, ctx.self_ref());
      },
      | Some(ManagerMessage::RequestAllTemperatures { request_id, group_id }) if group_id == &self.group_id => {
        let _query = ctx.actor_of_anonymous(IotActors::device_group_query_props(
          self.devices.by_actor.clone(),
          *request_id,
          ctx.sender(),
          Duration::from_secs(3),
        ));
      },
      | _ => {},
    }
    Ok(())
  }
}

#[derive(Default)]
struct DeviceCoordinatorActor {
  groups: ChildRegistry,
}
impl Actor for DeviceCoordinatorActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.groups.remove_terminated(terminated.target());
      return Ok(());
    }
    match message.downcast_ref::<ManagerMessage>() {
      | Some(cmd @ ManagerMessage::RequestTrackDevice { group_id, .. }) => {
        if let Some(group) = self
          .groups
          .get_or_spawn(ctx, group_id, &format!("group-{group_id}"), || IotActors::device_group_props(group_id.clone()))
        {
          group.tell(cmd.clone(), ctx.sender());
        }
      },
      | Some(cmd @ ManagerMessage::RequestDeviceList { request_id, group_id }) => match self.groups.by_id.get(group_id)
      {
        | Some(group) => group.tell(cmd.clone(), ctx.sender()),
        | None => ctx
          .sender()
          .tell(ManagerMessage::ReplyDeviceList { request_id: *request_id, ids: BTreeSet::new() }, ctx.self_ref()),
      },
      | Some(cmd @ ManagerMessage::RequestAllTemperatures { request_id, group_id }) => {
        match self.groups.by_id.get(group_id) {
          | Some(group) => group.tell(cmd.clone(), ctx.sender()),
          | None => ctx.sender().tell(
            ManagerMessage::RespondAllTemperatures { request_id: *request_id, temperatures: BTreeMap::new() },
            ctx.self_ref(),
          ),
        }
      },
      | _ => {},
    }
    Ok(())
  }
}

struct CollectionTimeout;

struct DeviceGroupQueryActor {
  pending: HashMap<ActorRef, String>,
  request_id: u64,
  requester: ActorRef,
  timeout: Duration,
  replies: BTreeMap<String, TemperatureReading>,
}

impl DeviceGroupQueryActor {
  fn finish_if_complete(&mut self, ctx: &mut ActorContext<'_>) {
    if self.pending.is_empty() {
      ctx.timers().cancel(COLLECTION_TIMEOUT_KEY);
      let msg =
        ManagerMessage::RespondAllTemperatures { request_id: self.request_id, temperatures: self.replies.clone() };
      self.requester.tell(msg, ctx.self_ref());
      ctx.stop(&ctx.self_ref());
    }
  }

  fn record_response(&mut self, ctx: &mut ActorContext<'_>, device: &ActorRef, reading: TemperatureReading) {
    if let Some(id) = self.pending.remove(device) {
      self.replies.insert(id, reading);
      self.finish_if_complete(ctx);
    }
  }
}

impl Actor for DeviceGroupQueryActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.pending.is_empty() {
      self.finish_if_complete(ctx);
      return Ok(());
    }
    ctx.timers().start_single_timer(COLLECTION_TIMEOUT_KEY, Message::new(CollectionTimeout), self.timeout);
    for device in self.pending.keys().cloned().collect::<Vec<_>>() {
      ctx.watch(&device);
      device.tell(DeviceMessage::ReadTemperature { request_id: 0 }, ctx.self_ref());
    }
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(DeviceMessage::RespondTemperature { value, .. }) = message.downcast_ref::<DeviceMessage>() {
      let sender = ctx.sender();
      let reading = value.map_or(TemperatureReading::TemperatureNotAvailable, TemperatureReading::Temperature);
      self.record_response(ctx, &sender, reading);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.record_response(ctx, terminated.target(), TemperatureReading::DeviceNotAvailable);
    } else if message.downcast_ref::<CollectionTimeout>().is_some() {
      for id in mem::take(&mut self.pending).into_values() {
        self.replies.insert(id, TemperatureReading::DeviceTimedOut);
      }
      self.finish_if_complete(ctx);
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.timers().cancel(COLLECTION_TIMEOUT_KEY);
    Ok(())
  }
}
