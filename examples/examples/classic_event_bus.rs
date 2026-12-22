// SPDX-License-Identifier: Apache-2.0

//! Classic `EventBus` classifiers example (`LookupEventBus`, `SubchannelClassification` via
//! `EventStream`, `ScanningEventBus`, and `ActorEventBus`).
//!
//! Teaches:
//! - Exact topic lookup with `LookupEventBus` (`#lookup-bus`)
//! - Hierarchical subchannel subscription with `EventStream::declare_subclass` (`#subchannel-bus`)
//! - Predicate-based scanning with `ScanningEventBus` (`#scanning-bus`)
//! - Actor-classified delivery and automatic termination cleanup with `ActorEventBus` (`#actor-bus`)
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/event/EventBusDocSpec.scala` (`#lookup-bus`, `#subchannel-bus`,
//!   `#scanning-bus`, `#actor-bus`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_event_bus`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::ActorEventBus;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::event::LookupEventBus;
use fraktor_actor_kernel::kernel::event::ScanningEventBus;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
use std::mem;
#[derive(Clone)]
struct MsgEnvelope {
  topic: String,
  payload: String,
}

#[derive(Clone)]
struct PrefixAbc(&'static str);

#[derive(Clone)]
struct SubAbcDef(&'static str);

#[derive(Clone)]
struct OtherTopic(&'static str);

#[derive(Clone)]
struct Notification {
  target: ActorRef,
  id: u32,
}

struct RecorderActor {
  name: &'static str,
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for RecorderActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let entry = if let Some(text) = message.downcast_ref::<String>() {
      format!("{}:{text}", self.name)
    } else if let Some(msg) = message.downcast_ref::<PrefixAbc>() {
      format!("{}:{}", self.name, msg.0)
    } else if let Some(msg) = message.downcast_ref::<SubAbcDef>() {
      format!("{}:{}", self.name, msg.0)
    } else if let Some(msg) = message.downcast_ref::<OtherTopic>() {
      format!("{}:{}", self.name, msg.0)
    } else if let Some(notice) = message.downcast_ref::<Notification>() {
      format!("{}:notification-{}", self.name, notice.id)
    } else {
      return Ok(());
    };
    if let Ok(mut guard) = self.log.lock() {
      guard.push(entry);
    };
    Ok(())
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn spawn_recorder(system: &mut ActorSystem, name: &'static str, log: &Arc<Mutex<Vec<String>>>) -> ActorRef {
  let shared = Arc::clone(log);
  system.actor_of(Props::new(move || RecorderActor { name, log: Arc::clone(&shared) }))
}

fn drain_log(log: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
  match log.lock() {
    | Ok(mut guard) => mem::take(&mut *guard),
    | Err(_) => Vec::new(),
  }
}

fn run_lookup_bus(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let subscriber = spawn_recorder(system, "lookup", &log);
  let dead_letters = system.dead_letters();

  let mut bus = LookupEventBus::new(
    |event: &MsgEnvelope| event.topic.clone(),
    move |event: &MsgEnvelope, target: &ActorRef| {
      target.tell(event.payload.clone(), dead_letters.clone());
    },
  );

  let first_sub = bus.subscribe(subscriber.clone(), String::from("greetings"));
  let duplicate_sub = bus.subscribe(subscriber.clone(), String::from("greetings"));
  bus.publish(&MsgEnvelope { topic: String::from("time"), payload: String::from("ignored") });
  bus.publish(&MsgEnvelope { topic: String::from("greetings"), payload: String::from("hello") });
  let unsub = bus.unsubscribe(&subscriber, &String::from("greetings"));
  bus.publish(&MsgEnvelope { topic: String::from("greetings"), payload: String::from("after-unsub") });
  system.run_until_idle();

  writeln!(out, "[lookup-bus] subscribe={first_sub} duplicate={duplicate_sub} unsubscribe={unsub}")?;
  for line in drain_log(&log) {
    writeln!(out, "[lookup-bus] {line}")?;
  }
  Ok(())
}

fn run_subchannel_bus(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let subscriber = spawn_recorder(system, "subchannel", &log);
  let stream = system.event_stream();

  stream.declare_subclass::<SubAbcDef, PrefixAbc>();
  stream.subscribe(Some(subscriber), EventClass::of::<PrefixAbc>());

  stream.publish(OtherTopic("x"));
  stream.publish(PrefixAbc("c"));
  stream.publish(SubAbcDef("d"));
  system.run_until_idle();

  for line in drain_log(&log) {
    writeln!(out, "[subchannel-bus] {line}")?;
  }
  Ok(())
}

fn run_scanning_bus(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let subscriber = spawn_recorder(system, "scanning", &log);
  let dead_letters = system.dead_letters();

  let mut bus = ScanningEventBus::new(
    |max_len: &usize, event: &String| event.len() <= *max_len,
    move |event: &String, target: &ActorRef| {
      target.tell(event.clone(), dead_letters.clone());
    },
  );

  bus.subscribe(subscriber, 3usize);
  bus.publish(&String::from("xyzabc"));
  bus.publish(&String::from("ab"));
  bus.publish(&String::from("abc"));
  system.run_until_idle();

  for line in drain_log(&log) {
    writeln!(out, "[scanning-bus] {line}")?;
  }
  Ok(())
}

fn run_actor_bus(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log1 = Arc::new(Mutex::new(Vec::new()));
  let log2 = Arc::new(Mutex::new(Vec::new()));
  let observer1 = system.actor_of(Props::new(|| IdleActor));
  let observer2 = system.actor_of(Props::new(|| IdleActor));
  let subscriber1 = spawn_recorder(system, "sub1", &log1);
  let subscriber2 = spawn_recorder(system, "sub2", &log2);

  let mut bus =
    ActorEventBus::new(system.downgrade(), system.event_stream(), "actor-bus", false, |event: &Notification| {
      event.target.clone()
    });

  bus.subscribe(subscriber1.clone(), observer1.clone());
  bus.subscribe(subscriber2.clone(), observer1.clone());
  bus.subscribe(subscriber2, observer2.clone());

  bus.publish(&Notification { target: observer1.clone(), id: 100 });
  bus.publish(&Notification { target: observer2, id: 101 });
  system.run_until_idle();

  // Stopping subscriber1 triggers ManagedActorClassification cleanup automatically.
  system.stop(&subscriber1);
  system.run_until_idle();
  bus.publish(&Notification { target: observer1, id: 102 });
  system.run_until_idle();

  for line in drain_log(&log1) {
    writeln!(out, "[actor-bus] {line}")?;
  }
  for line in drain_log(&log2) {
    writeln!(out, "[actor-bus] {line}")?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-event-bus", Arc::new(ChannelBoundary::new()), setup);

  run_lookup_bus(&mut system, out)?;
  run_subchannel_bus(&mut system, out)?;
  run_scanning_bus(&mut system, out)?;
  run_actor_bus(&mut system, out)?;

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
