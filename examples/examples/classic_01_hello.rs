// SPDX-License-Identifier: Apache-2.0

//! Classic actor basics: defining actors, `Props` factories, `actor_of`, and `tell`.
//!
//! Teaches:
//! - Defining a classic `Actor` and matching incoming `Message` payloads
//! - Building `Props` directly (`Props::new`) and via a factory method (`DemoActor::props`)
//! - Spawning top-level actors with `ActorSystem::actor_of_named` and child actors with `ActorContext::actor_of`
//! - Sending asynchronous messages with `ActorRef::tell`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala`: `#my-actor`, `#creating-props`, `#props-factory`, `#system-actorOf`, `#context-actorOf`, `#tell`
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_01_hello`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc, Mutex},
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
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
struct MyActor {
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl MyActor {
  fn props(events: Arc<Mutex<mpsc::Sender<String>>>) -> Props {
    Props::new(move || Self { events: Arc::clone(&events) })
  }

  fn emit(&self, line: String) {
    if let Ok(tx) = self.events.lock() {
      let _sent = tx.send(line);
    }
  }
}

impl Actor for MyActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let name = ctx.self_ref().path().name().to_string();
    match message.downcast_ref::<String>().map(String::as_str) {
      | Some("test") => self.emit(format!("{name}: received test")),
      | _ => self.emit(format!("{name}: received unknown message")),
    };
    Ok(())
  }
}

struct DemoActor {
  magic_number: i32,
}

impl DemoActor {
  fn props(magic_number: i32) -> Props {
    Props::new(move || Self { magic_number })
  }
}

impl Actor for DemoActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&value) = message.downcast_ref::<i32>() {
      ctx.sender().tell(value + self.magic_number, ctx.self_ref());
    };
    Ok(())
  }
}

struct FirstActor {
  events: Arc<Mutex<mpsc::Sender<String>>>,
  child: Option<ActorRef>,
  demo: Option<ActorRef>,
}

impl FirstActor {
  fn props(events: Arc<Mutex<mpsc::Sender<String>>>) -> Props {
    Props::new(move || Self { events: Arc::clone(&events), child: None, demo: None })
  }

  fn emit(&self, line: String) {
    if let Ok(tx) = self.events.lock() {
      let _sent = tx.send(line);
    }
  }
}

impl Actor for FirstActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Ok(child) = ctx.actor_of(MyActor::props(Arc::clone(&self.events)), "myChild") {
      self.child = Some(child);
    }
    if let Ok(demo) = ctx.actor_of(DemoActor::props(42), "demo") {
      self.demo = Some(demo);
    };
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      if let Some(child) = &self.child {
        child.tell(text.clone(), ctx.self_ref());
      }
      return Ok(());
    }
    if let Some(&value) = message.downcast_ref::<i32>() {
      if ctx.sender().path().name() == "demo" {
        self.emit(format!("demo replied: {value}"));
      } else if let Some(demo) = &self.demo {
        demo.tell(value, ctx.self_ref());
      }
    };
    Ok(())
  }
}

fn drain_events(rx: &mpsc::Receiver<String>, out: &mut dyn Write) -> io::Result<()> {
  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let events = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("mySystem", Arc::new(ChannelBoundary::new()), setup);

  let my_actor_events = Arc::clone(&events);
  let props1 = Props::new(move || MyActor { events: Arc::clone(&my_actor_events) });
  let my_actor = system
    .actor_of_named(props1, "myactor2")
    .map_err(|err| io::Error::other(format!("failed to spawn myactor2: {err}")))?;

  my_actor.tell("test".to_string(), system.dead_letters());
  my_actor.tell(123_i32, system.dead_letters());
  system.run_until_idle();
  drain_events(&rx, out)?;

  let first = system
    .actor_of_named(FirstActor::props(Arc::clone(&events)), "first")
    .map_err(|err| io::Error::other(format!("failed to spawn first: {err}")))?;
  system.run_until_idle();

  first.tell("test".to_string(), system.dead_letters());
  system.run_until_idle();
  drain_events(&rx, out)?;

  first.tell(10_i32, system.dead_letters());
  system.run_until_idle();
  drain_events(&rx, out)?;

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
