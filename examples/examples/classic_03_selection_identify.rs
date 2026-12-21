// SPDX-License-Identifier: Apache-2.0

//! Classic `ActorSelection` and `Identify`: local paths, wildcards, and resolving live `ActorRef`s.
//!
//! Teaches:
//! - Looking up actors by absolute path (`/user/serviceA/aggregator`) and relative sibling path (`../worker2`)
//! - Fanning out a message to matching children with wildcard patterns (`/user/serviceB/worker*`)
//! - Resolving a live `ActorRef` (or detecting a missing path) with `Identify` and `ActorIdentity`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala`: `#selection-local`, `#selection-wildcard`, `#identify`
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_03_selection_identify`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
struct PingSibling;

struct LeafActor {
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl LeafActor {
  fn props(events: Arc<Mutex<mpsc::Sender<String>>>) -> Props {
    Props::new(move || Self { events: Arc::clone(&events) })
  }

  fn emit(&self, line: String) {
    if let Ok(tx) = self.events.lock() {
      let _sent = tx.send(line);
    }
  }
}

impl Actor for LeafActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<PingSibling>().is_some() {
      ctx.actor_selection_from_string("../worker2").tell("ping-sibling".to_string(), ctx.self_ref());
      return Ok(());
    }
    if let Some(text) = message.downcast_ref::<String>() {
      let path = ctx.self_ref().path().to_string_without_address();
      self.emit(format!("{path} received {text}"));
    };
    Ok(())
  }
}

struct ServiceActor {
  child_names: Vec<&'static str>,
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl ServiceActor {
  fn props(child_names: Vec<&'static str>, events: Arc<Mutex<mpsc::Sender<String>>>) -> Props {
    Props::new(move || Self { child_names: child_names.clone(), events: Arc::clone(&events) })
  }
}

impl Actor for ServiceActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for name in &self.child_names {
      let _child = ctx.actor_of(LeafActor::props(Arc::clone(&self.events)), name);
    }
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct FollowerActor {
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl FollowerActor {
  fn props(events: Arc<Mutex<mpsc::Sender<String>>>) -> Props {
    Props::new(move || Self { events: Arc::clone(&events) })
  }

  fn emit(&self, line: String) {
    if let Ok(tx) = self.events.lock() {
      let _sent = tx.send(line);
    }
  }
}

impl Actor for FollowerActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.actor_selection_from_string("/user/another").tell(Identify::new(1_u32), ctx.self_ref());
    ctx.actor_selection_from_string("/user/missing").tell(Identify::new(2_u32), ctx.self_ref());
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      if let Some(&id) = identity.correlation_id().downcast_ref::<u32>() {
        match identity.actor_ref() {
          | Some(target) => {
            let path = target.path().to_string_without_address();
            self.emit(format!("identify({id}): found {path}"));
            ctx.watch(target);
          },
          | None => {
            self.emit(format!("identify({id}): not found"));
          },
        }
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let path = terminated.target().path().to_string_without_address();
      self.emit(format!("terminated: {path}"));
      let self_ref = ctx.self_ref();
      ctx.stop(&self_ref);
    };
    Ok(())
  }
}

fn drain_sorted(rx: &mpsc::Receiver<String>, out: &mut dyn Write) -> io::Result<()> {
  let mut lines = Vec::new();
  while let Ok(line) = rx.try_recv() {
    lines.push(line);
  }
  lines.sort();
  for line in lines {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let events = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("selection-identify", Arc::new(ChannelBoundary::new()), setup);

  let _service_a = system
    .actor_of_named(ServiceActor::props(vec!["aggregator"], Arc::clone(&events)), "serviceA")
    .map_err(|err| io::Error::other(format!("failed to spawn serviceA: {err}")))?;
  let _service_b = system
    .actor_of_named(ServiceActor::props(vec!["worker1", "worker2", "other"], Arc::clone(&events)), "serviceB")
    .map_err(|err| io::Error::other(format!("failed to spawn serviceB: {err}")))?;
  let another = system
    .actor_of_named(LeafActor::props(Arc::clone(&events)), "another")
    .map_err(|err| io::Error::other(format!("failed to spawn another: {err}")))?;
  system.run_until_idle();

  system.actor_selection_from_string("/user/serviceA/aggregator").tell("ping-local".to_string(), system.dead_letters());
  system.run_until_idle();
  drain_sorted(&rx, out)?;

  system.actor_selection_from_string("/user/serviceB/worker1").tell(PingSibling, system.dead_letters());
  system.run_until_idle();
  drain_sorted(&rx, out)?;

  system.actor_selection_from_string("/user/serviceB/worker*").tell("ping-wildcard".to_string(), system.dead_letters());
  system.run_until_idle();
  drain_sorted(&rx, out)?;

  let _follower = system
    .actor_of_named(FollowerActor::props(Arc::clone(&events)), "follower")
    .map_err(|err| io::Error::other(format!("failed to spawn follower: {err}")))?;
  system.run_until_idle();
  drain_sorted(&rx, out)?;

  system.stop(&another);
  system.run_until_idle();
  drain_sorted(&rx, out)?;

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
