// SPDX-License-Identifier: Apache-2.0

//! Classic actor lifecycle hooks, initialization patterns, stopping, and DeathWatch.
//!
//! Teaches:
//! - `pre_start` and `post_stop` lifecycle hooks (`#preStart`, `#postStop`)
//! - Preserving children across restarts by overriding `pre_restart` and `post_restart` (`#preStartInit`)
//! - Message-based initialization with `ActorContext::change_behavior` (`#messageInit`)
//! - Stopping actors with `ActorContext::stop`, `PoisonPill`, and `Kill`
//!   (`#stoppingActors-actor`, `#poison-pill`, `#kill`)
//! - Watching a child actor and handling `Terminated` (`#watch`)
//!
//! Pekko v2.0.0 sources:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala`
//!   (`#preStart`, `#postStop`, `#stoppingActors-actor`, `#poison-pill`, `#kill`, `#watch`)
//! - `docs/src/test/scala/docs/actor/InitializationDocSpec.scala`
//!   (`#preStartInit`, `#messageInit`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_lifecycle_stop_watch`

use std::{
  io::{self, Write},
  panic::resume_unwind,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
type EventLog = Arc<Mutex<Vec<String>>>;

fn record(log: &EventLog, entry: impl Into<String>) {
  if let Ok(mut entries) = log.lock() {
    entries.push(entry.into());
  }
}

struct ChildWorker {
  name: &'static str,
  log: EventLog,
}

impl Actor for ChildWorker {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.log, format!("{}:pre_start", self.name));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, format!("{}:post_stop", self.name));
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      if *cmd == "ping" {
        ctx.sender().tell("pong", ctx.self_ref());
      }
    };
    Ok(())
  }
}

struct LifecycleParent {
  log: EventLog,
  child: Option<ActorRef>,
}

impl Actor for LifecycleParent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.log, "parent:pre_start");
    let child_log = Arc::clone(&self.log);
    if let Ok(child) =
      ctx.actor_of(Props::new(move || ChildWorker { name: "child", log: Arc::clone(&child_log) }), "child")
    {
      self.child = Some(child);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, "parent:post_stop");
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      match *cmd {
        | "interrupt-child" => {
          if let Some(child) = self.child.take() {
            ctx.stop(&child);
          }
        },
        | "done" => ctx.stop(&ctx.self_ref()),
        | _ => {},
      }
    };
    Ok(())
  }
}

struct PreStartInitActor {
  log: EventLog,
}

impl Actor for PreStartInitActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.log, "pre_start_init:pre_start");
    let child_log = Arc::clone(&self.log);
    let _child =
      ctx.actor_of(Props::new(move || ChildWorker { name: "kept-child", log: Arc::clone(&child_log) }), "kept-child");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    record(&self.log, "pre_start_init:post_stop");
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _ctx: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    record(&self.log, "pre_start_init:pre_restart_keep_children");
    self.post_stop()?;
    Ok(())
  }

  fn post_restart(&mut self, _ctx: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    record(&self.log, "pre_start_init:post_restart_skip_pre_start");
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      if *cmd == "fail" {
        resume_unwind(Box::new("simulated restart"));
      }
    };
    Ok(())
  }
}

struct MessageInitActor;

impl Actor for MessageInitActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      if *cmd == "init" {
        let initialized_value = "Up and running";
        ctx.change_behavior(move |ctx, msg| {
          if let Some(query) = msg.downcast_ref::<&'static str>() {
            if *query == "U OK?" {
              ctx.sender().tell(initialized_value, ctx.self_ref());
            }
          };
          Ok(())
        });
      }
    };
    Ok(())
  }
}

struct WatchActor {
  child: Option<ActorRef>,
  last_sender: Option<ActorRef>,
  log: EventLog,
}

impl Actor for WatchActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child_log = Arc::clone(&self.log);
    if let Ok(child) =
      ctx.actor_of(Props::new(move || ChildWorker { name: "watched", log: Arc::clone(&child_log) }), "watched")
    {
      ctx.watch(&child);
      self.child = Some(child);
    };
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      if *cmd == "kill" {
        if let Some(child) = &self.child {
          ctx.stop(child);
          self.last_sender = Some(ctx.sender());
        }
      }
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.child.as_ref().is_some_and(|c| c == terminated.target()) {
        record(&self.log, format!("watcher:terminated(confirmed={})", terminated.existence_confirmed()));
        if let Some(reply_to) = self.last_sender.take() {
          reply_to.tell("finished", ctx.self_ref());
        }
      }
    };
    Ok(())
  }
}

struct VictimWatcher {
  label: &'static str,
  target: ActorRef,
  log: EventLog,
}

impl Actor for VictimWatcher {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.watch(&self.target);
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if terminated.target() == &self.target {
        record(&self.log, format!("{}:terminated(confirmed={})", self.label, terminated.existence_confirmed()));
      }
    };
    Ok(())
  }
}

struct RestartGuardian {
  log: EventLog,
}

impl Actor for RestartGuardian {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart)
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      if *cmd == "spawn" {
        let log = Arc::clone(&self.log);
        if let Ok(child) = ctx.actor_of(Props::new(move || PreStartInitActor { log: Arc::clone(&log) }), "init-child") {
          ctx.sender().tell(child, ctx.self_ref());
        }
      }
    };
    Ok(())
  }
}

fn demo_lifecycle_and_stop(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log: EventLog = Arc::new(Mutex::new(Vec::new()));
  let parent_log = Arc::clone(&log);
  let parent = system.actor_of(Props::new(move || LifecycleParent { log: Arc::clone(&parent_log), child: None }));
  system.run_until_idle();

  parent.tell("interrupt-child", system.dead_letters());
  system.run_until_idle();
  parent.tell("done", system.dead_letters());
  system.run_until_idle();

  writeln!(out, "[lifecycle_and_stop]")?;
  if let Ok(entries) = log.lock() {
    for entry in entries.iter() {
      writeln!(out, "  {entry}")?;
    }
  }
  Ok(())
}

fn demo_initialization_patterns(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log: EventLog = Arc::new(Mutex::new(Vec::new()));
  let guardian_log = Arc::clone(&log);
  let guardian = system.actor_of(Props::new(move || RestartGuardian { log: Arc::clone(&guardian_log) }));
  let child_future = guardian.ask("spawn");
  system.run_until_idle();
  let init_child = child_future
    .await_result(Duration::from_secs(2))
    .downcast_ref::<ActorRef>()
    .cloned()
    .ok_or_else(|| io::Error::other("guardian did not return ActorRef"))?;

  init_child.tell("fail", system.dead_letters());
  system.run_until_idle();

  let msg_init = system.actor_of(Props::new(|| MessageInitActor));
  let before_init = msg_init.ask("U OK?");
  system.run_until_idle();
  let before_completed = before_init.is_completed();

  msg_init.tell("init", system.dead_letters());
  let after_init = msg_init.ask("U OK?");
  system.run_until_idle();
  let after_reply =
    after_init.await_result(Duration::from_secs(2)).downcast_ref::<&'static str>().copied().unwrap_or("missing");

  writeln!(out, "[initialization]")?;
  if let Ok(entries) = log.lock() {
    for entry in entries.iter() {
      writeln!(out, "  {entry}")?;
    }
  }
  writeln!(out, "  message_init:before_completed={before_completed}")?;
  writeln!(out, "  message_init:after_reply={after_reply}")?;
  Ok(())
}

fn demo_watch_poison_pill_and_kill(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let log: EventLog = Arc::new(Mutex::new(Vec::new()));

  let watch_log = Arc::clone(&log);
  let watcher =
    system.actor_of(Props::new(move || WatchActor { child: None, last_sender: None, log: Arc::clone(&watch_log) }));
  let reply_future = watcher.ask("kill");
  system.run_until_idle();
  let watch_reply =
    reply_future.await_result(Duration::from_secs(2)).downcast_ref::<&'static str>().copied().unwrap_or("missing");

  let pill_log = Arc::clone(&log);
  let pill_victim =
    system.actor_of(Props::new(move || ChildWorker { name: "pill-victim", log: Arc::clone(&pill_log) }));
  let pill_watch_log = Arc::clone(&log);
  let pill_target = pill_victim.clone();
  let _pill_watcher = system.actor_of(Props::new(move || VictimWatcher {
    label: "poison-pill",
    target: pill_target.clone(),
    log: Arc::clone(&pill_watch_log),
  }));
  system.run_until_idle();
  pill_victim.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  let kill_log = Arc::clone(&log);
  let kill_victim =
    system.actor_of(Props::new(move || ChildWorker { name: "kill-victim", log: Arc::clone(&kill_log) }));
  let kill_watch_log = Arc::clone(&log);
  let kill_target = kill_victim.clone();
  let _kill_watcher = system.actor_of(Props::new(move || VictimWatcher {
    label: "kill",
    target: kill_target.clone(),
    log: Arc::clone(&kill_watch_log),
  }));
  system.run_until_idle();
  kill_victim.tell(Kill, system.dead_letters());
  system.run_until_idle();

  writeln!(out, "[watch_poison_pill_kill]")?;
  writeln!(out, "  watch_reply={watch_reply}")?;
  if let Ok(entries) = log.lock() {
    for entry in entries.iter() {
      writeln!(out, "  {entry}")?;
    }
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-lifecycle-stop-watch", Arc::new(ChannelBoundary::new()), setup);
  demo_lifecycle_and_stop(&mut system, out)?;
  demo_initialization_patterns(&mut system, out)?;
  demo_watch_poison_pill_and_kill(&mut system, out)?;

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
