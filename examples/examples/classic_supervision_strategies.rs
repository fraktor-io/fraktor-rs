// SPDX-License-Identifier: Apache-2.0

//! Classic supervision strategies (`OneForOneStrategy`, `AllForOneStrategy`, and fallback decider).
//!
//! Teaches:
//! - `OneForOneStrategy` with custom `Decider` (`Resume`, `Restart`, `Stop`, `Escalate`)
//! - Escalation stopping children under default `pre_restart` vs keeping children under overridden `pre_restart`
//! - Falling back to `SupervisorStrategy::default_decider` for unhandled failure types
//! - `AllForOneStrategy` restarting every sibling when one child fails
//!
//! Pekko v2.0.0 sources:
//! - `docs/src/test/scala/docs/actor/FaultHandlingDocSpec.scala`
//!   (`#strategy`, `#strategy2`, `#supervisor`, `#child`, `#resume`, `#restart`, `#stop`,
//!   `#escalate-kill`, `#escalate-restart`, `#default-strategy-fallback`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_supervision_strategies`

use std::{
  io::{self, Write},
  panic::panic_any,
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
use fraktor_actor_kernel::kernel::actor::supervision::RestartLimit;
use fraktor_actor_kernel::kernel::actor::supervision::RestartWindow;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
struct ArithmeticError;
struct NullPointerError;
struct IllegalArgumentError;
struct CrashError;

enum ChildCommand {
  Set(i32),
  Get,
  RaiseArithmetic,
  RaiseNullPointer,
  RaiseIllegalArgument,
  RaiseCrash,
}

struct SpawnChild(&'static str);

struct Child {
  state: i32,
}

impl Actor for Child {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<ChildCommand>() {
      match cmd {
        | ChildCommand::Set(value) => self.state = *value,
        | ChildCommand::Get => ctx.sender().tell(self.state, ctx.self_ref()),
        | ChildCommand::RaiseArithmetic => panic_any(ArithmeticError),
        | ChildCommand::RaiseNullPointer => panic_any(NullPointerError),
        | ChildCommand::RaiseIllegalArgument => panic_any(IllegalArgumentError),
        | ChildCommand::RaiseCrash => panic_any(CrashError),
      }
    };
    Ok(())
  }
}

fn fault_handling_strategy() -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(RestartLimit::new(10), RestartWindow::Within(Duration::from_secs(60)))
    .with_decider(|_child, cause: &FailureCause| {
      if cause.is::<ArithmeticError>() {
        Directive::Resume
      } else if cause.is::<NullPointerError>() {
        Directive::Restart
      } else if cause.is::<IllegalArgumentError>() {
        Directive::Stop
      } else {
        Directive::Escalate
      }
    })
}

struct Supervisor;

impl Actor for Supervisor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    fault_handling_strategy()
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SpawnChild(name)) = message.downcast_ref::<SpawnChild>() {
      if let Ok(child) = ctx.actor_of(Props::new(|| Child { state: 0 }), name) {
        ctx.sender().tell(child, ctx.self_ref());
      }
    };
    Ok(())
  }
}

struct Supervisor2;

impl Actor for Supervisor2 {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    fault_handling_strategy()
  }

  fn pre_restart(
    &mut self,
    _ctx: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SpawnChild(name)) = message.downcast_ref::<SpawnChild>() {
      if let Ok(child) = ctx.actor_of(Props::new(|| Child { state: 0 }), name) {
        ctx.sender().tell(child, ctx.self_ref());
      }
    };
    Ok(())
  }
}

struct Supervisor3;

impl Actor for Supervisor3 {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(10), RestartWindow::Within(Duration::from_secs(60)))
      .with_decider(|child, cause| {
        if cause.is::<ArithmeticError>() {
          Directive::Resume
        } else {
          SupervisorStrategy::default_decider(child, cause)
        }
      })
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SpawnChild(name)) = message.downcast_ref::<SpawnChild>() {
      if let Ok(child) = ctx.actor_of(Props::new(|| Child { state: 0 }), name) {
        ctx.sender().tell(child, ctx.self_ref());
      }
    };
    Ok(())
  }
}

struct AllForOneSupervisor;

impl Actor for AllForOneSupervisor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::all_for_one(10, RestartWindow::Within(Duration::from_secs(60)))
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SpawnChild(name)) = message.downcast_ref::<SpawnChild>() {
      if let Ok(child) = ctx.actor_of(Props::new(|| Child { state: 0 }), name) {
        ctx.sender().tell(child, ctx.self_ref());
      }
    };
    Ok(())
  }
}

struct TerminatedRecorder {
  target: ActorRef,
  recorded: Arc<Mutex<Option<bool>>>,
}

impl Actor for TerminatedRecorder {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.watch(&self.target);
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if terminated.target() == &self.target {
        if let Ok(mut slot) = self.recorded.lock() {
          *slot = Some(terminated.existence_confirmed());
        }
      }
    };
    Ok(())
  }
}

fn spawn_child(system: &mut ActorSystem, supervisor: &ActorRef, name: &'static str) -> io::Result<ActorRef> {
  let future = supervisor.ask(SpawnChild(name));
  system.run_until_idle();
  future
    .await_result(Duration::from_secs(2))
    .downcast_ref::<ActorRef>()
    .cloned()
    .ok_or_else(|| io::Error::other(format!("supervisor did not return child `{name}`")))
}

fn get_state(system: &mut ActorSystem, child: &ActorRef) -> io::Result<i32> {
  let future = child.ask(ChildCommand::Get);
  system.run_until_idle();
  future
    .await_result(Duration::from_secs(2))
    .downcast_ref::<i32>()
    .copied()
    .ok_or_else(|| io::Error::other("child did not return i32 state"))
}

fn watch_termination(system: &mut ActorSystem, target: &ActorRef) -> Arc<Mutex<Option<bool>>> {
  let recorded = Arc::new(Mutex::new(None));
  let slot = Arc::clone(&recorded);
  let watched = target.clone();
  let _watcher =
    system.actor_of(Props::new(move || TerminatedRecorder { target: watched.clone(), recorded: Arc::clone(&slot) }));
  system.run_until_idle();
  recorded
}

fn demo_one_for_one_directives(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let supervisor = system.actor_of(Props::new(|| Supervisor));
  let child = spawn_child(system, &supervisor, "child-1")?;

  child.tell(ChildCommand::Set(42), system.dead_letters());
  let initial = get_state(system, &child)?;

  child.tell(ChildCommand::RaiseArithmetic, system.dead_letters());
  let after_resume = get_state(system, &child)?;

  child.tell(ChildCommand::RaiseNullPointer, system.dead_letters());
  let after_restart = get_state(system, &child)?;

  let stop_watch = watch_termination(system, &child);
  child.tell(ChildCommand::RaiseIllegalArgument, system.dead_letters());
  system.run_until_idle();
  let stopped_confirmed = stop_watch.lock().ok().and_then(|slot| *slot);

  let child2 = spawn_child(system, &supervisor, "child-2")?;
  let escalate_watch = watch_termination(system, &child2);
  let child2_alive = get_state(system, &child2)?;
  child2.tell(ChildCommand::RaiseCrash, system.dead_letters());
  system.run_until_idle();
  let escalated_kill_confirmed = escalate_watch.lock().ok().and_then(|slot| *slot);

  writeln!(out, "[one_for_one]")?;
  writeln!(out, "  initial={initial}")?;
  writeln!(out, "  after_resume={after_resume}")?;
  writeln!(out, "  after_restart={after_restart}")?;
  writeln!(out, "  after_stop_terminated={stopped_confirmed:?}")?;
  writeln!(out, "  child2_initial={child2_alive}")?;
  writeln!(out, "  after_escalate_kill_terminated={escalated_kill_confirmed:?}")?;
  Ok(())
}

fn demo_escalate_restart_and_fallback(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let supervisor2 = system.actor_of(Props::new(|| Supervisor2));
  let child3 = spawn_child(system, &supervisor2, "child-3")?;
  child3.tell(ChildCommand::Set(23), system.dead_letters());
  let before_escalate = get_state(system, &child3)?;
  child3.tell(ChildCommand::RaiseCrash, system.dead_letters());
  let after_escalate = get_state(system, &child3)?;

  let supervisor3 = system.actor_of(Props::new(|| Supervisor3));
  let fallback_child = spawn_child(system, &supervisor3, "fallback-child")?;
  fallback_child.tell(ChildCommand::Set(7), system.dead_letters());
  fallback_child.tell(ChildCommand::RaiseArithmetic, system.dead_letters());
  let fallback_resumed = get_state(system, &fallback_child)?;
  fallback_child.tell(ChildCommand::RaiseNullPointer, system.dead_letters());
  let fallback_restarted = get_state(system, &fallback_child)?;

  writeln!(out, "[escalate_restart_and_fallback]")?;
  writeln!(out, "  supervisor2_before_escalate={before_escalate}")?;
  writeln!(out, "  supervisor2_after_escalate={after_escalate}")?;
  writeln!(out, "  fallback_after_arithmetic={fallback_resumed}")?;
  writeln!(out, "  fallback_after_default_decider={fallback_restarted}")?;
  Ok(())
}

fn demo_all_for_one(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let supervisor = system.actor_of(Props::new(|| AllForOneSupervisor));
  let sibling_a = spawn_child(system, &supervisor, "sibling-a")?;
  let sibling_b = spawn_child(system, &supervisor, "sibling-b")?;

  sibling_a.tell(ChildCommand::Set(10), system.dead_letters());
  sibling_b.tell(ChildCommand::Set(20), system.dead_letters());
  let before_a = get_state(system, &sibling_a)?;
  let before_b = get_state(system, &sibling_b)?;

  sibling_a.tell(ChildCommand::RaiseNullPointer, system.dead_letters());
  let after_a = get_state(system, &sibling_a)?;
  let after_b = get_state(system, &sibling_b)?;

  writeln!(out, "[all_for_one]")?;
  writeln!(out, "  before=({before_a}, {before_b})")?;
  writeln!(out, "  after_sibling_a_failure=({after_a}, {after_b})")?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-supervision-strategies", Arc::new(ChannelBoundary::new()), setup);
  demo_one_for_one_directives(&mut system, out)?;
  demo_escalate_restart_and_fallback(&mut system, out)?;
  demo_all_for_one(&mut system, out)?;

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
