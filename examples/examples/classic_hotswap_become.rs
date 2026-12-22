// SPDX-License-Identifier: Apache-2.0

//! Classic HotSwap (`change_behavior`, `push_behavior`, `pop_behavior`) example.
//!
//! Teaches:
//! - Replacing actor behavior with `ActorContext::change_behavior` (`become` with `discardOld = true`)
//! - Stacking and restoring behavior with `ActorContext::push_behavior` / `ActorContext::pop_behavior`
//!   (`become` with `discardOld = false` and `unbecome`)
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala` (`#hot-swap-actor`, `#swapper`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_hotswap_become`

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
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_examples::run_example;
struct Swap;

struct HotSwapActor;

fn angry_behavior(ctx: &mut ActorContext<'_>, message: Message) {
  match message.downcast_ref::<&'static str>().copied() {
    | Some("foo") => {
      let sender = ctx.sender();
      ctx.tell(&sender, "I am already angry?");
    },
    | Some("bar") => ctx.change_behavior(|next_ctx, next_msg| {
      happy_behavior(next_ctx, next_msg);
      Ok(())
    }),
    | _ => {},
  }
}

fn happy_behavior(ctx: &mut ActorContext<'_>, message: Message) {
  match message.downcast_ref::<&'static str>().copied() {
    | Some("bar") => {
      let sender = ctx.sender();
      ctx.tell(&sender, "I am already happy :-)");
    },
    | Some("foo") => ctx.change_behavior(|next_ctx, next_msg| {
      angry_behavior(next_ctx, next_msg);
      Ok(())
    }),
    | _ => {},
  }
}

impl Actor for HotSwapActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("foo") => ctx.change_behavior(|next_ctx, next_msg| {
        angry_behavior(next_ctx, next_msg);
        Ok(())
      }),
      | Some("bar") => ctx.change_behavior(|next_ctx, next_msg| {
        happy_behavior(next_ctx, next_msg);
        Ok(())
      }),
      | _ => {},
    }
    Ok(())
  }
}

struct SwapperActor {
  log: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for SwapperActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Swap>() {
      emit(&self.log, "swapper: Hi");
      let log = Arc::clone(&self.log);
      ctx.push_behavior(move |stacked_ctx: &mut ActorContext<'_>, stacked_msg: Message| {
        if stacked_msg.is::<Swap>() {
          emit(&log, "swapper: Ho");
          stacked_ctx.pop_behavior();
        }
        Ok(())
      });
    }
    Ok(())
  }
}

fn emit(tx: &Arc<Mutex<mpsc::Sender<String>>>, line: impl Into<String>) {
  if let Ok(guard) = tx.lock() {
    let _sent = guard.send(line.into());
  }
}

fn run_hot_swap(system: &mut ActorSystem, log: &Arc<Mutex<mpsc::Sender<String>>>) {
  let reply_log = Arc::clone(log);
  let reply_collector = system.function_ref("reply-collector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(reply) = message.downcast_ref::<&'static str>() {
      emit(&reply_log, format!("hotswap: {reply}"));
    }
  });
  let hot = system.actor_of(Props::new(|| HotSwapActor));
  for command in ["foo", "foo", "bar", "bar", "foo", "foo"] {
    hot.tell(command, reply_collector.clone());
  }
  system.run_until_idle();
}

fn run_swapper(system: &mut ActorSystem, log: &Arc<Mutex<mpsc::Sender<String>>>) {
  let swap_log = Arc::clone(log);
  let swap = system.actor_of(Props::new(move || SwapperActor { log: Arc::clone(&swap_log) }));
  for _ in 0..6 {
    swap.tell(Swap, system.dead_letters());
  }
  system.run_until_idle();
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let log = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-hotswap-become", Arc::new(ChannelBoundary::new()), setup);
  run_hot_swap(&mut system, &log);
  run_swapper(&mut system, &log);

  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }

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
