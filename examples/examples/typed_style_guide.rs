// SPDX-License-Identifier: Apache-2.0

//! Typed actor style guide: enum protocols, visibility boundaries, factory methods, and functional style.
//!
//! Teaches:
//! - Modeling sealed command and response protocols with Rust `enum`s
//! - Separating public and private messages with Rust module visibility
//! - Hiding actor internals behind a behavior factory function and functional state transitions
//!
//! Pekko v2.0.0 reference:
//! - `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StyleGuideDocExamples.scala`
//!   (`#message-protocol`, `#messages-sealed`, `#public-private-messages-1`,
//!   `#public-private-messages-2`, `#behavior-factory-method`, `#fun-style`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_style_guide`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::actor_system::ActorSystem;

use fraktor_examples::run_example;
type Transcript = Arc<Mutex<Vec<String>>>;

fn record(transcript: &Transcript, line: String) {
  if let Ok(mut lines) = transcript.lock() {
    lines.push(line);
  }
}

/// Sealed command/response protocol and functional-style counter (`#message-protocol`, `#fun-style`).
mod counter {
  use fraktor_actor_typed::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  pub(super) enum Command {
    Increment { delta: i32, reply_to: ActorRef<OperationResult> },
    Decrement { delta: i32, reply_to: ActorRef<OperationResult> },
    GetValue { reply_to: ActorRef<Value> },
  }

  #[derive(Debug)]
  pub(super) enum OperationResult {
    Confirmed,
    Rejected(String),
  }

  #[derive(Debug)]
  pub(super) struct Value(pub(super) i32);

  pub(super) fn behavior() -> Behavior<Command> {
    counter_state(0)
  }

  fn counter_state(n: i32) -> Behavior<Command> {
    Behaviors::receive_message(move |command| match command {
      | Command::Increment { delta, reply_to } if delta > 0 => {
        reply_to.tell(OperationResult::Confirmed);
        counter_state(n + delta)
      },
      | Command::Increment { reply_to, .. } => {
        reply_to.tell(OperationResult::Rejected("delta must be positive".to_string()));
        Behaviors::same()
      },
      | Command::Decrement { delta, reply_to } if delta > 0 && n >= delta => {
        reply_to.tell(OperationResult::Confirmed);
        counter_state(n - delta)
      },
      | Command::Decrement { reply_to, .. } => {
        reply_to.tell(OperationResult::Rejected("counter cannot become negative".to_string()));
        Behaviors::same()
      },
      | Command::GetValue { reply_to } => {
        reply_to.tell(Value(n));
        Behaviors::same()
      },
    })
  }
}

/// Public vs private messages enforced by Rust module visibility (`#public-private-messages-1`, `#public-private-messages-2`).
mod background_counter {
  use fraktor_actor_typed::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  /// Opaque public command type: external callers can only construct public variants via constructors.
  pub(super) struct Command(CommandKind);

  enum CommandKind {
    Increment,
    GetValue(ActorRef<Value>),
    /// Private internal variant that external callers cannot construct.
    Tick,
  }

  #[derive(Debug)]
  pub(super) struct Value(pub(super) u32);

  impl Command {
    pub(super) fn increment() -> Self {
      Self(CommandKind::Increment)
    }

    pub(super) fn get_value(reply_to: ActorRef<Value>) -> Self {
      Self(CommandKind::GetValue(reply_to))
    }

    fn tick() -> Self {
      Self(CommandKind::Tick)
    }
  }

  pub(super) fn behavior() -> Behavior<Command> {
    Behaviors::setup(|ctx| {
      // Simulate an internal background tick sent only from inside this module.
      ctx.self_ref().tell(Command::tick());
      counter_state(0)
    })
  }

  fn counter_state(n: u32) -> Behavior<Command> {
    Behaviors::receive_message(move |Command(kind)| match kind {
      | CommandKind::Increment | CommandKind::Tick => counter_state(n + 1),
      | CommandKind::GetValue(reply_to) => {
        reply_to.tell(Value(n));
        Behaviors::same()
      },
    })
  }
}

/// Behavior factory method hiding internal state (`#behavior-factory-method`, `#messages-sealed`).
mod count_down {
  use fraktor_actor_typed::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  pub(super) enum Command {
    Down,
  }

  pub(super) struct Done;

  pub(super) fn behavior(count_down_from: u32, notify_when_zero: ActorRef<Done>) -> Behavior<Command> {
    CountDown { notify_when_zero }.counter(count_down_from)
  }

  struct CountDown {
    notify_when_zero: ActorRef<Done>,
  }

  impl CountDown {
    fn counter(self, remaining: u32) -> Behavior<Command> {
      Behaviors::receive_message(move |command| match command {
        | Command::Down => {
          if remaining <= 1 {
            self.notify_when_zero.tell(Done);
            Behaviors::stopped()
          } else {
            CountDown { notify_when_zero: self.notify_when_zero.clone() }.counter(remaining - 1)
          }
        },
      })
    }
  }
}

mod demo_guardian {
  use fraktor_actor_typed::behavior::{Behavior, Behaviors};

  use super::{background_counter, count_down, counter, record, Transcript};

  pub(super) enum Command {
    RunCounter,
    RunBackgroundCounter,
    RunCountDown,
    CounterResult(counter::OperationResult),
    CounterValue(counter::Value),
    BackgroundValue(background_counter::Value),
    CountDownDone(count_down::Done),
  }

  pub(super) fn behavior(transcript: Transcript) -> Behavior<Command> {
    Behaviors::setup(move |ctx| {
      let counter_ref = ctx.spawn(counter::behavior(), "counter");
      let bg_ref = ctx.spawn(background_counter::behavior(), "background-counter");
      let result_adapter = ctx.message_adapter(Command::CounterResult);
      let value_adapter = ctx.message_adapter(Command::CounterValue);
      let bg_adapter = ctx.message_adapter(Command::BackgroundValue);
      let done_adapter = ctx.message_adapter(Command::CountDownDone);
      let count_down_ref = ctx.spawn(count_down::behavior(2, done_adapter), "count-down");

      let out = transcript.clone();
      Behaviors::receive_message(move |command| match command {
        | Command::RunCounter => {
          counter_ref.tell(counter::Command::Increment { delta: 5, reply_to: result_adapter.clone() });
          counter_ref.tell(counter::Command::Decrement { delta: 10, reply_to: result_adapter.clone() });
          counter_ref.tell(counter::Command::Decrement { delta: 2, reply_to: result_adapter.clone() });
          counter_ref.tell(counter::Command::GetValue { reply_to: value_adapter.clone() });
          Behaviors::same()
        },
        | Command::RunBackgroundCounter => {
          bg_ref.tell(background_counter::Command::increment());
          bg_ref.tell(background_counter::Command::get_value(bg_adapter.clone()));
          Behaviors::same()
        },
        | Command::RunCountDown => {
          count_down_ref.tell(count_down::Command::Down);
          count_down_ref.tell(count_down::Command::Down);
          Behaviors::same()
        },
        | Command::CounterResult(counter::OperationResult::Confirmed) => {
          record(&out, "counter-result: confirmed".to_string());
          Behaviors::same()
        },
        | Command::CounterResult(counter::OperationResult::Rejected(reason)) => {
          record(&out, format!("counter-result: rejected ({reason})"));
          Behaviors::same()
        },
        | Command::CounterValue(counter::Value(n)) => {
          record(&out, format!("counter-value: {n}"));
          Behaviors::same()
        },
        | Command::BackgroundValue(background_counter::Value(n)) => {
          record(&out, format!("background-counter-value: {n}"));
          Behaviors::same()
        },
        | Command::CountDownDone(count_down::Done) => {
          record(&out, "count-down: done".to_string());
          Behaviors::same()
        },
      })
    })
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let transcript: Transcript = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup(
    demo_guardian::behavior(Arc::clone(&transcript)),
    "style-guide",
    Arc::new(ChannelBoundary::new()),
    setup,
  );

  system.tell(demo_guardian::Command::RunCounter);
  system.classic().downgrade().run_until_idle();

  system.tell(demo_guardian::Command::RunBackgroundCounter);
  system.classic().downgrade().run_until_idle();

  system.tell(demo_guardian::Command::RunCountDown);
  system.classic().downgrade().run_until_idle();

  let terminated = system.terminate();
  system.classic().downgrade().run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("typed actor system termination failed: {err:?}")))?;

  let lines = transcript.lock().map_err(|_| io::Error::other("transcript lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
