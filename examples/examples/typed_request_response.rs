// SPDX-License-Identifier: Apache-2.0

//! Typed interaction patterns: fire-and-forget and `reply_to` request-response.
//!
//! Teaches:
//! - Fire-and-forget messaging where the `ActorSystem` acts as the top-level `ActorRef`
//! - Request-response messaging carrying a typed `reply_to: ActorRef<Response>`
//! - Handling the reply in a requester actor and terminating cleanly
//!
//! Pekko v2.0.0 reference:
//! - `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//!   (`#fire-and-forget-definition`, `#fire-and-forget-doit`, `#request-response-protocol`,
//!   `#request-response-respond`, `#request-response-send`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_request_response`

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

mod printer {
  use fraktor_actor_typed::behavior::{Behavior, Behaviors};

  use super::{record, Transcript};

  pub(super) struct PrintMe {
    pub(super) message: String,
  }

  pub(super) fn behavior(transcript: Transcript) -> Behavior<PrintMe> {
    Behaviors::receive_message(move |PrintMe { message }| {
      record(&transcript, format!("fire-and-forget: {message}"));
      Behaviors::same()
    })
  }
}

mod cookie_fabric {
  use fraktor_actor_typed::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  pub(super) struct Request {
    pub(super) query: String,
    pub(super) reply_to: ActorRef<Response>,
  }

  pub(super) struct Response {
    pub(super) result: String,
  }

  pub(super) fn behavior() -> Behavior<Request> {
    Behaviors::receive_message(|Request { query, reply_to }| {
      reply_to.tell(Response { result: format!("Here are the cookies for [{query}]!") });
      Behaviors::same()
    })
  }
}

mod requester {
  use fraktor_actor_typed::behavior::{Behavior, Behaviors};

  use super::{cookie_fabric, record, Transcript};

  pub(super) enum Command {
    AskCookies(String),
    GotCookies(cookie_fabric::Response),
  }

  pub(super) fn behavior(transcript: Transcript) -> Behavior<Command> {
    Behaviors::setup(move |ctx| {
      let fabric = ctx.spawn(cookie_fabric::behavior(), "cookie-fabric");
      let reply_adapter = ctx.message_adapter(Command::GotCookies);
      let out = transcript.clone();
      Behaviors::receive_message(move |command| match command {
        | Command::AskCookies(query) => {
          fabric.tell(cookie_fabric::Request { query, reply_to: reply_adapter.clone() });
          Behaviors::same()
        },
        | Command::GotCookies(cookie_fabric::Response { result }) => {
          record(&out, format!("request-response: {result}"));
          Behaviors::same()
        },
      })
    })
  }
}

fn terminate_system<T: Send + 'static>(system: &mut ActorSystem<T>) -> io::Result<()> {
  let terminated = system.terminate();
  system.classic().downgrade().run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("typed actor system termination failed: {err:?}")))?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let transcript: Transcript = Arc::new(Mutex::new(Vec::new()));

  let fire_and_forget_setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut fire_and_forget = ActorSystem::with_setup(
    printer::behavior(Arc::clone(&transcript)),
    "fire-and-forget-sample",
    Arc::new(ChannelBoundary::new()),
    fire_and_forget_setup,
  );
  let printer_ref = fire_and_forget.guardian().clone();
  printer_ref.tell(printer::PrintMe { message: "message 1".to_string() });
  printer_ref.tell(printer::PrintMe { message: "not message 2".to_string() });
  fire_and_forget.classic().downgrade().run_until_idle();
  terminate_system(&mut fire_and_forget)?;

  let request_response_setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut request_response = ActorSystem::with_setup(
    requester::behavior(Arc::clone(&transcript)),
    "request-response-sample",
    Arc::new(ChannelBoundary::new()),
    request_response_setup,
  );
  request_response.tell(requester::Command::AskCookies("give me cookies".to_string()));
  request_response.classic().downgrade().run_until_idle();
  terminate_system(&mut request_response)?;

  let lines = transcript.lock().map_err(|_| io::Error::other("transcript lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
