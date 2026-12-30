// SPDX-License-Identifier: Apache-2.0

//! Typed interaction patterns: fire-and-forget and `reply_to` request-response.
//!
//! Teaches:
//! - Starting typed `ActorSystem`s on the default `std` runtime with `ActorSystem::create_with_setup` (no explicit runtime setup)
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
  sync::mpsc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_system::configuration::LoggingSettings, logging::LogLevel};
use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_examples::run_example;

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

type Transcript = mpsc::Sender<String>;

fn record(transcript: &Transcript, line: String) {
  let _sent = transcript.send(line);
}

mod printer {
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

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
  use fraktor_actor_typed_kernel::{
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
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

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

fn recv_lines(rx: &mpsc::Receiver<String>, count: usize, out: &mut dyn Write) -> io::Result<()> {
  for _ in 0..count {
    let line = rx
      .recv_timeout(OPERATION_TIMEOUT)
      .map_err(|err| io::Error::other(format!("timed out waiting for transcript line: {err}")))?;
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn terminate_system<T: Send + 'static>(system: &ActorSystem<T>) -> io::Result<()> {
  system
    .terminate()
    .try_await_result(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("typed actor system termination failed: {err}")))?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();

  let fire_and_forget = ActorSystem::create_with_setup(
    printer::behavior(tx.clone()),
    "fire-and-forget-sample",
    LoggingSettings::defaults().with_log_level(LogLevel::Off),
  )
  .map_err(|err| io::Error::other(format!("failed to start fire-and-forget system: {err}")))?;
  let printer_ref = fire_and_forget.guardian().clone();
  printer_ref.tell(printer::PrintMe { message: "message 1".to_string() });
  printer_ref.tell(printer::PrintMe { message: "not message 2".to_string() });
  recv_lines(&rx, 2, out)?;
  terminate_system(&fire_and_forget)?;

  let request_response = ActorSystem::create_with_setup(
    requester::behavior(tx),
    "request-response-sample",
    LoggingSettings::defaults().with_log_level(LogLevel::Off),
  )
  .map_err(|err| io::Error::other(format!("failed to start request-response system: {err}")))?;
  request_response.tell(requester::Command::AskCookies("give me cookies".to_string()));
  recv_lines(&rx, 1, out)?;
  terminate_system(&request_response)?;

  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
