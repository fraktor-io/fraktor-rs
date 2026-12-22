// SPDX-License-Identifier: Apache-2.0

//! Classic request-response patterns: `sender` reply, `forward`, `ask_with_timeout`, `pipe_to`, `Status::failure`, and `StatusReply`.
//!
//! Teaches:
//! - Replying to `ctx.sender()` with `tell`
//! - Preserving the original sender across an intermediary with `ActorRef::forward`
//! - Requesting a reply with an explicit `Timeout` via `ActorRef::ask_with_timeout`
//! - Routing an `AskFuture` result to another actor with `AskFuture::pipe_to`
//! - Reporting failures with `Status::failure` and typed success/error envelopes with `StatusReply`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/actor/ActorDocSpec.scala`: `#reply-with-sender`, `#ask-pipeTo`, `#forward`, `#using-explicit-timeout`, `#reply-exception`
//! - `docs/src/test/scala/docs/future/FutureDocSpec.scala`: `#pipe-to-usage`
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_02_request_response_ask`

use std::{
  error::Error,
  fmt,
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
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::AskFuture;
use fraktor_examples::run_example;
#[derive(Debug)]
struct DivideByZero;

impl fmt::Display for DivideByZero {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("division by zero")
  }
}

impl Error for DivideByZero {}

struct DivideStatus {
  numerator: i32,
  denominator: i32,
}

struct DivideStatusReply {
  numerator: i32,
  denominator: i32,
}

struct EchoActor;

impl Actor for EchoActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      ctx.sender().tell(format!("echo:{text}"), ctx.self_ref());
    };
    Ok(())
  }
}

struct ProxyActor {
  target: ActorRef,
}

impl Actor for ProxyActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.target.forward(message, ctx);
    Ok(())
  }
}

struct PipeActor {
  target: ActorRef,
}

impl Actor for PipeActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      let future = self.target.ask_with_timeout(text.clone(), Timeout::new(Duration::from_secs(5)));
      future.pipe_to(ctx.sender());
    };
    Ok(())
  }
}

struct DividerActor;

impl Actor for DividerActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(req) = message.downcast_ref::<DivideStatus>() {
      if req.denominator == 0 {
        ctx.sender().tell(Status::failure(DivideByZero), ctx.self_ref());
      } else {
        ctx.sender().tell(req.numerator / req.denominator, ctx.self_ref());
      }
      return Ok(());
    }
    if let Some(req) = message.downcast_ref::<DivideStatusReply>() {
      let reply = if req.denominator == 0 {
        StatusReply::error_message("division by zero")
      } else {
        StatusReply::success(req.numerator / req.denominator)
      };
      ctx.sender().tell(reply, ctx.self_ref());
    };
    Ok(())
  }
}

struct CollectorActor {
  events: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for CollectorActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let line = if let Some(text) = message.downcast_ref::<String>() {
      format!("collector received: {text}")
    } else if let Some(status) = message.downcast_ref::<Status>() {
      match status.cause() {
        | Some(cause) => format!("collector received failure: {cause}"),
        | None => "collector received status success".to_string(),
      }
    } else {
      "collector received unknown".to_string()
    };
    if let Ok(tx) = self.events.lock() {
      let _sent = tx.send(line);
    };
    Ok(())
  }
}

fn await_string(system: &mut ActorSystem, future: &AskFuture) -> io::Result<String> {
  system.run_until_idle();
  let msg =
    future.try_await_result(Duration::from_secs(5)).map_err(|err| io::Error::other(format!("ask failed: {err}")))?;
  msg.downcast_ref::<String>().cloned().ok_or_else(|| io::Error::other("unexpected reply type"))
}

fn format_status_reply(reply: &StatusReply) -> String {
  match reply.get_value() {
    | Ok(msg) => match msg.downcast_ref::<i32>() {
      | Some(value) => format!("ok({value})"),
      | None => "ok(other)".to_string(),
    },
    | Err(err) => format!("error({err})"),
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let events = Arc::new(Mutex::new(tx));

  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("request-response", Arc::new(ChannelBoundary::new()), setup);
  let timeout = Timeout::new(Duration::from_secs(5));

  let echo = system.actor_of(Props::new(|| EchoActor));
  let proxy_target = echo.clone();
  let proxy = system.actor_of(Props::new(move || ProxyActor { target: proxy_target.clone() }));
  let pipe_target = echo.clone();
  let pipe_actor = system.actor_of(Props::new(move || PipeActor { target: pipe_target.clone() }));
  let divider = system.actor_of(Props::new(|| DividerActor));
  let collector_events = Arc::clone(&events);
  let collector = system.actor_of(Props::new(move || CollectorActor { events: Arc::clone(&collector_events) }));

  let direct = echo.ask_with_timeout("hello".to_string(), timeout);
  writeln!(out, "ask: {}", await_string(&mut system, &direct)?)?;

  let forwarded = proxy.ask_with_timeout("via-proxy".to_string(), timeout);
  writeln!(out, "forward: {}", await_string(&mut system, &forwarded)?)?;

  pipe_actor.tell("piped".to_string(), collector.clone());
  system.run_until_idle();
  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }

  let fail_ask = divider.ask_with_timeout(DivideStatus { numerator: 10, denominator: 0 }, timeout);
  system.run_until_idle();
  match fail_ask.try_await_result(Duration::from_secs(5)) {
    | Err(AskError::Failed(cause)) => writeln!(out, "status failure: {cause}")?,
    | other => return Err(io::Error::other(format!("expected AskError::Failed, got {other:?}"))),
  }

  let fail_pipe = divider.ask_with_timeout(DivideStatus { numerator: 10, denominator: 0 }, timeout);
  fail_pipe.pipe_to(collector);
  system.run_until_idle();
  while let Ok(line) = rx.try_recv() {
    writeln!(out, "{line}")?;
  }

  let ok_reply = divider.ask_with_timeout(DivideStatusReply { numerator: 20, denominator: 4 }, timeout);
  system.run_until_idle();
  let ok_msg = ok_reply
    .try_await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("status reply ask failed: {err}")))?;
  let ok_sr = ok_msg.downcast_ref::<StatusReply>().ok_or_else(|| io::Error::other("expected StatusReply"))?;
  writeln!(out, "status_reply ok: {}", format_status_reply(ok_sr))?;

  let err_reply = divider.ask_with_timeout(DivideStatusReply { numerator: 20, denominator: 0 }, timeout);
  system.run_until_idle();
  let err_msg = err_reply
    .try_await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("status reply ask failed: {err}")))?;
  let err_sr = err_msg.downcast_ref::<StatusReply>().ok_or_else(|| io::Error::other("expected StatusReply"))?;
  writeln!(out, "status_reply err: {}", format_status_reply(err_sr))?;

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
