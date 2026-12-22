// SPDX-License-Identifier: Apache-2.0

//! Classic `EventStream` superclass subscription and `DeadLetter` subscription/suppression example.
//!
//! Teaches:
//! - Superclass channel subscription on `EventStream` (`#superclass-subscription-eventstream`)
//! - Subscribing to `DeadLetter` for undelivered normal messages (`#deadletters`)
//! - Suppressing dead-letter noise via `DeadLetterSuppression` and
//!   `ActorSystem::register_dead_letter_suppression` (`#suppressed-deadletters`)
//! - Observing both regular and suppressed dead letters via `AllDeadLetters` (`#all-deadletters`)
//!
//! Pekko v2.0.0 source:
//! - `docs/src/test/scala/docs/event/LoggingDocSpec.scala` (`#superclass-subscription-eventstream`,
//!   `#deadletters`, `#suppressed-deadletters`, `#all-deadletters`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_event_stream_dead_letter`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::AllDeadLetters;
use fraktor_actor_kernel::kernel::actor::dead_letter::AnyDeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSuppression;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_examples::run_example;
use std::mem;
struct AllKindsOfMusic;

#[derive(Clone)]
struct Jazz {
  artist: &'static str,
}

#[derive(Clone)]
struct Electronic {
  artist: &'static str,
}

#[derive(Clone)]
struct NormalNotice(&'static str);

#[derive(Clone)]
struct SuppressedNotice(&'static str);

impl DeadLetterSuppression for SuppressedNotice {}

struct MusicListener {
  name: &'static str,
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for MusicListener {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let artist = if let Some(jazz) = message.downcast_ref::<Jazz>() {
      jazz.artist
    } else if let Some(electronic) = message.downcast_ref::<Electronic>() {
      electronic.artist
    } else {
      return Ok(());
    };
    if let Ok(mut guard) = self.log.lock() {
      guard.push(format!("{} is listening to: {artist}", self.name));
    };
    Ok(())
  }
}

struct DeadLetterObserver {
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for DeadLetterObserver {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let entry = if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      letter.message().downcast_ref::<NormalNotice>().map(|notice| format!("dead-letter:{}", notice.0))
    } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      letter.message().downcast_ref::<SuppressedNotice>().map(|notice| format!("suppressed:{}", notice.0))
    } else {
      None
    };
    if let (Some(line), Ok(mut guard)) = (entry, self.log.lock()) {
      guard.push(line);
    };
    Ok(())
  }
}

struct AllDeadLettersObserver {
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for AllDeadLettersObserver {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let entry = match AnyDeadLetter::from_message(&message) {
      | Some(AnyDeadLetter::DeadLetter(letter)) => {
        letter.message().downcast_ref::<NormalNotice>().map(|notice| format!("all:dead:{}", notice.0))
      },
      | Some(AnyDeadLetter::Suppressed(letter)) => {
        letter.message().downcast_ref::<SuppressedNotice>().map(|notice| format!("all:suppressed:{}", notice.0))
      },
      | _ => None,
    };
    if let (Some(line), Ok(mut guard)) = (entry, self.log.lock()) {
      guard.push(line);
    };
    Ok(())
  }
}

struct ShortLivedWorker;

impl Actor for ShortLivedWorker {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn drain_log(log: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
  match log.lock() {
    | Ok(mut guard) => mem::take(&mut *guard),
    | Err(_) => Vec::new(),
  }
}

fn run_music_stream(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  let jazz_log = Arc::new(Mutex::new(Vec::new()));
  let music_log = Arc::new(Mutex::new(Vec::new()));

  let jazz_listener = {
    let log = Arc::clone(&jazz_log);
    system.actor_of(Props::new(move || MusicListener { name: "jazzListener", log: Arc::clone(&log) }))
  };
  let music_listener = {
    let log = Arc::clone(&music_log);
    system.actor_of(Props::new(move || MusicListener { name: "musicListener", log: Arc::clone(&log) }))
  };

  let stream = system.event_stream();
  stream.declare_subclass::<Jazz, AllKindsOfMusic>();
  stream.declare_subclass::<Electronic, AllKindsOfMusic>();
  stream.subscribe(Some(jazz_listener), EventClass::of::<Jazz>());
  stream.subscribe(Some(music_listener), EventClass::of::<AllKindsOfMusic>());

  stream.publish(Electronic { artist: "Parov Stelar" });
  stream.publish(Jazz { artist: "Sonny Rollins" });
  system.run_until_idle();

  for line in drain_log(&jazz_log) {
    writeln!(out, "[event-stream] {line}")?;
  }
  for line in drain_log(&music_log) {
    writeln!(out, "[event-stream] {line}")?;
  }
  Ok(())
}

fn spawn_observer(system: &mut ActorSystem, log: &Arc<Mutex<Vec<String>>>) -> ActorRef {
  let shared = Arc::clone(log);
  system.actor_of(Props::new(move || DeadLetterObserver { log: Arc::clone(&shared) }))
}

fn run_dead_letters(system: &mut ActorSystem, out: &mut dyn Write) -> io::Result<()> {
  system.register_dead_letter_suppression::<SuppressedNotice>();

  let dead_log = Arc::new(Mutex::new(Vec::new()));
  let suppressed_log = Arc::new(Mutex::new(Vec::new()));
  let all_log = Arc::new(Mutex::new(Vec::new()));

  let dead_listener = spawn_observer(system, &dead_log);
  let suppressed_listener = spawn_observer(system, &suppressed_log);
  let all_listener = {
    let log = Arc::clone(&all_log);
    system.actor_of(Props::new(move || AllDeadLettersObserver { log: Arc::clone(&log) }))
  };

  let stream = system.event_stream();
  stream.subscribe(Some(dead_listener), EventClass::of::<DeadLetter>());
  stream.subscribe(Some(suppressed_listener), EventClass::of::<SuppressedDeadLetter>());
  stream.subscribe(Some(all_listener), EventClass::of::<AllDeadLetters>());

  let target = system.actor_of(Props::new(|| ShortLivedWorker));
  system.stop(&target);
  system.run_until_idle();

  target.tell(NormalNotice("order-1"), system.dead_letters());
  target.tell(SuppressedNotice("heartbeat-1"), system.dead_letters());
  system.run_until_idle();

  for line in drain_log(&dead_log) {
    writeln!(out, "[dead-letters] {line}")?;
  }
  for line in drain_log(&suppressed_log) {
    writeln!(out, "[suppressed-dead-letters] {line}")?;
  }
  for line in drain_log(&all_log) {
    writeln!(out, "[all-dead-letters] {line}")?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-event-stream-dead-letter", Arc::new(ChannelBoundary::new()), setup);

  run_music_stream(&mut system, out)?;
  run_dead_letters(&mut system, out)?;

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
