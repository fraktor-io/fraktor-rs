// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Property-based test of the lines `LoggingReceive` publishes (#3040), against
// Pekko v2.0.0 `LoggingReceive`
// (actor/src/main/scala/org/apache/pekko/event/LoggingReceive.scala:62-75, 87-106)
// and `Logging.classFor` (event/Logging.scala:552-557).
//
// Each case draws a stream level (Off included), the level of the receive, a
// label and a message that the receive does or does not define, and sends the
// message to a real actor. One line comes out, on the channel of its level,
// exactly when `pekko.actor.debug.receive` is on and the stream's level is at
// least the receive's. The actor handles a defined message in every case.
// These are not ports of Pekko cases and are not counted in the ledger. The
// inputs come from a fixed-seed SplitMix64, so a failure repeats; every failure
// message names the seed and the case.

use std::mem;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, Info, LogEvent, LogLevel, LoggingReceive, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Receive};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventLogLevel;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};

use crate::support::SplitMix64;

const SEEDS: [u64; 4] = [0x3040, 0x0f11_7e40, 0xfeed_face, 0x7777_0000_1111];
const CASES: usize = 60;
const DEFINED: &str = "defined";
const UNDEFINED: &str = "undefined";

const STREAM_LEVELS: [LogLevel; 5] =
  [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug];

/// The levels of an event, each with Pekko's id.
const EVENT_LEVELS: [(i64, EventLogLevel); 4] =
  [(1, EventLogLevel::Error), (2, EventLogLevel::Warning), (3, EventLogLevel::Info), (4, EventLogLevel::Debug)];

/// Pekko's id of a stream level: Off is below every level.
fn stream_id(level: LogLevel) -> i64 {
  match level {
    | LogLevel::Off => i64::MIN,
    | LogLevel::Error => 1,
    | LogLevel::Warning => 2,
    | LogLevel::Info => 3,
    | LogLevel::Debug => 4,
  }
}

fn pick<T: Copy>(rng: &mut SplitMix64, items: &[T]) -> T {
  items[usize::try_from(rng.below(items.len() as u64)).expect("an index")]
}

/// A line that reached a subscriber: the id of the channel it subscribed to,
/// the id of the event's type, the source and the text.
#[derive(Clone, Debug, PartialEq)]
struct Line {
  channel: i64,
  event: i64,
  source: String,
  text: String,
}

fn line(channel: i64, message: &Message) -> Option<Line> {
  let (event, log): (i64, &dyn LogEvent) = if let Some(error) = message.downcast_ref::<Error>() {
    (1, error)
  } else if let Some(warning) = message.downcast_ref::<Warning>() {
    (2, warning)
  } else if let Some(info) = message.downcast_ref::<Info>() {
    (3, info)
  } else {
    (4, message.downcast_ref::<Debug>()?)
  };
  Some(Line { channel, event, source: log.log_source().to_owned(), text: log.message()?.to_owned() })
}

struct DefinedOnly(Arc<Mutex<usize>>);

impl Receive for DefinedOnly {
  fn is_defined_at(&self, _: &ActorContext<'_>, message: &Message) -> bool {
    message.downcast_ref::<&str>() == Some(&DEFINED)
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {
    *self.0.lock().expect("the count") += 1;
  }
}

struct Logged(Box<dyn Receive>);

impl Actor for Logged {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.receive(context, message);
    Ok(())
  }
}

/// Starts a system whose four channels write to the returned lines.
fn recording_system(receive_debug: bool) -> (ActorSystem, Arc<Mutex<Vec<Line>>>) {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(DebugSettings::defaults().with_receive(receive_debug)).and(dispatchers);
  let mut system = ActorSystem::with_setup("LoggingReceiveProperty", Arc::new(ChannelBoundary::new()), setup);
  let lines = Arc::new(Mutex::new(Vec::new()));
  for (channel, level) in EVENT_LEVELS {
    let recorded = Arc::clone(&lines);
    let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
      recorded.lock().expect("the lines").extend(line(channel, &message));
    });
    assert!(system.event_stream().subscribe(Some(recorder), level.event_class()));
  }
  (system, lines)
}

#[test]
fn logging_receive_publishes_a_line_exactly_when_pekko_does() {
  for seed in SEEDS {
    for receive_debug in [true, false] {
      let mut rng = SplitMix64::new(seed);
      let (mut system, lines) = recording_system(receive_debug);
      let handled = Arc::new(Mutex::new(0));
      for case in 0..CASES {
        let stream_level = pick(&mut rng, &STREAM_LEVELS);
        let (event_id, level) = pick(&mut rng, &EVENT_LEVELS);
        let label = pick(&mut rng, &[None, Some("busy"), Some("")]);
        let message = pick(&mut rng, &[DEFINED, UNDEFINED]);
        let count = Arc::clone(&handled);
        let props = Props::with_context(move |context| {
          let receive = Box::new(DefinedOnly(Arc::clone(&count)));
          Logged(match label {
            | None => LoggingReceive::apply_with_level(context, level, receive),
            | Some(label) => LoggingReceive::with_label(context, Some(label), level, receive),
          })
        });
        let actor = TestActorRef::from_props(&mut system, props);
        system.event_stream().set_log_level(stream_level);
        lines.lock().expect("the lines").clear();
        *handled.lock().expect("the count") = 0;

        actor.tell(message, system.dead_letters());

        let source = actor.actor_ref().path().to_string();
        let mut published = mem::take(&mut *lines.lock().expect("the lines"));
        published.retain(|line| line.source == source);
        let state = label.map_or_else(String::new, |label| format!(" in state {label}"));
        let word = if message == DEFINED { "handled" } else { "unhandled" };
        let text = format!("received {word} message {message} from {}{state}", system.dead_letters());
        let expected = if receive_debug && stream_id(stream_level) >= event_id {
          vec![Line { channel: event_id, event: event_id, source, text }]
        } else {
          Vec::new()
        };
        assert_eq!(
          published, expected,
          "seed {seed:#x} case {case}: receive at {level:?}, stream at {stream_level:?}, debug.receive {receive_debug}"
        );
        assert_eq!(
          *handled.lock().expect("the count"),
          usize::from(message == DEFINED),
          "seed {seed:#x} case {case}: the receive handles exactly a defined message"
        );
      }
    }
  }
}
