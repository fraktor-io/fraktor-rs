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

//! Values that nobody takes, whose `Drop` panics on the thread of the sender (#3986, #3953).
//!
//! A panic that meets another one ends the process, so every test runs in a child process.
//!
//! Also replays `../kernel/specs/boundary/unsubscribed_or_orphan_drop_boundary.qnt` against real
//! systems, one child process for each value. A process that aborts is then a difference from the model.

mod support {
  mod orphan_drops;
  mod replay_trail;
  pub(super) use orphan_drops::{
    publish, send, send_beside_a_sink, Listener, Raised, Route, Shown, DROP_PANIC, LETTERS, LOGGED,
  };
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use std::process::{self, Command, ExitStatus};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::logging::Error;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{
  differences_after, publish, send, send_beside_a_sink, Compared, Differences, Fields, Listener, Raised, Route, Shown,
  Trail, DROP_PANIC, LETTERS, LOGGED,
};

const SPEC: &str = "../kernel/specs/boundary/unsubscribed_or_orphan_drop_boundary.qnt";
const MAIN: &str = "unsubscribed_or_orphan_drop_boundary";
const SEED: &str = "0x3986";
/// The steps of the model whose walks send every value together. One trace file for all of them would be too large.
const PARTS: [&str; 5] = ["stepLonely", "stepShared", "stepSpread", "stepQueued", "stepPosted"];
const WALKS: (usize, usize) = (420, 2);
const MUTANT_WALKS: (usize, usize) = (60, 2);
const IN_CHILD: &str = "FRAKTOR_ORPHAN_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself. Returns what it wrote.
fn in_a_child_process(name: &str, body: impl FnOnce()) -> Option<String> {
  if env::var_os(IN_CHILD).is_some() {
    body();
    return None;
  }
  let (status, text) = run_child(name, "all");
  assert!(status.success(), "{name} ended with {status}:\n{text}");
  assert!(text.contains("1 passed"), "the child ran no test:\n{text}");
  Some(text)
}

/// Runs the test `name` with `told` in a child process, and returns its end and what it wrote.
fn run_child(name: &str, told: &str) -> (ExitStatus, String) {
  static CHILDREN: AtomicUsize = AtomicUsize::new(0);
  let child = CHILDREN.fetch_add(1, Ordering::SeqCst);
  let output = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("orphan-drop-{}-{child}.txt", process::id()));
  let sink = File::create(&output).expect("a file for the output of the child");
  let mut child = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, told)
    .stdout(sink.try_clone().expect("a second handle of the file"))
    .stderr(sink)
    .spawn()
    .expect("the test binary runs again");
  let deadline = Instant::now() + dilated(Duration::from_secs(20));
  let status = loop {
    if let Some(status) = child.try_wait().expect("the state of the child") {
      break Some(status);
    }
    if Instant::now() >= deadline {
      child.kill().expect("the child ends");
      child.wait().expect("the child is gone");
      break None;
    }
    thread::sleep(dilated(Duration::from_millis(1)));
  };
  let text = fs::read(&output).expect("the output of the child");
  fs::remove_file(&output).expect("the file goes");
  let text = String::from_utf8_lossy(&text).into_owned();
  let status = status.unwrap_or_else(|| panic!("{name} hangs with {told}:\n{text}"));
  (status, text)
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

const fn shown(heard: usize, errors: usize, raised: Raised) -> Shown {
  Shown { heard, errors, dropped: 1, answers: 0, letters: 0, raised }
}

/// Sends a value along `route` for each listener, and checks what has come of it: first when its drop
/// is quiet, and then when it panics.
fn assert_shows(name: &str, route: Route, expected: &[(Listener, Shown, Shown)]) -> Option<String> {
  in_a_child_process(name, || {
    for (listener, quiet, loud) in expected {
      for (drop_panics, expected) in [(false, quiet), (true, loud)] {
        let shown = send(route, *listener, drop_panics);
        assert_eq!(shown, *expected, "{route:?}, {listener:?}, the drop panics: {drop_panics}");
      }
    }
  })
}

/// Nobody hears of the value. The log of a running system gets one error when its drop panics, and what
/// the reader of the log does with that reaches the sender no more than the drop does.
const LOGGED_ONCE: [(Listener, Shown, Shown); 4] = {
  let quiet = shown(0, 0, Raised::NoPanic);
  let loud = shown(0, 1, Raised::NoPanic);
  [
    (Listener::Nobody, quiet, loud),
    (Listener::LogPanics, quiet, loud),
    (Listener::LogPublishes, quiet, Shown { answers: 1, ..loud }),
    (Listener::LogTells, quiet, Shown { answers: 1, ..loud }),
  ]
};

/// A subscriber or a routee hears of the value, and its own panic is the one that the sender sees.
const HEARD: [(Listener, Shown, Shown); 2] = [
  (Listener::Hears, shown(1, 0, Raised::NoPanic), shown(1, 1, Raised::NoPanic)),
  (Listener::Panics, shown(1, 0, Raised::ByListener), shown(1, 1, Raised::ByListener)),
];

/// The cell of a stopped actor catches the panic of a subscriber, and logs it (`dungeon/Dispatch.scala:136-148`).
const STOPPED_ACTOR: [(Listener, Shown, Shown); 2] =
  [HEARD[0], (Listener::Panics, shown(1, 1, Raised::NoPanic), shown(1, 2, Raised::NoPanic))];

/// The subscriber raises more letters. They are published behind it, unless its panic drops them unheard.
const RAISED: [(Listener, Shown, Shown); 2] = [
  (
    Listener::RaisesLetters,
    with_letters(1 + LETTERS, 0, Raised::NoPanic),
    with_letters(1 + LETTERS, 1 + LETTERS, Raised::NoPanic),
  ),
  (Listener::RaisesAndPanics, with_letters(1, 0, Raised::ByListener), with_letters(1, 1 + LETTERS, Raised::ByListener)),
];

const RAISED_AT_STOPPED_ACTOR: [(Listener, Shown, Shown); 2] = [
  RAISED[0],
  (Listener::RaisesAndPanics, with_letters(1, 1, Raised::NoPanic), with_letters(1, 2 + LETTERS, Raised::NoPanic)),
];

/// The subscriber runs the clean-up of a mailbox. What the mailbox has left waits behind the publication, as
/// raised letters do. So no panic ends the clean-up, and each one is logged.
const CLEANED_UP: [(Listener, Shown, Shown); 2] =
  [(Listener::CleansUp, RAISED[0].1, RAISED[0].2), (Listener::CleansUpAndPanics, RAISED[1].1, RAISED[1].2)];

const CLEANED_UP_AT_STOPPED_ACTOR: [(Listener, Shown, Shown); 2] =
  [CLEANED_UP[0], (Listener::CleansUpAndPanics, RAISED_AT_STOPPED_ACTOR[1].1, RAISED_AT_STOPPED_ACTOR[1].2)];

/// The reader of the log tells the dead letters one more value, which waits behind the publication under way. Its
/// drop is a part of the report that it answers, whether it is published or a panic drops it unheard.
const TOLD_IN_A_REPORT: [(Listener, Shown, Shown); 2] = [
  LOGGED_ONCE[3],
  (
    Listener::PanicsAndLogTells,
    shown(1, 0, Raised::ByListener),
    Shown { answers: 1, ..shown(1, 1, Raised::ByListener) },
  ),
];

const fn with_letters(heard: usize, errors: usize, raised: Raised) -> Shown {
  Shown { letters: LETTERS, ..shown(heard, errors, raised) }
}

/// The way belongs to no system, or its system is gone. Nobody can log anything there.
fn assert_stays_inside(name: &str, route: Route) {
  let nothing = shown(0, 0, Raised::NoPanic);
  if let Some(text) = assert_shows(name, route, &[(Listener::Nobody, nothing, nothing)]) {
    assert!(!text.contains(LOGGED), "no system is there to log it:\n{text}");
  }
}

#[test]
fn an_event_without_subscribers() {
  assert_shows("an_event_without_subscribers", Route::PublishedEvent, &LOGGED_ONCE);
}

#[test]
fn an_event_with_a_subscriber() {
  assert_shows("an_event_with_a_subscriber", Route::PublishedEvent, &HEARD);
}

#[test]
fn an_event_of_a_stream_whose_system_is_gone() {
  assert_stays_inside("an_event_of_a_stream_whose_system_is_gone", Route::StreamBehindSystem);
}

#[test]
fn a_bus_event_without_subscribers() {
  assert_shows("a_bus_event_without_subscribers", Route::BusEvent, &LOGGED_ONCE);
}

#[test]
fn a_bus_event_with_a_subscriber() {
  assert_shows("a_bus_event_with_a_subscriber", Route::BusEvent, &HEARD);
}

#[test]
fn a_message_to_the_ignore_reference() {
  assert_stays_inside("a_message_to_the_ignore_reference", Route::IgnoredMessage);
}

#[test]
fn a_message_to_a_missing_sender() {
  assert_stays_inside("a_message_to_a_missing_sender", Route::MissingSender);
}

#[test]
fn a_message_to_a_missing_path_whose_system_is_gone() {
  assert_stays_inside("a_message_to_a_missing_path_whose_system_is_gone", Route::PathBehindSystem);
}

#[test]
fn a_message_to_a_selection_whose_system_is_gone() {
  assert_stays_inside("a_message_to_a_selection_whose_system_is_gone", Route::SelectionBehindSystem);
}

#[test]
fn a_message_to_dead_letters_whose_system_is_gone() {
  assert_stays_inside("a_message_to_dead_letters_whose_system_is_gone", Route::DeadLettersBehindSystem);
}

#[test]
fn a_dead_letter_to_a_stopped_function() {
  assert_shows("a_dead_letter_to_a_stopped_function", Route::StoppedFunction, &LOGGED_ONCE);
}

#[test]
fn a_message_to_a_pattern_that_finds_nobody() {
  assert_shows("a_message_to_a_pattern_that_finds_nobody", Route::PatternWithoutMatch, &LOGGED_ONCE);
}

#[test]
fn a_message_to_the_temp_container() {
  assert_shows("a_message_to_the_temp_container", Route::TempContainer, &LOGGED_ONCE);
}

#[test]
fn an_identify_that_nobody_answers() {
  assert_shows("an_identify_that_nobody_answers", Route::UnansweredIdentify, &LOGGED_ONCE);
}

#[test]
fn a_broadcast_that_no_routee_keeps() {
  assert_shows("a_broadcast_that_no_routee_keeps", Route::BroadcastMessage, &LOGGED_ONCE);
}

#[test]
fn a_broadcast_to_a_routee() {
  assert_shows("a_broadcast_to_a_routee", Route::BroadcastMessage, &HEARD);
}

#[test]
fn a_routed_message_that_no_routee_keeps() {
  assert_shows("a_routed_message_that_no_routee_keeps", Route::RoutedMessage, &LOGGED_ONCE);
}

#[test]
fn a_routed_message_to_a_routee() {
  assert_shows("a_routed_message_to_a_routee", Route::RoutedMessage, &HEARD);
}

#[test]
fn a_broadcast_logic_whose_routees_do_not_keep_the_message() {
  assert_shows("a_broadcast_logic_whose_routees_do_not_keep_the_message", Route::LogicBroadcast, &LOGGED_ONCE);
}

#[test]
fn a_broadcast_logic_with_a_routee_that_hears() {
  assert_shows("a_broadcast_logic_with_a_routee_that_hears", Route::LogicBroadcast, &HEARD[..1]);
}

/// The router still holds the message for the last routee when one before it panics.
#[test]
fn a_broadcast_logic_with_a_routee_that_panics_before_the_last() {
  assert_shows("a_broadcast_logic_with_a_routee_that_panics_before_the_last", Route::LogicBroadcast, &HEARD[1..]);
}

#[test]
fn a_routed_message_to_an_empty_group() {
  assert_shows("a_routed_message_to_an_empty_group", Route::EmptyGroup, &LOGGED_ONCE);
}

#[test]
fn a_question_that_no_routee_keeps() {
  assert_shows("a_question_that_no_routee_keeps", Route::ScatteredMessage, &LOGGED_ONCE);
}

#[test]
fn a_question_to_a_routee() {
  assert_shows("a_question_to_a_routee", Route::ScatteredMessage, &HEARD);
}

#[test]
fn a_gossip_without_subscribers() {
  assert_shows("a_gossip_without_subscribers", Route::GossipMessage, &LOGGED_ONCE);
}

#[test]
fn a_gossip_with_a_subscriber() {
  assert_shows("a_gossip_with_a_subscriber", Route::GossipMessage, &HEARD);
}

#[test]
fn a_message_that_several_routees_do_not_keep() {
  assert_shows("a_message_that_several_routees_do_not_keep", Route::SeveralRoutees, &LOGGED_ONCE);
}

#[test]
fn a_message_to_several_routees() {
  assert_shows("a_message_to_several_routees", Route::SeveralRoutees, &HEARD);
}

#[test]
fn a_message_that_selected_routees_do_not_keep() {
  assert_shows("a_message_that_selected_routees_do_not_keep", Route::SelectedRoutees, &LOGGED_ONCE);
}

#[test]
fn a_message_to_selected_routees_whose_last_one_listens() {
  assert_shows("a_message_to_selected_routees_whose_last_one_listens", Route::SelectedRoutees, &HEARD);
}

#[test]
fn a_message_to_no_routee() {
  assert_shows("a_message_to_no_routee", Route::NoRoutee, &LOGGED_ONCE);
}

#[test]
fn a_message_to_a_stopped_actor() {
  assert_shows("a_message_to_a_stopped_actor", Route::StoppedActor, &LOGGED_ONCE);
}

#[test]
fn a_message_to_a_stopped_actor_with_a_subscriber() {
  assert_shows("a_message_to_a_stopped_actor_with_a_subscriber", Route::StoppedActor, &STOPPED_ACTOR);
}

#[test]
fn a_message_to_the_dead_letters() {
  assert_shows("a_message_to_the_dead_letters", Route::DeadLettersMessage, &LOGGED_ONCE);
}

#[test]
fn a_message_to_the_dead_letters_with_a_subscriber() {
  assert_shows("a_message_to_the_dead_letters_with_a_subscriber", Route::DeadLettersMessage, &HEARD);
}

#[test]
fn a_dead_letter_to_the_dead_letters() {
  assert_shows("a_dead_letter_to_the_dead_letters", Route::WrappedDeadLetter, &LOGGED_ONCE);
}

#[test]
fn a_dead_letter_to_the_dead_letters_with_a_subscriber() {
  assert_shows("a_dead_letter_to_the_dead_letters_with_a_subscriber", Route::WrappedDeadLetter, &HEARD);
}

#[test]
fn a_message_to_a_stopped_function() {
  assert_shows("a_message_to_a_stopped_function", Route::StoppedFunctionMessage, &LOGGED_ONCE);
}

#[test]
fn a_message_to_a_stopped_function_with_a_subscriber() {
  assert_shows("a_message_to_a_stopped_function_with_a_subscriber", Route::StoppedFunctionMessage, &HEARD);
}

#[test]
fn a_message_to_a_missing_path() {
  assert_shows("a_message_to_a_missing_path", Route::MissingPath, &LOGGED_ONCE);
}

#[test]
fn a_message_to_a_missing_path_with_a_subscriber() {
  assert_shows("a_message_to_a_missing_path_with_a_subscriber", Route::MissingPath, &HEARD);
}

#[test]
fn a_message_to_a_selection_without_an_actor() {
  assert_shows("a_message_to_a_selection_without_an_actor", Route::MissingSelection, &LOGGED_ONCE);
}

#[test]
fn a_message_to_a_selection_without_an_actor_with_a_subscriber() {
  assert_shows("a_message_to_a_selection_without_an_actor_with_a_subscriber", Route::MissingSelection, &HEARD);
}

#[test]
fn a_suppressed_message_to_the_dead_letters() {
  assert_shows("a_suppressed_message_to_the_dead_letters", Route::SuppressedMessage, &LOGGED_ONCE);
}

#[test]
fn a_suppressed_message_to_the_dead_letters_with_a_subscriber() {
  assert_shows("a_suppressed_message_to_the_dead_letters_with_a_subscriber", Route::SuppressedMessage, &HEARD);
}

#[test]
fn a_dead_letter_on_the_thread_of_its_sender() {
  assert_shows("a_dead_letter_on_the_thread_of_its_sender", Route::SenderThreadLetter, &LOGGED_ONCE);
}

#[test]
fn a_dead_letter_on_the_thread_of_its_sender_with_a_subscriber() {
  assert_shows("a_dead_letter_on_the_thread_of_its_sender_with_a_subscriber", Route::SenderThreadLetter, &HEARD);
}

#[test]
fn letters_that_a_subscriber_raises() {
  assert_shows("letters_that_a_subscriber_raises", Route::WrappedDeadLetter, &RAISED);
}

#[test]
fn letters_that_a_subscriber_raises_on_the_thread_of_the_sender() {
  assert_shows("letters_that_a_subscriber_raises_on_the_thread_of_the_sender", Route::SenderThreadLetter, &RAISED);
}

#[test]
fn letters_that_a_subscriber_raises_at_a_stopped_actor() {
  assert_shows("letters_that_a_subscriber_raises_at_a_stopped_actor", Route::StoppedActor, &RAISED_AT_STOPPED_ACTOR);
}

#[test]
fn a_mailbox_that_is_cleaned_up_in_a_publication() {
  assert_shows("a_mailbox_that_is_cleaned_up_in_a_publication", Route::WrappedDeadLetter, &CLEANED_UP);
}

#[test]
fn a_mailbox_that_is_cleaned_up_in_a_publication_on_the_thread_of_the_sender() {
  let name = "a_mailbox_that_is_cleaned_up_in_a_publication_on_the_thread_of_the_sender";
  assert_shows(name, Route::SenderThreadLetter, &CLEANED_UP);
}

#[test]
fn a_mailbox_that_is_cleaned_up_in_a_publication_of_a_stopped_actor() {
  let name = "a_mailbox_that_is_cleaned_up_in_a_publication_of_a_stopped_actor";
  assert_shows(name, Route::StoppedActor, &CLEANED_UP_AT_STOPPED_ACTOR);
}

#[test]
fn a_letter_that_the_reader_of_the_log_tells() {
  assert_shows("a_letter_that_the_reader_of_the_log_tells", Route::DeadLettersMessage, &TOLD_IN_A_REPORT);
}

#[test]
fn a_letter_that_the_reader_of_the_log_tells_on_the_thread_of_the_sender() {
  let name = "a_letter_that_the_reader_of_the_log_tells_on_the_thread_of_the_sender";
  assert_shows(name, Route::SenderThreadLetter, &TOLD_IN_A_REPORT);
}

/// The event sink of a system is handed each dead letter behind the subscribers, in the same publication.
#[test]
fn dead_letters_beside_an_event_sink() {
  in_a_child_process("dead_letters_beside_an_event_sink", || {
    for (route, listener, drop_panics) in Case::all().into_iter().map(Case::into_parts) {
      if route >= Route::StoppedActor {
        let expected = send(route, listener, drop_panics);
        let shown = send_beside_a_sink(route, listener, drop_panics);
        assert_eq!(shown, expected, "{route:?}, {listener:?}, the drop panics: {drop_panics}");
      }
    }
  });
}

/// The log names the panic of the drop, and not the value, which is gone.
#[test]
fn the_line_of_a_failed_drop() {
  in_a_child_process("the_line_of_a_failed_drop", || {
    let (logged, dropped) = publish(|value| value);
    assert_eq!(logged, [(LOGGED.to_string(), Some(DROP_PANIC.to_string()))]);
    assert_eq!(dropped, 1);
  });
}

/// An `Error` keeps the panic of its own cause inside. So the log never answers an error with another one.
#[test]
fn an_error_whose_cause_panics_as_it_is_dropped() {
  in_a_child_process("an_error_whose_cause_panics_as_it_is_dropped", || {
    let (logged, dropped) = publish(|value| {
      let cause = FailureCause::from_actor_error(ActorError::from_panic_payload(Box::new(value)));
      Error::with_failure_cause(&cause, "test".to_string(), 0, "a failure")
    });
    let texts: Vec<_> = logged.iter().map(|(text, _)| text.as_str()).collect();
    assert_eq!(texts, ["a failure"]);
    assert_eq!(dropped, 1);
  });
}

/// A value that a walk of the model sends.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase")]
struct Case {
  route: Route,
  listener: Listener,
  drop_panics: bool,
}

impl Case {
  /// Every value of the model: each way with each listener that hears of something there.
  fn all() -> Vec<Self> {
    let logged = [Listener::Nobody, Listener::LogPanics, Listener::LogPublishes, Listener::LogTells];
    let queued = [
      Listener::Nobody,
      Listener::Hears,
      Listener::Panics,
      Listener::LogPanics,
      Listener::LogPublishes,
      Listener::LogTells,
      Listener::RaisesLetters,
      Listener::RaisesAndPanics,
      Listener::CleansUp,
      Listener::CleansUpAndPanics,
      Listener::PanicsAndLogTells,
    ];
    let heard = &queued[..6];
    let posted = [heard, &queued[10..]].concat();
    let listeners: [(Route, &[Listener]); 29] = [
      (Route::PublishedEvent, heard),
      (Route::StreamBehindSystem, &[Listener::Nobody]),
      (Route::BusEvent, heard),
      (Route::IgnoredMessage, &[Listener::Nobody]),
      (Route::MissingSender, &[Listener::Nobody]),
      (Route::PathBehindSystem, &[Listener::Nobody]),
      (Route::SelectionBehindSystem, &[Listener::Nobody]),
      (Route::DeadLettersBehindSystem, &[Listener::Nobody]),
      (Route::StoppedFunction, &logged),
      (Route::PatternWithoutMatch, &logged),
      (Route::TempContainer, &logged),
      (Route::UnansweredIdentify, &logged),
      (Route::BroadcastMessage, heard),
      (Route::RoutedMessage, heard),
      (Route::LogicBroadcast, heard),
      (Route::EmptyGroup, &logged),
      (Route::ScatteredMessage, heard),
      (Route::GossipMessage, heard),
      (Route::SeveralRoutees, heard),
      (Route::SelectedRoutees, heard),
      (Route::NoRoutee, &logged),
      (Route::StoppedActor, &queued[..10]),
      (Route::DeadLettersMessage, &posted),
      (Route::WrappedDeadLetter, &queued[..10]),
      (Route::StoppedFunctionMessage, heard),
      (Route::MissingPath, &posted),
      (Route::MissingSelection, &posted),
      (Route::SuppressedMessage, heard),
      (Route::SenderThreadLetter, &queued),
    ];
    let pairs = listeners.into_iter().flat_map(|(route, listeners)| listeners.iter().map(move |on| (route, *on)));
    pairs.flat_map(|(route, listener)| [false, true].map(|drop_panics| Self { route, listener, drop_panics })).collect()
  }

  fn into_parts(self) -> (Route, Listener, bool) {
    (self.route, self.listener, self.drop_panics)
  }

  /// Sends this value in a child process. An aborted one has shown nothing but its end.
  fn send_in_a_child(self) -> Shown {
    let place = Self::all().iter().position(|case| *case == self).expect("the test knows every value of the model");
    let (status, text) = run_child(ONE_VALUE, &place.to_string());
    if status.code().is_none() {
      return Shown { raised: Raised::Aborted, ..Shown::NOTHING };
    }
    assert!(status.success(), "{self:?} ended with {status}:\n{text}");
    let line = text.split(SHOWN).nth(1).and_then(|rest| rest.lines().next());
    Shown::parse(line.unwrap_or_else(|| panic!("{self:?} has shown nothing:\n{text}")))
  }
}

/// The test that sends one value as a child of a replay.
const ONE_VALUE: &str = "a_child_tells_its_parent_what_a_value_has_shown";
/// What stands before the result of a child in its output.
const SHOWN: &str = "the value has shown: ";

#[test]
fn a_child_tells_its_parent_what_a_value_has_shown() {
  if let Ok(place) = env::var(IN_CHILD) {
    let case = Case::all()[place.parse::<usize>().expect("the place of a value")];
    let shown = send(case.route, case.listener, case.drop_panics);
    return writeln!(io::stdout(), "\n{SHOWN}{shown}").expect("the parent reads the output");
  }
  let case = Case { route: Route::BusEvent, listener: Listener::Panics, drop_panics: false };
  assert_eq!(case.send_in_a_child(), shown(1, 0, Raised::ByListener));
}

impl Fields for Shown {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("heard", self.heard.to_string()),
      ("errors", self.errors.to_string()),
      ("dropped", self.dropped.to_string()),
      ("answers", self.answers.to_string()),
      ("letters", self.letters.to_string()),
      ("raised", format!("{:?}", self.raised)),
    ]
  }
}

/// The steps of the model that send the value. In the second one a subscriber runs the clean-up of a mailbox.
const SENDS: [&str; 2] = ["send", "cleanUpInPublication"];

struct DropDriver {
  case: Option<Case>,
  shown: Shown,
  trail: Rc<RefCell<Trail>>,
  /// What each value has shown. A walk that sends one again gets the same.
  sent: Rc<RefCell<BTreeMap<Case, Shown>>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for DropDriver {
  type State = Compared<Shown>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    // A difference behind a send names the value. The broken steps have names of their own.
    let place = match self.case.filter(|_| SENDS.contains(&action)) {
      | Some(Case { route, listener, drop_panics }) => {
        format!("{action} by {route:?} to {listener:?}, the drop panics: {drop_panics}")
      },
      | None => action.to_string(),
    };
    if !self.trail.borrow_mut().begin(&place) {
      return Ok(());
    }
    match action {
      | "init" => (self.case, self.shown) = (None, Shown::NOTHING),
      | "prepareAny" | "prepareFor" | "prepareOne" | "prepareAlong" => {
        self.case = Some(pick(step, "parcel")?);
      },
      | "rest" => {},
      | action if SENDS.contains(&action) || MUTANTS.iter().any(|(mutant, _)| action == format!("mutant{mutant}")) => {
        let case = self.case.expect("the walk has a value");
        self.shown = *self.sent.borrow_mut().entry(case).or_insert_with(|| case.send_in_a_child());
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DropDriver {
  type State = Compared<Shown>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<DropDriver> for Compared<Shown> {
  fn from_driver(driver: &DropDriver) -> QuintResult<Self> {
    Ok(Self::observed(driver.shown, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, BTreeMap<Case, Shown>) {
  let (trail, sent) = (Rc::default(), Rc::default());
  let driver = DropDriver { case: None, shown: Shown::NOTHING, trail: Rc::clone(&trail), sent: Rc::clone(&sent) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let sent = sent.borrow().clone();
  (differences, sent)
}

fn matches_the_spec(mode: ReplayMode) {
  let (mut differences, mut sent) = (Differences::new(), BTreeSet::new());
  for part in PARTS {
    let (found, values) = replay(mode, part, WALKS);
    differences.extend(found);
    sent.extend(values.into_keys());
  }
  assert_eq!(differences, Differences::new(), "the end of a value follows {MAIN}.qnt");
  assert_eq!(sent, BTreeSet::from_iter(Case::all()), "the walks send every value");
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

/// What a drop in the open changes where no system is there to log it.
const ESCAPES: &[ExpectedDiff] = &[("raised", "ByDrop", "NoPanic")];
/// The same where a system is.
const ESCAPES_UNLOGGED: &[ExpectedDiff] = &[("raised", "ByDrop", "NoPanic"), ("errors", "0", "1")];

/// Each broken step of the model, with the fields in which the kernel differs from it.
const MUTANTS: [(&str, &[ExpectedDiff]); 47] = [
  ("PublishedEventEscapes", ESCAPES_UNLOGGED),
  ("StreamBehindSystemEscapes", ESCAPES),
  ("BusEventEscapes", ESCAPES_UNLOGGED),
  ("IgnoredMessageEscapes", ESCAPES),
  ("MissingSenderEscapes", ESCAPES),
  ("PathBehindSystemEscapes", ESCAPES),
  ("SelectionBehindSystemEscapes", ESCAPES),
  ("DeadLettersBehindSystemEscapes", ESCAPES),
  ("StoppedFunctionEscapes", ESCAPES_UNLOGGED),
  ("PatternWithoutMatchEscapes", ESCAPES_UNLOGGED),
  ("TempContainerEscapes", ESCAPES_UNLOGGED),
  ("UnansweredIdentifyEscapes", ESCAPES_UNLOGGED),
  ("BroadcastMessageEscapes", ESCAPES_UNLOGGED),
  ("RoutedMessageEscapes", ESCAPES_UNLOGGED),
  ("LogicBroadcastEscapes", ESCAPES_UNLOGGED),
  ("EmptyGroupEscapes", ESCAPES_UNLOGGED),
  ("ScatteredMessageEscapes", ESCAPES_UNLOGGED),
  ("GossipMessageEscapes", ESCAPES_UNLOGGED),
  ("SeveralRouteesEscapes", ESCAPES_UNLOGGED),
  ("SelectedRouteesEscapes", ESCAPES_UNLOGGED),
  ("NoRouteeEscapes", ESCAPES_UNLOGGED),
  ("StoppedActorEscapes", ESCAPES_UNLOGGED),
  ("DeadLettersMessageEscapes", ESCAPES_UNLOGGED),
  ("WrappedDeadLetterEscapes", ESCAPES_UNLOGGED),
  ("StoppedFunctionMessageEscapes", ESCAPES_UNLOGGED),
  ("MissingPathEscapes", ESCAPES_UNLOGGED),
  ("MissingSelectionEscapes", ESCAPES_UNLOGGED),
  ("SuppressedMessageEscapes", ESCAPES_UNLOGGED),
  ("SenderThreadLetterEscapes", ESCAPES_UNLOGGED),
  ("SharedQueueGoesAtOnce", &[("raised", "Aborted", "ByListener")]),
  ("ThreadQueueGoesAtOnce", &[("raised", "Aborted", "ByListener")]),
  ("QueueIsSilent", &[("errors", "1", "3")]),
  ("QueueStays", &[("errors", "1", "3"), ("letters", "0", "2")]),
  ("CleanupEndsEarly", &[("heard", "2", "3"), ("errors", "1", "3")]),
  ("CleanupIsSilent", &[("errors", "1", "3")]),
  ("CleanupGoesAtOnce", &[("raised", "Aborted", "ByListener")]),
  ("CellPassesPanicOn", &[("raised", "ByListener", "NoPanic"), ("errors", "1", "2")]),
  ("DropIsSilent", &[("errors", "0", "1")]),
  ("DropIsLoggedTwice", &[("errors", "2", "1")]),
  ("PanicsMeet", &[("raised", "Aborted", "ByListener")]),
  ("ListenerPanicIsLost", &[("raised", "NoPanic", "ByListener")]),
  ("LogPanicGoesOn", &[("raised", "ByListener", "NoPanic")]),
  ("LogFeedsItself", &[("errors", "2", "1"), ("answers", "2", "1")]),
  ("SharedQueueFeedsLog", &[("errors", "2", "1"), ("answers", "2", "1")]),
  ("ThreadQueueFeedsLog", &[("errors", "2", "1"), ("answers", "2", "1")]),
  ("DroppedLetterFeedsLog", &[("errors", "2", "1"), ("answers", "2", "1")]),
  ("ValueStays", &[("dropped", "0", "1")]),
];

fn rejects_each_mutant(mode: ReplayMode) {
  for (mutant, expected) in MUTANTS {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn orphan_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn orphan_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn orphan_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn orphan_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
