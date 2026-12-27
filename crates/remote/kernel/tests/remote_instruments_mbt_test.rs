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

//! Metadata of remote instruments: malformed sections, the hooks around a message, and the replay
//! of `specs/interface/remote_instruments_contract.qnt` (#446).

use std::{
  cell::RefCell,
  collections::BTreeSet,
  mem,
  path::Path,
  rc::Rc,
  sync::{Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_remote_kernel::kernel::instrument::{
  InstrumentDiagnostic, InstrumentError, InstrumentedMessage, MetadataEntries, RemoteInstrument, RemoteInstruments,
  RemoteMessage,
};
use fraktor_remote_kernel_domain::instrument_metadata::InstrumentId;
use fraktor_remote_testkit::FakeClock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

/// What instruments did or logged, in order.
type Calls = Arc<Mutex<Vec<String>>>;

fn take(calls: &Calls) -> Vec<String> {
  mem::take(&mut calls.lock().expect("no instrument panicked"))
}

/// Room for the entries of three instruments, each a word and two bytes.
const ROOM: usize = 18;

struct Recorder {
  id: u8,
  broken: bool,
  large: bool,
  timed: bool,
  calls: Calls,
}

impl Recorder {
  fn record(&self, call: String) -> Result<(), InstrumentError> {
    self.calls.lock().expect("no instrument panicked").push(call);
    if self.broken {
      Err(InstrumentError::new("broken"))
    } else {
      Ok(())
    }
  }
}

impl RemoteInstrument<u32> for Recorder {
  fn identifier(&self) -> InstrumentId {
    InstrumentId::new(self.id).expect("an identifier")
  }

  fn serialization_timing_enabled(&self) -> bool {
    self.timed
  }

  fn write_metadata(
    &mut self,
    message: &InstrumentedMessage<'_, u32>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    // An instrument that has nothing to say about the message writes nothing.
    if message.message != RemoteMessage::User(&0) {
      write(&[self.id]);
      write(&[self.id]);
    }
    if self.large {
      write(&[self.id; ROOM]);
    }
    self.record(format!("write {}", self.id))
  }

  fn message_sent(
    &mut self,
    message: &InstrumentedMessage<'_, u32>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError> {
    self.record(format!("sent {} {message:?} {size} {time:?}", self.id))
  }

  fn read_metadata(&mut self, _: &InstrumentedMessage<'_, u32>, frame: &[u8]) -> Result<(), InstrumentError> {
    // The replay cuts an entry after its first byte. Anything but the whole entry is spelled out.
    if frame.starts_with(&[self.id, self.id]) {
      self.record(format!("read {}", self.id))
    } else {
      self.record(format!("read {} {frame:?}", self.id))
    }
  }

  fn message_received(
    &mut self,
    message: &InstrumentedMessage<'_, u32>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError> {
    self.record(format!("received {} {message:?} {size} {time:?}", self.id))
  }
}

/// Instruments `ids`, held in descending order; those in `broken` fail whatever they do.
fn recorders(ids: &BTreeSet<u8>, broken: &BTreeSet<u8>, calls: &Calls) -> Vec<Recorder> {
  let recorder =
    |&id: &u8| Recorder { id, broken: broken.contains(&id), large: false, timed: false, calls: calls.clone() };
  ids.iter().rev().map(recorder).collect()
}

fn instruments(
  recorders: Vec<Recorder>,
  log: impl FnMut(InstrumentDiagnostic<'_>) + Send + 'static,
) -> RemoteInstruments<u32> {
  let boxed = |recorder| Box::new(recorder) as Box<dyn RemoteInstrument<u32>>;
  RemoteInstruments::new(recorders.into_iter().map(boxed).collect(), FakeClock::default(), log)
}

/// A log that keeps the text of each diagnostic.
fn text_log(log: &Calls) -> impl FnMut(InstrumentDiagnostic<'_>) + Send + 'static {
  let log = log.clone();
  move |diagnostic| log.lock().expect("no instrument panicked").push(diagnostic.to_string())
}

const MESSAGE: InstrumentedMessage<'static, u32> =
  InstrumentedMessage { recipient: Some("pekko://b/user/b"), message: RemoteMessage::User(&7), sender: None };

/// What the instruments `ids` read and log for a section of `length` bytes at the start of `received`.
fn read(ids: &[u8], received: &[u8], length: usize) -> (Vec<String>, Vec<String>) {
  let (calls, log) = (Calls::default(), Calls::default());
  let recorders = recorders(&ids.iter().copied().collect(), &BTreeSet::new(), &calls);
  instruments(recorders, text_log(&log)).deserialize(&MESSAGE, MetadataEntries::new(received, length));
  (take(&calls), take(&log))
}

const MALFORMED: &str = "Skipping further deserialization of remaining RemoteInstruments due to a malformed entry";

fn no_data(id: u8) -> String {
  format!("Skipping local RemoteInstrument {id} that has no matching data in the message")
}

// `RemoteInstrument.scala:291-341`: the buffer refuses a position behind its end, after the call.
#[test]
fn an_entry_that_the_frame_cuts_is_read_as_far_as_it_was_received() {
  let first = [2, 0, 0, 4, 1, 1];
  let section = |rest: &[u8]| [first.as_slice(), rest].concat();
  let malformed = || vec![MALFORMED.to_owned()];
  for (ids, rest, calls, log) in [
    ([1, 2, 3], [2, 0, 0, 8, 2].as_slice(), vec!["read 1", "read 2 [2]"], malformed()),
    ([1, 2, 3], &[2, 0, 0, 8], vec!["read 1", "read 2 []"], malformed()),
    ([1, 2, 31], &[0xFF, 0xFF, 0xFF, 0x7F, 9], vec!["read 1", "read 31 [9]"], vec![no_data(2), MALFORMED.to_owned()]),
    // Nobody reads the entry, and nobody is left to read the ones behind it.
    ([1, 2, 3], &[0xFF, 0xFF, 0xFF, 0x7F, 9], vec!["read 1"], vec![no_data(2), no_data(3)]),
    // The word itself is cut.
    ([1, 2, 3], &[2, 0, 0], vec!["read 1"], malformed()),
  ] {
    let section = section(rest);
    let calls: Vec<String> = calls.into_iter().map(str::to_owned).collect();
    assert_eq!(read(&ids, &section, section.len()), (calls, log), "{rest:?}");
    assert_eq!(read(&[], &section, section.len()), (Vec::new(), malformed()), "{rest:?}");
    assert_eq!(MetadataEntries::new(&section, section.len()).count(), 1);
  }
  assert_eq!(read(&[1, 2], &[], 0), (Vec::new(), Vec::new()));
}

// `RemoteInstrument.scala:301-311`: the buffer stands at the entry and ends with the frame.
#[test]
fn an_instrument_may_read_on_behind_its_entry() {
  let received = [1, 0, 0, 4, 1, 9, 9];
  assert_eq!(read(&[1], &received, 5), (vec!["read 1 [1, 9, 9]".to_owned()], Vec::new()));
}

// The buffer goes on behind the section, so nothing fails there.
#[test]
fn an_entry_that_only_runs_past_the_section_is_the_last_one_read() {
  let received = [2, 0, 0, 4, 1, 1, 2, 0, 0, 8, 2, 2, 2, 0, 0, 12, 3, 3];
  for length in 7..=12 {
    assert_eq!(read(&[1, 2, 3], &received, length), (vec!["read 1".to_owned(), "read 2".to_owned()], Vec::new()));
    let unread = "Skipping serialized data in message for RemoteInstrument(s) [1, 2] that has no local match";
    assert_eq!(read(&[], &received, length), (Vec::new(), vec![unread.to_owned()]), "length: {length}");
  }
}

// `getKey` keeps the top bit, so the key is above every identifier.
#[test]
fn an_entry_with_the_top_bit_in_its_word_is_read_by_nobody() {
  let received = [2, 0, 0, 4, 1, 1, 2, 0, 0, 0x88, 2, 2];
  let skipped = vec![no_data(2), no_data(31)];
  assert_eq!(read(&[1, 2, 31], &received, received.len()), (vec!["read 1".to_owned()], skipped));
  assert_eq!(read(&[], &received, received.len()), (Vec::new(), vec![MALFORMED.to_owned()]));
}

#[test]
fn an_instrument_that_writes_nothing_has_no_entry() {
  let calls = Calls::default();
  let recorders = recorders(&BTreeSet::from([1, 2]), &BTreeSet::new(), &calls);
  let message = InstrumentedMessage { message: RemoteMessage::User(&0), ..MESSAGE };
  assert_eq!(instruments(recorders, |diagnostic| panic!("{diagnostic}")).serialize(&message, ROOM), None);
  assert_eq!(take(&calls), ["write 1", "write 2"]);
}

#[test]
fn metadata_stays_within_the_room_of_the_frame() {
  let no_room =
    |id| format!("Skipping serialization of RemoteInstrument {id} since it failed with no room for the metadata");
  for room in 0..=ROOM {
    // Entries of 6 bytes are written as long as a whole one fits.
    let fitting = room / 6;
    let log = Calls::default();
    let recorders = recorders(&BTreeSet::from([1, 2, 3]), &BTreeSet::new(), &Calls::default());
    let section = instruments(recorders, text_log(&log)).serialize(&MESSAGE, room);
    assert_eq!(section.map_or(0, |section| section.len()), fitting * 6, "room: {room}");
    assert_eq!(take(&log), (fitting + 1..=3).map(no_room).collect::<Vec<_>>(), "room: {room}");
  }
}

#[test]
fn instruments_move_between_threads() {
  let calls = Calls::default();
  let mut instruments =
    instruments(recorders(&BTreeSet::from([1]), &BTreeSet::new(), &calls), |diagnostic| panic!("{diagnostic}"));
  let section = thread::spawn(move || instruments.serialize(&MESSAGE, ROOM)).join().expect("no instrument panicked");
  assert_eq!(section, Some(vec![2, 0, 0, 4, 1, 1]));
  assert_eq!(take(&calls), ["write 1"]);
}

#[test]
fn every_instrument_hears_of_a_message_even_after_a_failure() {
  for broken in [vec![], vec![1], vec![2], vec![1, 2]] {
    let (calls, log) = (Calls::default(), Calls::default());
    let recorders = recorders(&BTreeSet::from([1, 2]), &broken.iter().copied().collect(), &calls);
    let mut instruments = instruments(recorders, text_log(&log));
    instruments.message_sent(&MESSAGE, 40, Duration::from_nanos(3));
    instruments.message_received(&MESSAGE, 41, Duration::ZERO);
    let sent = [1, 2].map(|id| format!("sent {id} {MESSAGE:?} 40 3ns"));
    let received = [1, 2].map(|id| format!("received {id} {MESSAGE:?} 41 0ns"));
    assert_eq!(take(&calls), [sent, received].concat(), "broken: {broken:?}");
    let failures = |event: &str| {
      broken.iter().map(|id| format!("Message {event} in RemoteInstrument {id} failed with broken")).collect::<Vec<_>>()
    };
    assert_eq!(take(&log), [failures("sent"), failures("received")].concat());
  }
}

#[test]
fn one_timed_instrument_is_enough_to_time_serialization() {
  let recorder = |id, timed| Recorder { id, broken: false, large: false, timed, calls: Calls::default() };
  let silent = |diagnostic: InstrumentDiagnostic<'_>| panic!("{diagnostic}");
  let none = instruments(Vec::new(), silent);
  assert_eq!((none.is_empty(), none.times_serialization()), (true, false));
  for (second, expected) in [(false, false), (true, true)] {
    let instruments = instruments(vec![recorder(1, false), recorder(2, second)], silent);
    assert_eq!((instruments.is_empty(), instruments.times_serialization()), (false, expected));
  }
}

/// The variables of the spec that the replay observes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  entries: Vec<u8>,
  read: Vec<u8>,
  failed: Vec<u8>,
  no_data: Vec<u8>,
  no_local_match: Vec<u8>,
  unread: Vec<u8>,
  malformed: bool,
}

fn differing_fields(left: &Observed, right: &Observed) -> BTreeSet<String> {
  let fields = |state: &Observed| match to_value(state).expect("plain data") {
    | Value::Object(fields) => fields,
    | other => panic!("a state is a record, got {other}"),
  };
  let right = fields(right);
  fields(left).into_iter().filter(|(name, value)| right.get(name) != Some(value)).map(|(name, _)| name).collect()
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<String>>>,
}

#[derive(Default)]
struct InstrumentsDriver {
  section: Vec<u8>,
  observed: Observed,
  log: Log,
}

impl InstrumentsDriver {
  fn send(&mut self, writers: &BTreeSet<u8>, broken: &BTreeSet<u8>, large: &BTreeSet<u8>) {
    let mut recorders = recorders(writers, broken, &Calls::default());
    recorders.iter_mut().for_each(|recorder| recorder.large = large.contains(&recorder.id));
    let failed = Arc::new(Mutex::new(BTreeSet::new()));
    let log = failed.clone();
    let section = instruments(recorders, move |diagnostic| match diagnostic {
      | InstrumentDiagnostic::WriteFailed(id, _) => assert!(log.lock().expect("no panic").insert(id.value())),
      | other => panic!("a writer logs only its failure, got {other}"),
    })
    .serialize(&MESSAGE, ROOM);
    assert_eq!(*failed.lock().expect("no panic"), broken | large);
    self.section = section.unwrap_or_default();
    let entries = MetadataEntries::new(&self.section, self.section.len()).map(|(id, _)| id.value()).collect();
    self.observed = Observed { entries, ..Observed::default() };
  }

  fn receive(&mut self, readers: &BTreeSet<u8>, broken: &BTreeSet<u8>, intact: usize, frame_goes_on: bool) {
    // Every entry has a word and two bytes of data; the cut leaves one of them.
    let length = if intact < self.observed.entries.len() { intact * 6 + 5 } else { self.section.len() };
    let received = if frame_goes_on { &self.section } else { &self.section[..length] };
    let calls = Calls::default();
    let observed = Observed { entries: self.observed.entries.clone(), ..Observed::default() };
    let observed = Arc::new(Mutex::new(observed));
    let log = observed.clone();
    instruments(recorders(readers, broken, &calls), move |diagnostic| {
      let mut observed = log.lock().expect("no panic");
      match diagnostic {
        | InstrumentDiagnostic::ReadFailed(id, _) => observed.failed.push(id.value()),
        | InstrumentDiagnostic::NoData(id) => observed.no_data.push(id.value()),
        | InstrumentDiagnostic::NoLocalMatch(id) => observed.no_local_match.push(id.value()),
        | InstrumentDiagnostic::NoLocalInstruments(entries) => {
          observed.unread = entries.map(|(id, _)| id.value()).collect();
        },
        | InstrumentDiagnostic::Malformed => observed.malformed = true,
        | other => panic!("a reader does not log {other}"),
      }
    })
    .deserialize(&MESSAGE, MetadataEntries::new(received, length));
    let cut_entry = self.observed.entries.get(intact).copied().filter(|_| !frame_goes_on);
    let id = |call: &String| {
      let mut words = call.split(' ').skip(1);
      let id = words.next().expect("an identifier").parse().expect("a number");
      let cut = cut_entry == Some(id);
      assert_eq!(words.next().map(str::to_owned), cut.then(|| format!("[{id}]")), "what {id} reads");
      id
    };
    self.observed = observed.lock().expect("no panic").clone();
    self.observed.read = take(&calls).iter().map(id).collect();
  }
}

#[derive(Debug, Deserialize)]
struct ComparedState {
  state: Observed,
  #[serde(skip)]
  log: Option<Log>,
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let differing = differing_fields(&self.state, &other.state);
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

impl ReplayDriver for InstrumentsDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    let pick = |name: &str| step.nondet_pick(name).expect("the step picks a value").clone();
    match action {
      | "init" => *self = Self { log: self.log.clone(), ..Self::default() },
      | "send" | "mutantKeepsCallOrder" | "mutantKeepsFailedEntry" | "mutantLargeEntryDropsAll" => {
        let [writers, broken, large] = ["writers", "brokenWriters", "largeWriters"].map(pick);
        self.send(&BTreeSet::deserialize(writers)?, &BTreeSet::deserialize(broken)?, &BTreeSet::deserialize(large)?);
      },
      | "receive"
      | "mutantStopsAtUnknownEntry"
      | "mutantStopsAtFailedRead"
      | "mutantSkipsCutEntry"
      | "mutantReadsOnAfterCutEntry" => {
        let (readers, broken) = (pick("readers"), pick("brokenReaders"));
        self.receive(
          &BTreeSet::deserialize(readers)?,
          &BTreeSet::deserialize(broken)?,
          usize::deserialize(pick("intact"))?,
          bool::deserialize(pick("frameGoesOn"))?,
        );
      },
      | "receivePlain" => assert!(self.section.is_empty(), "a message without metadata has no section"),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(ComparedState { state: self.observed.clone(), log: Some(self.log.clone()) })
  }
}

impl State<InstrumentsDriver> for ComparedState {
  fn from_driver(driver: &InstrumentsDriver) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for InstrumentsDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the action `step` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(step: &str) -> (ReplayResult<()>, Log) {
  let log = Log::default();
  let driver = InstrumentsDriver { log: log.clone(), ..InstrumentsDriver::default() };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_instruments_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_instruments {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_instruments_contract.qnt".into(),
          main: None,
          init: Some("init".to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(200),
          max_steps: Some(25),
          seed: "0x446".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_instruments_matches_quint_spec() {
  let (outcome, log) = replay("step");
  if let Err(error) = outcome {
    panic!("`{}` diverges on {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
  }
  assert_eq!(*log.actions.borrow(), ["init", "receive", "receivePlain", "send"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the broken action, and only on the
/// fields that the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_instruments_rejects_each_mutant() {
  let served = ["failed", "read"].as_slice();
  for (mutant, governed) in [
    ("mutantKeepsCallOrder", ["entries"].as_slice()),
    ("mutantKeepsFailedEntry", &["entries"]),
    ("mutantLargeEntryDropsAll", &["entries"]),
    ("mutantStopsAtUnknownEntry", served),
    ("mutantStopsAtFailedRead", served),
    ("mutantSkipsCutEntry", &["failed", "malformed", "noData", "noLocalMatch", "read", "unread"]),
    ("mutantReadsOnAfterCutEntry", &["failed", "noData", "noLocalMatch", "read", "unread"]),
  ] {
    let (outcome, log) = replay(&format!("{mutant}Step"));
    assert!(outcome.is_err(), "`{mutant}` agrees with the implementation");
    let differing = log.differing.borrow();
    assert_eq!(*log.action.borrow(), mutant, "`{mutant}` diverges on {differing:?}");
    assert!(!differing.is_empty(), "`{mutant}` failed without a differing state");
    assert!(differing.iter().all(|field| governed.contains(&field.as_str())), "`{mutant}` diverges on {differing:?}");
  }
}
