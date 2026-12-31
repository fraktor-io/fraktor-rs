// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `tcp_dns_client_contract.qnt` on a real `TcpDnsClient`.
//!
//! | spec | the walk |
//! |---|---|
//! | `query` | sends the client a query with the next id |
//! | `connected`, `connectFails` | the TCP manager tells the client how its `Connect` ended |
//! | `receive`, `receiveDuringAnswer`, `receiveUnreadable`, `receiveLate` | a chunk of the responses comes |
//! | `writeFails`, `peerCloses`, `connectionTerminates` | the connection fails, closes or stops |
//! | `receiveUnreadableResumed`, `writeFailsResumed` | the same failure, but the parent resumes the client |
//!
//! Every task runs in place, so a step is over when its call returns. An actor stands for the connection and
//! a function for the TCP manager, so no socket is opened. After each step the replay compares what the
//! manager and the connection were asked, the answers, and how the client failed in the eyes of its parent.
//! The negative controls are eleven broken models that the client has to leave.

mod support {
  mod replay_trail;
  #[expect(dead_code, reason = "no part of this replay depends on the time")]
  mod stepped_scheduler;
  #[expect(dead_code, reason = "no part of this replay depends on the time")]
  mod stepped_scheduler_advance;
  mod system_in_place;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use stepped_scheduler::SteppedScheduler;
  pub(super) use system_in_place::system_in_place;
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::mem::take;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_actor_kernel::kernel::io::dns::client::Answer;
use fraktor_actor_kernel::kernel::io::dns::dns_resource_records::ResourceRecord;
use fraktor_actor_kernel::kernel::io::dns::resolver::{TcpDnsClient, TcpDnsClientError};
use fraktor_actor_kernel::kernel::io::dns::settings::Ttl;
use fraktor_actor_kernel::kernel::io::dns::{
  DomainName, Message as DnsMessage, MessageFlags, Question, RecordClass, RecordType, WireFormatError,
};
use fraktor_actor_kernel::kernel::io::tcp::protocol::{
  CommandFailed, Connect, ConnectionClosed, TcpCommand, TcpEvent, Write,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use support::{differences_after, system_in_place, Compared, Differences, Fields, SteppedScheduler, Trail};

const SPEC: &str = "../kernel/specs/interface/tcp_dns_client_contract.qnt";
const MODEL: &str = "tcp_dns_client_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (60, 25);
const SERVER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 53)), 53);
/// `ID_COUNT` and `RESPONSE_PIECES` of the model.
const ID_COUNT: u16 = 3;
const RESPONSE_PIECES: usize = 4;
const HOST: &str = "host";
/// The bytes of the additional record. They make a length that needs both bytes of the prefix.
const TEXT: [u8; 300] = [7; 300];

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Failure {
  #[default]
  #[serde(rename = "NoFailure")]
  None,
  ConnectFailed,
  WriteFailed,
  Terminated,
  Unreadable,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Answered {
  id: i16,
  found: bool,
}

/// What the `State` of the model shows of a step.
#[derive(Clone, Debug, Default, Deserialize)]
struct Seen {
  connects: bool,
  registers: bool,
  writes: Vec<u16>,
  answers: Vec<Answered>,
  failure: Failure,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Seen,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Seen { connects, registers, writes, answers, failure } = &self.state;
    let answers: Vec<_> = answers.iter().map(|answer| (answer.id, answer.found)).collect();
    vec![
      ("connects", connects.to_string()),
      ("registers", registers.to_string()),
      ("writes", format!("{writes:?}")),
      ("answers", format!("{answers:?}")),
      ("failure", format!("{failure:?}")),
    ]
  }
}

/// What the actors around the client note during a step.
#[derive(Default)]
struct Notes {
  seen: Seen,
  /// What no step of the model can show.
  unexpected: Vec<String>,
  /// The chunk that comes while the client gives its next answer.
  during_answer: Option<ByteString>,
  /// The parent resumes the client after its next failure.
  resumes: bool,
}

impl Notes {
  /// Notes something that happens at most once in a step.
  fn once(&mut self, flag: impl FnOnce(&mut Seen) -> &mut bool, what: &str) {
    let flag = flag(&mut self.seen);
    if *flag {
      self.unexpected.push(format!("a second {what}"));
    }
    *flag = true;
  }

  fn tcp_command(&mut self, message: &Message) {
    match message.downcast_ref() {
      | Some(TcpCommand::Connect(connect)) if *connect == Connect::new(SERVER) => {
        self.once(|seen| &mut seen.connects, "Connect");
      },
      | command => self.unexpected.push(format!("to the TCP manager: {command:?}")),
    }
  }

  fn connection_command(&mut self, message: &Message, client: &ActorRef) {
    match message.downcast_ref() {
      | Some(TcpCommand::Register(register)) if register.handler() == client => {
        self.once(|seen| &mut seen.registers, "Register");
      },
      | Some(TcpCommand::Write(write)) => match id_of_the_only_query(write.elements().iter().map(Write::data)) {
        | Some(id) => self.seen.writes.push(id),
        | None => self.unexpected.push(format!("a write that is no query: {write:?}")),
      },
      | command => self.unexpected.push(format!("to the connection: {command:?}")),
    }
  }

  fn answer(&mut self, message: &Message) {
    let Some(answer) = message.downcast_ref::<Answer>() else {
      return self.unexpected.push(format!("to the recipient of the answers: {message:?}"));
    };
    let found = !answer.records().is_empty();
    let expected = if found {
      Answer::new(answer.id(), vec![address()]).with_additional_records(vec![text()])
    } else {
      Answer::new(answer.id(), Vec::new())
    };
    if *answer != expected {
      self.unexpected.push(format!("the records of {answer:?}"));
    }
    self.seen.answers.push(Answered { id: answer.id(), found });
  }

  fn failure(&mut self, cause: &FailureCause) {
    let failure = cause.with_ref(|failure| match failure {
      | TcpDnsClientError::ConnectFailed { name_server: SERVER, cause } if *cause == Some(refused()) => {
        Some(Failure::ConnectFailed)
      },
      | TcpDnsClientError::WriteFailed { cause } if *cause == Some(refused()) => Some(Failure::WriteFailed),
      | TcpDnsClientError::ConnectionTerminated => Some(Failure::Terminated),
      | _ => None,
    });
    let unreadable = cause.with_ref(|failure: &WireFormatError| *failure == WireFormatError::UnknownResponseCode(6));
    let failure = match (failure, unreadable) {
      | (Ok(Some(Some(failure))), _) => failure,
      | (_, Ok(Some(true))) => Failure::Unreadable,
      | _ => return self.unexpected.push(format!("a failure with {cause:?}")),
    };
    if self.seen.failure != Failure::None {
      self.unexpected.push(format!("a second failure with {cause:?}"));
    }
    self.seen.failure = failure;
  }
}

/// The id of the one query in `data`, if its length stands before it.
fn id_of_the_only_query<'a>(data: impl Iterator<Item = &'a ByteString>) -> Option<u16> {
  let bytes: Vec<u8> = data.flat_map(ByteString::to_vec).collect();
  let (prefix, query) = bytes.split_first_chunk::<2>()?;
  let id = u16::from_be_bytes(*query.first_chunk()?);
  // Recursion is desired, and there is one question and no record. The question is for `HOST`, type A, class IN.
  let after_the_id = [1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 4, b'h', b'o', b's', b't', 0, 0, 1, 0, 1];
  (usize::from(u16::from_be_bytes(*prefix)) == query.len() && query[2..] == after_the_id).then_some(id)
}

fn query_with(id: u16) -> DnsMessage {
  let question = Question::new(DomainName::new(HOST), RecordType::A, RecordClass::IN);
  DnsMessage::new(id, MessageFlags::query(), vec![question])
}

fn refused() -> IoError {
  IoError::new(IoErrorKind::ConnectionRefused, IoPhase::Connect)
}

fn a_minute() -> Ttl {
  Ttl::from_positive(Duration::from_secs(60)).expect("a positive duration")
}

fn address() -> ResourceRecord {
  ResourceRecord::A { name: HOST.to_owned(), ttl: a_minute(), ip: IpAddr::V4(Ipv4Addr::LOCALHOST) }
}

fn text() -> ResourceRecord {
  ResourceRecord::Unknown {
    name: HOST.to_owned(),
    ttl: a_minute(),
    record_type_code: RecordType::TXT.into(),
    record_class_code: RecordClass::IN.into(),
    data: ByteString::from(TEXT.to_vec()),
  }
}

fn record(record_type: RecordType, data: &[u8]) -> Vec<u8> {
  let length = u16::try_from(data.len()).expect("a short record").to_be_bytes();
  let [record_type, class] = [record_type.code(), RecordClass::IN.code()].map(u16::to_be_bytes);
  [&[4], HOST.as_bytes(), &[0], &record_type, &class, &60_i32.to_be_bytes(), &length, data].concat()
}

/// The four pieces of a response. One that cannot be read has a response code without a name.
fn pieces(id: u16, readable: bool) -> [Vec<u8>; RESPONSE_PIECES] {
  let (flags, counts, records) = match id {
    | 0 | 1 => {
      let records = [record(RecordType::A, &Ipv4Addr::LOCALHOST.octets()), record(RecordType::TXT, &TEXT)].concat();
      (0x8180 | if id == 0 { 0 } else { 3 }, [0, 1, 0, 1], records)
    },
    | _ => (0x8380, [0; 4], Vec::new()),
  };
  let flags: u16 = if readable { flags } else { flags & 0xFFF0 | 6 };
  let header = [id, flags, counts[0], counts[1], counts[2], counts[3]].map(u16::to_be_bytes).concat();
  let message = [header, records].concat();
  let [high, low] = u16::try_from(message.len()).expect("a short response").to_be_bytes();
  let (first_half, second_half) = message.split_at(message.len() / 2);
  [vec![high], vec![low], first_half.to_vec(), second_half.to_vec()]
}

/// The parent of the client. Its strategy notes each failure. It is the default one, but resumes the client
/// when the step asks for that.
struct Parent {
  client: Props,
  started: Arc<Mutex<Option<ActorRef>>>,
  notes: Arc<Mutex<Notes>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.started.lock().unwrap() = Some(context.actor_of(self.client.clone(), "client")?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.unhandled(message);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let notes = Arc::clone(&self.notes);
    SupervisorStrategy::default_strategy().with_decider(move |child, cause| {
      let mut notes = notes.lock().unwrap();
      notes.failure(cause);
      if take(&mut notes.resumes) {
        Directive::Resume
      } else {
        SupervisorStrategy::default_decider(child, cause)
      }
    })
  }
}

/// Stands for the actor of a connection.
struct Connection {
  client: ActorRef,
  notes: Arc<Mutex<Notes>>,
}

impl Actor for Connection {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.notes.lock().unwrap().connection_command(&message, &self.client);
    Ok(())
  }
}

struct Walk {
  system: ActorSystem,
  tcp: ActorRef,
  client: ActorRef,
  /// The last connection. It stands for the open one while the client has one.
  connection: Option<ActorRef>,
  next_query: u16,
  /// The next piece that the name server sends: the response, and the place in it.
  next_piece: (u16, usize),
  notes: Arc<Mutex<Notes>>,
  seen: Seen,
}

impl Walk {
  fn new() -> Self {
    let mut system = system_in_place("TcpDnsClientWalk", &SteppedScheduler::new());
    let notes = Arc::<Mutex<Notes>>::default();
    let noted = Arc::clone(&notes);
    let tcp = system.function_ref("tcp", move |_: Option<&ActorRef>, message| {
      noted.lock().unwrap().tcp_command(&message);
    });
    let noted = Arc::clone(&notes);
    let recipient = system.function_ref("answers", move |client: Option<&ActorRef>, message| {
      let mut notes = noted.lock().unwrap();
      notes.answer(&message);
      let chunk = notes.during_answer.take();
      drop(notes);
      if let (Some(chunk), Some(client)) = (chunk, client) {
        client.tell(TcpEvent::Received(chunk), client.no_sender());
      }
    });
    let started = Arc::<Mutex<Option<ActorRef>>>::default();
    let props = TcpDnsClient::props(tcp.clone(), SERVER, recipient);
    let parent = {
      let (started, notes) = (Arc::clone(&started), Arc::clone(&notes));
      Props::new(move || Parent { client: props.clone(), started: Arc::clone(&started), notes: Arc::clone(&notes) })
    };
    system.actor_of(parent);
    system.run_until_idle();
    let client = started.lock().unwrap().take().expect("the parent started the client");
    let (connection, seen) = (None, Seen::default());
    let mut walk = Self { system, tcp, client, connection, next_query: 0, next_piece: (0, 0), notes, seen };
    walk.end_step();
    walk
  }

  /// Tells the client `message` in the name of `sender`, and runs the system until nothing is left to do.
  fn tell(&mut self, message: impl Send + Sync + 'static, sender: &ActorRef) {
    self.client.tell(message, sender.clone());
    self.end_step();
  }

  fn end_step(&mut self) {
    self.system.run_until_idle();
    let mut notes = self.notes.lock().unwrap();
    assert!(notes.unexpected.is_empty(), "{:#?}", notes.unexpected);
    assert!(notes.during_answer.is_none(), "the client gave no answer");
    assert!(!notes.resumes, "the client did not fail");
    self.seen = take(&mut notes.seen);
  }

  /// Tells the client `event` in the name of its connection.
  fn tell_from_connection(&mut self, event: impl Send + Sync + 'static) {
    let connection = self.connection.clone().expect("the client is connected");
    self.tell(event, &connection);
  }

  fn query(&mut self) {
    let id = self.next_query;
    self.next_query = (id + 1) % ID_COUNT;
    self.tell(query_with(id), &self.tcp.clone());
  }

  fn connect(&mut self) {
    let (client, notes) = (self.client.clone(), Arc::clone(&self.notes));
    let connection =
      self.system.actor_of(Props::new(move || Connection { client: client.clone(), notes: Arc::clone(&notes) }));
    self.connection = Some(connection);
    self.tell_from_connection(TcpEvent::Connected { remote: SERVER, local: SERVER });
  }

  fn fail_connect(&mut self) {
    let connect = Message::new(TcpCommand::Connect(Connect::new(SERVER)));
    self.tell(TcpEvent::CommandFailed(CommandFailed::new(connect, Some(refused()))), &self.tcp.clone());
  }

  /// Takes the next `count` pieces from the name server.
  fn take_pieces(&mut self, count: usize) -> ByteString {
    let mut chunk = Vec::new();
    for _ in 0..count {
      let (response, place) = self.next_piece;
      chunk.extend_from_slice(&pieces(response, true)[place]);
      self.next_piece =
        if place + 1 == RESPONSE_PIECES { ((response + 1) % ID_COUNT, 0) } else { (response, place + 1) };
    }
    ByteString::from(chunk)
  }

  fn receive(&mut self, count: usize) {
    let chunk = self.take_pieces(count);
    self.tell_from_connection(TcpEvent::Received(chunk));
  }

  /// Sends the rest of a response together with the next one, and one more while the first is answered.
  fn receive_during_answer(&mut self) {
    let (_, place) = self.next_piece;
    let chunk = self.take_pieces(2 * RESPONSE_PIECES - place);
    let overtaking = self.take_pieces(RESPONSE_PIECES);
    self.notes.lock().unwrap().during_answer = Some(overtaking);
    self.tell_from_connection(TcpEvent::Received(chunk));
  }

  /// Sends the rest of a response that cannot be read, together with one that can.
  fn tell_unreadable(&mut self) {
    let (response, place) = self.next_piece;
    let chunk = [pieces(response, false)[place..].concat(), pieces((response + 1) % ID_COUNT, true).concat()].concat();
    self.tell_from_connection(TcpEvent::Received(ByteString::from(chunk)));
  }

  fn receive_unreadable(&mut self) {
    self.tell_unreadable();
    self.lose_connection();
  }

  fn receive_unreadable_resumed(&mut self) {
    self.resume_after_the_next_failure();
    self.tell_unreadable();
  }

  fn resume_after_the_next_failure(&mut self) {
    self.notes.lock().unwrap().resumes = true;
  }

  fn receive_late(&mut self) {
    let chunk = ByteString::from(pieces(0, true).concat());
    self.tell(TcpEvent::Received(chunk), &self.tcp.clone());
  }

  fn tell_failed_write(&mut self) {
    let write = Message::new(TcpCommand::Write(Write::new(ByteString::empty()).into()));
    self.tell_from_connection(TcpEvent::CommandFailed(CommandFailed::new(write, Some(refused()))));
  }

  fn fail_write(&mut self) {
    self.tell_failed_write();
    self.lose_connection();
  }

  fn fail_write_resumed(&mut self) {
    self.resume_after_the_next_failure();
    self.tell_failed_write();
  }

  /// The name server closes the connection, whose actor then stops.
  fn close(&mut self) {
    let connection = self.connection.clone().expect("the client is connected");
    self.client.tell(ConnectionClosed::PeerClosed, connection.clone());
    self.system.run_until_idle();
    self.system.stop(&connection);
    self.end_step();
    self.lose_connection();
  }

  fn terminate_connection(&mut self) {
    let connection = self.connection.clone().expect("the client is connected");
    self.system.stop(&connection);
    self.end_step();
    self.lose_connection();
  }

  /// The name server starts again with the response that was not answered.
  fn lose_connection(&mut self) {
    self.connection = None;
    self.next_piece.1 = 0;
  }
}

/// The names of the steps that a replay took.
type Taken = BTreeSet<String>;

struct ClientDriver {
  walk: Walk,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// Takes the steps that lead to a broken model, and the one that the client does in another way.
fn take_broken_step(action: &str) -> ReplayResult<Walk> {
  let mut walk = Walk::new();
  walk.query();
  match action {
    | "mutantEachQueryConnects" => {
      walk.query();
      return Ok(walk);
    },
    | "mutantFailureForgetsQueries" => {
      walk.fail_connect();
      return Ok(walk);
    },
    | _ => walk.connect(),
  }
  match action {
    | "mutantHalfIsAnswered" => walk.receive(3),
    | "mutantRestIsDropped" | "mutantErrorKeepsRecords" => walk.receive(2 * RESPONSE_PIECES),
    | "mutantRestComesFirst" => walk.receive_during_answer(),
    | "mutantCloseKeepsData" => {
      walk.receive(1);
      walk.close();
      walk.query();
      walk.connect();
      walk.receive(3);
    },
    | "mutantCloseIsIgnored" => {
      walk.close();
      walk.query();
    },
    | "mutantTerminationIsAClose" => walk.terminate_connection(),
    | "mutantUnknownCodeIsAnswered" => walk.receive_unreadable(),
    | "mutantResumeForgetsData" => {
      walk.receive(1);
      walk.receive_unreadable_resumed();
      walk.receive(3);
    },
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(walk)
}

impl ReplayDriver for ClientDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    let walk = &mut self.walk;
    match action {
      | "init" => *walk = Walk::new(),
      | "query" => walk.query(),
      | "connected" => walk.connect(),
      | "connectFails" => walk.fail_connect(),
      | "receive" => walk.receive(pick(step, "pieces")?),
      | "receiveDuringAnswer" => walk.receive_during_answer(),
      | "receiveUnreadable" => walk.receive_unreadable(),
      | "receiveUnreadableResumed" => walk.receive_unreadable_resumed(),
      | "receiveLate" => walk.receive_late(),
      | "writeFails" => walk.fail_write(),
      | "writeFailsResumed" => walk.fail_write_resumed(),
      | "peerCloses" => walk.close(),
      | "connectionTerminates" => walk.terminate_connection(),
      | broken => *walk = take_broken_step(broken)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl State<ClientDriver> for Compared<Observed> {
  fn from_driver(driver: &ClientDriver) -> ReplayResult<Self> {
    Ok(Self::observed(Observed { state: driver.walk.seen.clone() }, &driver.trail))
  }
}

impl Driver for ClientDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the actions taken, and where the client leaves the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = ClientDriver { walk: Walk::new(), trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x35".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps_taken, differences) = trail.borrow().outcome();
  assert_eq!(steps_taken, samples * (steps + 1), "{step}: every step of every walk is replayed");
  (taken.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (taken, differences) = replay("step", WALKS, mode);
  assert!(differences.is_empty(), "the client left the model: {differences:#?}");
  let actions = [
    "init",
    "query",
    "connected",
    "connectFails",
    "receive",
    "receiveDuringAnswer",
    "receiveUnreadable",
    "receiveUnreadableResumed",
    "receiveLate",
    "writeFails",
    "writeFailsResumed",
    "peerCloses",
    "connectionTerminates",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The client leaves each broken model at its own step, for exactly these things that can be seen.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  for (step, found) in [
    ("mutantEachQueryConnects", &[("connects", "true", "false")][..]),
    ("mutantFailureForgetsQueries", &[("connects", "false", "true")]),
    ("mutantHalfIsAnswered", &[("answers", "[(0, true)]", "[]")]),
    ("mutantRestIsDropped", &[("answers", "[(0, true)]", "[(0, true), (1, false)]")]),
    (
      "mutantRestComesFirst",
      &[("answers", "[(0, true), (1, false), (2, false)]", "[(0, true), (2, false), (1, false)]")],
    ),
    ("mutantErrorKeepsRecords", &[("answers", "[(0, true), (1, true)]", "[(0, true), (1, false)]")]),
    ("mutantCloseKeepsData", &[("answers", "[(0, true)]", "[]")]),
    ("mutantCloseIsIgnored", &[("connects", "false", "true"), ("writes", "[1]", "[]")]),
    ("mutantTerminationIsAClose", &[("failure", "None", "Terminated")]),
    (
      "mutantUnknownCodeIsAnswered",
      &[("answers", "[(0, false), (1, false)]", "[]"), ("failure", "None", "Unreadable")],
    ),
    ("mutantResumeForgetsData", &[("answers", "[]", "[(0, true)]")]),
  ] {
    let (_, differences) = replay(step, (1, 1), mode);
    assert_eq!(differences, differences_after(step, found), "{step}: the action and both values");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_dns_client_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_dns_client_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn tcp_dns_client_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn tcp_dns_client_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
