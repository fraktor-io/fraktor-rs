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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala
//
// The four cases under `"The TCP DNS length prefix" should` and the four under
// `"The async TCP DNS client" should` are kept as one test each, with the original name as a comment.
// Probes stand for the TCP manager and the connection, so no socket is opened.
//
// The original names the server "foo" and the local side "localhost" without resolving them. The port
// writes two addresses, because a `Connect` takes an address.

use core::error::Error;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_actor_kernel::kernel::io::dns::client::Answer;
use fraktor_actor_kernel::kernel::io::dns::dns_resource_records::ResourceRecord;
use fraktor_actor_kernel::kernel::io::dns::resolver::{TcpDnsClient, TcpDnsClientError};
use fraktor_actor_kernel::kernel::io::dns::settings::Ttl;
use fraktor_actor_kernel::kernel::io::dns::{
  DomainName, Message, MessageFlags, Question, RecordClass, RecordType, WireFormatError,
};
use fraktor_actor_kernel::kernel::io::tcp::protocol::{
  CommandFailed, Connect, ConnectionClosed, TcpCommand, TcpEvent, Write,
};
use fraktor_actor_kernel::kernel::message::Message as ActorMessage;
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const DNS_SERVER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 53)), 53);
const LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 13441);
/// The QR bit of the flags.
const ANSWER: u16 = 0x8000;

fn decode(data: &[u8]) -> Option<usize> {
  TcpDnsClient::decode_length(&ByteString::from(data.to_vec()))
}

// "round trip every representable length"
#[test]
fn round_trip_every_representable_length() {
  for length in 0..=65535 {
    let encoded = TcpDnsClient::encode_length(length);
    assert_eq!(encoded.len(), 2, "length {length}");
    assert_eq!(TcpDnsClient::decode_length(&encoded), Some(length), "length {length}");
  }
}

// "encode the length as two big endian bytes"
#[test]
fn encode_the_length_as_two_big_endian_bytes() {
  for (length, encoded) in [(0, [0, 0]), (1, [0, 1]), (255, [0, 255]), (256, [1, 0]), (65535, [255, 255])] {
    assert_eq!(TcpDnsClient::encode_length(length), encoded[..], "length {length}");
  }
}

// "decode lengths whose bytes have the high bit set"
#[test]
fn decode_lengths_whose_bytes_have_the_high_bit_set() {
  for (encoded, length) in [([0, 255], 255), ([255, 0], 65280), ([255, 255], 65535), ([128, 128], 32896)] {
    assert_eq!(decode(&encoded), Some(length), "bytes {encoded:?}");
  }
}

// "ignore any bytes after the two byte prefix"
#[test]
fn ignore_any_bytes_after_the_two_byte_prefix() {
  assert_eq!(decode(&[1, 2, 3, 4, 5]), Some(258));
}

fn example_request(id: u16) -> Message {
  let question = Question::new(DomainName::new("pekko.io"), RecordType::A, RecordClass::IN);
  Message::new(id, MessageFlags::query(), vec![question])
}

/// `exampleResponseMessage`, which has no question and no record.
fn example_response(id: u16) -> ByteString {
  Message::new(id, answer_flags(0), Vec::new()).write()
}

fn answer_flags(response_code: u16) -> MessageFlags {
  MessageFlags::new(MessageFlags::query().bits() | ANSWER | response_code)
}

fn framed(response: &ByteString) -> ByteString {
  TcpDnsClient::encode_length(response.len()).concat(response)
}

/// A parent that resumes its client after each failure, and tells `started` which client it made.
struct ResumingParent {
  client: Props,
  started: ActorRef,
}

impl Actor for ResumingParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let client = context.actor_of(self.client.clone(), "client")?;
    context.tell(&self.started, client);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: ActorMessage) -> Result<(), ActorError> {
    context.unhandled(message);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Resume)
  }
}

/// A client, the probes around it, and the test actor that asks and stands for the connection.
struct Setup {
  spec: FraktorSpec,
  tcp_extension_probe: TestProbe,
  answer_probe: TestProbe,
  client: ActorRef,
}

impl Setup {
  fn new() -> Self {
    Self::with_client(|spec, client| spec.system_mut().actor_of(client))
  }

  /// The client is a child of a [`ResumingParent`].
  fn resumed_after_each_failure() -> Self {
    Self::with_client(|spec, client| {
      let started = spec.test_actor();
      spec
        .system_mut()
        .actor_of(Props::new(move || ResumingParent { client: client.clone(), started: started.clone() }));
      spec.expect_msg_type()
    })
  }

  fn with_client(start: impl FnOnce(&mut FraktorSpec, Props) -> ActorRef) -> Self {
    let mut spec = FraktorSpec::new("TcpDnsClientSpec");
    let [tcp_extension_probe, answer_probe] = [(); 2].map(|()| TestProbe::new(spec.system_mut()));
    let props = TcpDnsClient::props(tcp_extension_probe.ref_handle(), DNS_SERVER, answer_probe.ref_handle());
    let client = start(&mut spec, props);
    Self { spec, tcp_extension_probe, answer_probe, client }
  }

  /// `client ! message`
  fn ask(&self, message: Message) {
    self.client.tell(message, self.spec.test_actor());
  }

  fn expect_connect(&mut self) {
    let command: TcpCommand = self.tcp_extension_probe.expect_msg_type();
    assert!(matches!(&command, TcpCommand::Connect(connect) if *connect == Connect::new(DNS_SERVER)), "{command:?}");
    assert_eq!(*self.tcp_extension_probe.last_message().sender(), self.client);
  }

  /// Tells the client in the name of the test actor that it is connected, and takes the registration.
  fn connect(&mut self) {
    self.expect_connect();
    self.tell_from_connection(TcpEvent::Connected { remote: DNS_SERVER, local: LOCAL });
    let command: TcpCommand = self.spec.expect_msg_type();
    let TcpCommand::Register(register) = &command else {
      panic!("a registration and not {command:?}");
    };
    assert_eq!(*register.handler(), self.client);
  }

  /// Expects the one write of `request`.
  fn expect_write(&mut self, request: &Message) {
    let command: TcpCommand = self.spec.expect_msg_type();
    let TcpCommand::Write(write) = &command else {
      panic!("a write and not {command:?}");
    };
    let written: Vec<_> = write.elements().iter().map(|element| element.data().clone()).collect();
    assert_eq!(written, [framed(&request.write())]);
  }

  /// `registered ! event`
  fn tell_from_connection(&self, event: impl Send + Sync + 'static) {
    self.client.tell(event, self.spec.test_actor());
  }

  fn receive(&self, data: ByteString) {
    self.tell_from_connection(TcpEvent::Received(data));
  }

  fn expect_answer(&mut self, id: i16, records: Vec<ResourceRecord>) {
    let answer: Answer = self.answer_probe.expect_msg_type();
    assert_eq!(answer, Answer::new(id, records));
  }

  fn connected_with_a_question() -> Self {
    Self::new().asking_a_question()
  }

  fn asking_a_question(mut self) -> Self {
    self.ask(example_request(42));
    self.connect();
    self.expect_write(&example_request(42));
    self
  }

  /// Tells the client `event` in the name of the test actor, and expects the client to fail once with
  /// `failure`.
  fn expect_failure<E: Error + Send + Sync + 'static>(&mut self, failure: &E, event: TcpEvent) {
    let filter = EventFilter::of::<E>().with_message(&failure.to_string()).with_occurrences(1);
    let client = self.client.clone();
    self.spec.intercept(&filter, |spec| client.tell(event, spec.test_actor()));
  }

  fn end(mut self) {
    self.spec.terminate();
  }
}

// "reconnect when the server closes the connection"
#[test]
fn reconnect_when_the_server_closes_the_connection() {
  let mut setup = Setup::connected_with_a_question();
  setup.receive(framed(&example_response(42)));
  setup.expect_answer(42, Vec::new());

  // When a new request arrived after the connection is closed
  setup.tell_from_connection(ConnectionClosed::PeerClosed);
  setup.ask(example_request(42));

  // Expect a reconnect
  setup.expect_connect();
  setup.end();
}

// "accept a fragmented TCP response"
#[test]
fn accept_a_fragmented_tcp_response() {
  let mut setup = Setup::connected_with_a_question();
  let full_response = framed(&example_response(42));
  setup.receive(full_response.take(8));
  setup.receive(full_response.drop(8));
  setup.expect_answer(42, Vec::new());
  setup.end();
}

// "accept merged TCP responses"
#[test]
fn accept_merged_tcp_responses() {
  let mut setup = Setup::new();
  setup.ask(example_request(42));
  setup.ask(example_request(43));
  setup.connect();
  setup.expect_write(&example_request(42));
  setup.expect_write(&example_request(43));
  let full_response = framed(&example_response(42)).concat(&framed(&example_response(43)));
  setup.receive(full_response.take(8));
  setup.receive(full_response.drop(8));
  setup.expect_answer(42, Vec::new());
  setup.expect_answer(43, Vec::new());
  setup.end();
}

// "fail when the connection just terminates"
#[test]
fn fail_when_the_connection_just_terminates() {
  let mut setup = Setup::new();
  let mut connection_probe = TestProbe::new(setup.spec.system_mut());
  setup.ask(example_request(42));
  setup.expect_connect();
  connection_probe.send(&setup.client, TcpEvent::Connected { remote: DNS_SERVER, local: LOCAL });
  let command: TcpCommand = connection_probe.expect_msg_type();
  assert!(matches!(command, TcpCommand::Register(_)), "{command:?}");

  // simulate connection stopping due to register timeout => client must fail
  let killed = EventFilter::typed("ActorKilledException").with_occurrences(1);
  let failed = EventFilter::of::<TcpDnsClientError>()
    .with_message("TCP connection terminated without closing (register timeout?)")
    .with_occurrences(1);
  setup.spec.filter_events(&[killed, failed], |_| {
    connection_probe.ref_handle().tell(Kill, connection_probe.ref_handle());
  });
  setup.end();
}

/// `name`, `record_type`, the class IN, `ttl` and `data`.
fn encode_record(name: &str, record_type: RecordType, ttl: i32, data: &[u8]) -> Vec<u8> {
  let mut bytes = encode_name(name);
  for field in [record_type.code(), RecordClass::IN.code()] {
    bytes.extend(field.to_be_bytes());
  }
  bytes.extend(ttl.to_be_bytes());
  bytes.extend(u16::try_from(data.len()).unwrap().to_be_bytes());
  bytes.extend(data);
  bytes
}

fn encode_name(name: &str) -> Vec<u8> {
  let mut bytes = Vec::new();
  for label in name.split('.') {
    bytes.push(u8::try_from(label.len()).unwrap());
    bytes.extend(label.bytes());
  }
  bytes.push(0);
  bytes
}

/// A response with the question of [`example_request`], `answers` and `additional`.
fn response_with_records(flags: MessageFlags, answers: &[Vec<u8>], additional: &[Vec<u8>]) -> ByteString {
  let asked = example_request(42).write().to_vec();
  let [id, flags] = [42, flags.bits()].map(u16::to_be_bytes);
  let [answer_count, additional_count] =
    [answers, additional].map(|records| u16::try_from(records.len()).unwrap().to_be_bytes());
  let header = [id, flags, [0, 1], answer_count, [0, 0], additional_count].concat();
  ByteString::from([header, asked[12..].to_vec(), answers.concat(), additional.concat()].concat())
}

// The four record types that the original reads, and one that it does not know. The owner of the CNAME
// record's target is a compression pointer to the question.
#[test]
fn the_records_of_a_response_are_answered_with_their_data() {
  let mut setup = Setup::connected_with_a_question();
  let ipv6 = Ipv6Addr::new(0x2001, 0xDB8, 0, 0, 0, 0, 0, 1);
  let srv = [&[0, 1, 0xFF, 0xFF, 0x80, 0][..], &encode_name("host.pekko.io")].concat();
  let answers = [
    encode_record("pekko.io", RecordType::A, 60, &[192, 0, 2, 1]),
    encode_record("pekko.io", RecordType::AAAA, 0, &ipv6.octets()),
    encode_record("www.pekko.io", RecordType::CNAME, 60, &[3, b'c', b'd', b'n', 0xC0, 12]),
    encode_record("pekko.io", RecordType::SRV, 60, &srv),
  ];
  let additional = [encode_record("pekko.io", RecordType::TXT, 60, &[1, b'x'])];
  setup.receive(framed(&response_with_records(answer_flags(0), &answers, &additional)));

  let answer: Answer = setup.answer_probe.expect_msg_type();
  let ttl = Ttl::from_positive(Duration::from_secs(60)).unwrap();
  let name = || "pekko.io".to_owned();
  let records = [
    ResourceRecord::A { name: name(), ttl, ip: IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)) },
    ResourceRecord::Aaaa { name: name(), ttl: Ttl::never(), ip: ipv6, scope_id: None },
    ResourceRecord::CName { name: "www.pekko.io".into(), ttl, canonical_name: "cdn.pekko.io".into() },
    ResourceRecord::Srv { name: name(), ttl, priority: 1, weight: 65535, port: 32768, target: "host.pekko.io".into() },
  ];
  assert_eq!((answer.id(), answer.records()), (42, &records[..]));
  let text = ResourceRecord::Unknown {
    name: name(),
    ttl,
    record_type_code: RecordType::TXT.into(),
    record_class_code: RecordClass::IN.into(),
    data: ByteString::from(vec![1, b'x']),
  };
  assert_eq!(answer.additional_records(), [text]);
  setup.end();
}

// `TcpDnsClient.scala:96-97`: only `SUCCESS` gives records.
#[test]
fn a_response_with_an_error_code_is_answered_without_records() {
  let mut setup = Setup::connected_with_a_question();
  let record = [encode_record("pekko.io", RecordType::A, 60, &[192, 0, 2, 1])];
  for name_error in 1..=5 {
    setup.receive(framed(&response_with_records(answer_flags(name_error), &record, &record)));
    setup.expect_answer(42, Vec::new());
  }
  setup.end();
}

// `DnsMessage.scala:66-68`: `ResponseCode(id)` throws for a code that has no name.
#[test]
fn a_response_code_without_a_name_fails_the_client() {
  let mut setup = Setup::connected_with_a_question();
  let response = framed(&response_with_records(answer_flags(6), &[], &[]));
  setup.expect_failure(&WireFormatError::UnknownResponseCode(6), TcpEvent::Received(response));
  setup.end();
}

// `DnsMessage.scala:167-175`: `Message.parse` throws when a record cannot be read.
#[test]
fn a_response_with_a_record_that_is_too_short_fails_the_client() {
  let mut setup = Setup::connected_with_a_question();
  let short = encode_record("pekko.io", RecordType::A, 60, &[192, 0, 2]);
  let response = framed(&response_with_records(answer_flags(0), &[short], &[]));
  setup.expect_failure(&WireFormatError::Truncated, TcpEvent::Received(response));
  setup.end();
}

// `TcpDnsClient.scala:76-77`: `parseResponse` throws before `context.become` puts the empty buffer in place.
// So a resumed client still has what came before the chunk that it could not read, and nothing of that chunk.
#[test]
fn a_resumed_client_keeps_the_data_before_the_chunk_that_it_cannot_read() {
  let mut setup = Setup::resumed_after_each_failure().asking_a_question();
  let [readable, unreadable] = [0, 6].map(|code| framed(&Message::new(42, answer_flags(code), Vec::new()).write()));
  // The length and the id, which both responses start with.
  assert_eq!(readable.take(4), unreadable.take(4));
  setup.receive(readable.take(4));

  let resumed =
    EventFilter::warning().with_message(&WireFormatError::UnknownResponseCode(6).to_string()).with_occurrences(1);
  setup.spec.intercept(&resumed, |spec| {
    setup.client.tell(TcpEvent::Received(unreadable.drop(4)), spec.test_actor());
  });

  setup.receive(readable.drop(4));
  setup.expect_answer(42, Vec::new());
  setup.end();
}

fn refused() -> IoError {
  IoError::new(IoErrorKind::ConnectionRefused, IoPhase::Connect)
}

// `TcpDnsClient.scala:46-47`. The restarted client gets the question that waited, and connects again.
#[test]
fn a_failed_connect_fails_the_client_and_keeps_the_question() {
  let mut setup = Setup::new();
  setup.ask(example_request(42));
  setup.expect_connect();
  let connect = ActorMessage::new(TcpCommand::Connect(Connect::new(DNS_SERVER)));
  let failure = TcpDnsClientError::ConnectFailed { name_server: DNS_SERVER, cause: Some(refused()) };
  setup.expect_failure(&failure, TcpEvent::CommandFailed(CommandFailed::new(connect, Some(refused()))));
  setup.connect();
  setup.expect_write(&example_request(42));
  setup.end();
}

// `TcpDnsClient.scala:63-64`
#[test]
fn a_failed_write_fails_the_client() {
  let mut setup = Setup::connected_with_a_question();
  let write = ActorMessage::new(TcpCommand::Write(Write::new(framed(&example_request(42).write())).into()));
  let failure = TcpDnsClientError::WriteFailed { cause: Some(refused()) };
  setup.expect_failure(&failure, TcpEvent::CommandFailed(CommandFailed::new(write, Some(refused()))));
  setup.ask(example_request(43));
  setup.expect_connect();
  setup.end();
}

#[test]
fn a_failure_of_the_client_names_its_cause() {
  for failure in [
    TcpDnsClientError::ConnectFailed { name_server: DNS_SERVER, cause: Some(refused()) },
    TcpDnsClientError::WriteFailed { cause: Some(refused()) },
  ] {
    assert_eq!(failure.source().and_then(<dyn Error>::downcast_ref), Some(&refused()), "{failure}");
  }
  assert!(TcpDnsClientError::ConnectionTerminated.source().is_none());
}
