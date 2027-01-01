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
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala
//
// The 22 cases under `"Async DNS Resolver" must` are kept as one test each, with the original name as a
// comment. Probes stand for the DNS clients, and the resolver runs on the mailboxes and the timers of a
// real actor system.
//
// The name servers "one" and "two" of the original are never contacted, because the test makes the
// clients. The port writes two addresses, since its settings take no host names.
//
// Every timeout of the configuration and every wait is multiplied by the same test time factor, so that
// their order stays the one of the original.

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::time::Duration;
use std::collections::{BTreeSet, VecDeque};
use std::io;
#[cfg(unix)]
use std::net::{ToSocketAddrs, UdpSocket};
use std::slice::from_ref;
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor_adaptor_std::dns::SystemNetworkInterfaces;
use fraktor_actor_adaptor_std::id::RandomIdGenerator;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::io::dns::client::{Answer, DnsQuestion, DropRequest, Dropped, DuplicateId};
use fraktor_actor_kernel::kernel::io::dns::dns_protocol::{RequestType, Resolve, Resolved};
use fraktor_actor_kernel::kernel::io::dns::dns_resource_records::ResourceRecord;
use fraktor_actor_kernel::kernel::io::dns::resolver::{AsyncDnsResolver, ResolveFailed, UnknownHost};
use fraktor_actor_kernel::kernel::io::dns::settings::{
  DnsSettingsConfig, DnsSettingsValues, NameserversSetting, NdotsSetting, SearchDomainsSetting, Ttl, TtlSetting,
};
use fraktor_actor_kernel::kernel::io::dns::SimpleDnsCache;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::dns::{resolv_conf::ResolvConf, HostDnsConfiguration};
use fraktor_actor_port::id::{IdGenerationError, IdGenerator, IdGeneratorPolicy};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IPV4_ONLY: RequestType = RequestType::Ip { ipv4: true, ipv6: false };

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

/// The host is not read, because the configuration names every value.
struct NoHost;

impl HostDnsConfiguration for NoHost {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    None
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    None
  }
}

/// `defaultConfig`, with another resolve timeout.
fn config_with_timeout(resolve_timeout_millis: u64) -> DnsSettingsConfig {
  DnsSettingsConfig::new(
    NameserversSetting::List(vec!["192.0.2.1".into(), "192.0.2.2".into()]),
    dilated(resolve_timeout_millis),
    SearchDomainsSetting::List(Vec::new()),
    NdotsSetting::Value(1),
    TtlSetting::Forever,
    TtlSetting::Never,
    "thread-local-random",
  )
}

fn default_config() -> DnsSettingsConfig {
  config_with_timeout(300)
}

/// Gives the ids of a list, and fails the test when it is used up.
struct DeterministicIds(Mutex<VecDeque<i16>>);

impl IdGenerator for DeterministicIds {
  fn next_id(&self) -> Result<i16, IdGenerationError> {
    Ok(self.0.lock().unwrap().pop_front().expect("no deterministic DNS request ids remaining"))
  }
}

fn deterministic_ids(ids: impl Into<VecDeque<i16>>) -> Arc<dyn IdGenerator> {
  Arc::new(DeterministicIds(Mutex::new(ids.into())))
}

/// `IdGenerator()` of the original.
fn random_ids() -> Arc<dyn IdGenerator> {
  Arc::new(RandomIdGenerator::new(IdGeneratorPolicy::ThreadLocalRandom).expect("the policy needs no seed"))
}

/// The original's `Setup`, without its resolver.
struct Setup {
  spec: FraktorSpec,
  dns_client1: TestProbe,
  dns_client2: TestProbe,
  sender_probe: TestProbe,
}

impl Setup {
  fn new() -> Self {
    let mut spec = FraktorSpec::new("AsyncDnsResolverSpec");
    let [dns_client1, dns_client2, sender_probe] = [(); 3].map(|()| TestProbe::new(spec.system_mut()));
    Self { spec, dns_client1, dns_client2, sender_probe }
  }

  /// The original's `r` of `Setup`: both clients and the default configuration.
  fn default_resolver(&mut self) -> ActorRef {
    self.resolver_with_two_clients(random_ids())
  }

  fn resolver_with_two_clients(&mut self, ids: Arc<dyn IdGenerator>) -> ActorRef {
    let clients = vec![self.dns_client1.ref_handle(), self.dns_client2.ref_handle()];
    self.resolver(clients, &default_config(), ids)
  }

  fn resolver_with_one_client(&mut self, config: &DnsSettingsConfig, ids: Arc<dyn IdGenerator>) -> ActorRef {
    let clients = vec![self.dns_client1.ref_handle()];
    self.resolver(clients, config, ids)
  }

  fn resolver(&mut self, clients: Vec<ActorRef>, config: &DnsSettingsConfig, ids: Arc<dyn IdGenerator>) -> ActorRef {
    let settings = DnsSettingsValues::new(config, &NoHost).expect("the configuration names every value");
    let cache = SimpleDnsCache::new(Arc::new(SystemClock::new()), &SpinLockFactory);
    let interfaces = Arc::new(SystemNetworkInterfaces);
    let props =
      AsyncDnsResolver::props(Arc::new(settings), Arc::new(cache), move |_, _| clients.clone(), ids, interfaces);
    self.spec.system_mut().actor_of(props)
  }

  /// Tells `resolver` a request in the name of the sender probe.
  fn ask(&self, resolver: &ActorRef, request: Resolve) {
    self.sender_probe.send(resolver, request);
  }

  fn expect_resolved(&mut self, name: &str, records: &[ResourceRecord]) {
    expect_resolved(&mut self.sender_probe, name, records);
  }

  fn expect_resolve_failed(&mut self) {
    let failure: Status = self.sender_probe.expect_msg_type();
    assert!(is_resolve_failed(&failure), "{failure:?}");
  }

  fn end(mut self) {
    self.spec.terminate();
  }
}

fn is_resolve_failed(failure: &Status) -> bool {
  failure.cause().is_some_and(|cause| cause.is::<ResolveFailed>())
}

fn expect_resolved(probe: &mut TestProbe, name: &str, records: &[ResourceRecord]) {
  let resolved: Resolved = probe.expect_msg_type();
  assert_eq!(resolved, Resolved::new(name, records.to_vec()));
}

fn expect_question(client: &mut TestProbe) -> DnsQuestion {
  client.expect_msg_type()
}

/// Expects a question for the IPv4 addresses of `name`, and returns it.
fn expect_question4(client: &mut TestProbe, name: &str) -> DnsQuestion {
  let question = expect_question(client);
  assert!(matches!(&question, DnsQuestion::Question4 { name: asked, .. } if asked == name), "{question:?}");
  question
}

/// Expects the next question for the IPv4 addresses of `name`, which has another id than `other`.
fn expect_question4_after(client: &mut TestProbe, name: &str, other: &DnsQuestion) -> DnsQuestion {
  let question = expect_question4(client, name);
  assert_ne!(question.id(), other.id());
  question
}

fn expect_srv_question(client: &mut TestProbe, name: &str) -> DnsQuestion {
  let question = expect_question(client);
  assert!(matches!(&question, DnsQuestion::Srv { name: asked, .. } if asked == name), "{question:?}");
  question
}

fn expect_drop_of(client: &mut TestProbe, question: &DnsQuestion) {
  let dropped: DropRequest = client.expect_msg_type();
  assert_eq!(dropped.question(), question);
}

/// `probe.reply(message)`: answers the sender of the last message that the client took.
fn reply(client: &TestProbe, message: impl Send + Sync + 'static) {
  client.last_message().sender().tell(message, client.ref_handle());
}

fn answer(question: &DnsQuestion, records: &[ResourceRecord]) -> Answer {
  Answer::new(question.id(), records.to_vec())
}

fn failure(text: &'static str) -> Status {
  Status::failure(io::Error::other(text))
}

fn ttl(seconds: u64) -> Ttl {
  Ttl::from_positive(Duration::from_secs(seconds)).expect("a positive duration")
}

fn localhost_v4(name: &str, ttl: Ttl) -> ResourceRecord {
  ResourceRecord::A { name: name.into(), ttl, ip: IpAddr::V4(Ipv4Addr::LOCALHOST) }
}

/// The index that the C library gives the interface called `name`.
///
/// It reads the zone of a numeric address without the code under test, and asks no name server.
#[cfg(unix)]
fn interface_index(name: &str) -> u32 {
  let address = format!("fe80::1%{name}");
  let mut found = (address.as_str(), 0).to_socket_addrs().expect("every Unix has a loopback interface");
  match found.next() {
    | Some(SocketAddr::V6(found)) => found.scope_id(),
    | other => panic!("{address} is an IPv6 address, but the host gave {other:?}"),
  }
}

fn cats_v4() -> Resolve {
  Resolve::with_request_type("cats.com", IPV4_ONLY)
}

// "use dns clients in order"
#[test]
fn use_dns_clients_in_order() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, cats_v4());
  let question = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&question, &[]));
  setup.dns_client2.expect_no_message_default();
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "move to next client if first fails"
#[test]
fn move_to_next_client_if_first_fails() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, failure("Nope"));
  let second = expect_question4_after(&mut setup.dns_client2, "cats.com", &first);
  reply(&setup.dns_client2, answer(&second, &[]));
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "move to next client if first times out"
#[test]
fn move_to_next_client_if_first_times_out() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  let second = expect_question4_after(&mut setup.dns_client2, "cats.com", &first);
  reply(&setup.dns_client2, answer(&second, &[]));
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "handle duplicate Ids in dnsClient"
#[test]
fn handle_duplicate_ids_in_dns_client() {
  let mut setup = Setup::new();
  let r = setup.resolver_with_two_clients(deterministic_ids([1, 2]));
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, DuplicateId::new(first.id()));
  let second = expect_question4_after(&mut setup.dns_client1, "cats.com", &first);
  reply(&setup.dns_client1, answer(&second, &[]));
  setup.dns_client2.expect_no_message_default();
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "gets both A and AAAA records if requested"
#[test]
fn gets_both_a_and_aaaa_records_if_requested() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, Resolve::with_request_type("cats.com", RequestType::Ip { ipv4: true, ipv6: true }));
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  let ipv4_record = localhost_v4("cats.com", ttl(100));
  reply(&setup.dns_client1, answer(&first, from_ref(&ipv4_record)));
  let second = expect_question(&mut setup.dns_client1);
  assert!(matches!(&second, DnsQuestion::Question6 { name, .. } if name == "cats.com"), "{second:?}");
  assert_ne!(second.id(), first.id());
  let ipv6_record =
    ResourceRecord::Aaaa { name: "cats.com".into(), ttl: ttl(100), ip: Ipv6Addr::LOCALHOST, scope_id: None };
  reply(&setup.dns_client1, answer(&second, from_ref(&ipv6_record)));
  setup.expect_resolved("cats.com", &[ipv4_record, ipv6_record]);
  setup.end();
}

// "fails if all dns clients timeout"
#[test]
fn fails_if_all_dns_clients_timeout() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, cats_v4());
  setup.expect_resolve_failed();
  setup.end();
}

// "fails if all dns clients fail"
#[test]
fn fails_if_all_dns_clients_fail() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, failure("Fail"));
  expect_question4_after(&mut setup.dns_client2, "cats.com", &first);
  reply(&setup.dns_client2, failure("Yet another fail"));
  setup.expect_resolve_failed();
  setup.end();
}

// "gets SRV records if requested"
#[test]
fn gets_srv_records_if_requested() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, Resolve::with_request_type("cats.com", RequestType::Srv));
  let first = expect_srv_question(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&first, &[]));
  setup.dns_client2.expect_no_message_default();
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "response immediately IP address"
#[test]
fn response_immediately_ip_address() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, Resolve::new("127.0.0.1"));
  setup.dns_client1.expect_no_message(dilated(50));
  setup.expect_resolved("127.0.0.1", &[localhost_v4("127.0.0.1", Ttl::effectively_forever())]);
  setup.end();
}

// "response immediately for IPv6 address"
//
// The original reads `/1:2:3:0:0:0:0:0` from the address, whose empty host name shows that no reverse
// lookup was made. An address of the port has no host name.
#[test]
fn response_immediately_for_ipv6_address() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  let name = "1:2:3:0:0:0:0:0";
  setup.ask(&r, Resolve::new(name));
  setup.dns_client1.expect_no_message(dilated(50));
  let ip = Ipv6Addr::new(1, 2, 3, 0, 0, 0, 0, 0);
  let record = ResourceRecord::Aaaa { name: name.into(), ttl: Ttl::effectively_forever(), ip, scope_id: None };
  setup.expect_resolved(name, &[record]);
  setup.end();
}

// Not in the original. `AsyncDnsResolver.scala:106-119`: `InetAddress.getByName` looks a zone that is no
// number up among the network interfaces of the host. Every Unix has a loopback interface.
#[cfg(unix)]
#[test]
fn a_zone_that_names_an_interface_of_the_host_becomes_its_scope_id() {
  if UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_err() {
    // A container may have no IPv6 at all.
    return;
  }
  let loopback = if cfg!(target_os = "linux") { "lo" } else { "lo0" };
  let scope_id = Some(interface_index(loopback));
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  let name = format!("::2%{loopback}");
  setup.ask(&r, Resolve::new(&name));
  let ip = Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 2);
  let record = ResourceRecord::Aaaa { name: name.as_str().into(), ttl: Ttl::effectively_forever(), ip, scope_id };
  setup.expect_resolved(&name, &[record]);
  setup.dns_client1.expect_no_message(dilated(50));
  setup.end();
}

// Not in the original. `AsyncDnsResolver.scala:114-115`: the asker gets the `UnknownHostException` of
// `InetAddress.getByName`.
#[test]
fn a_zone_that_names_no_interface_is_an_unknown_host() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  setup.ask(&r, Resolve::new("fe80::1%nosuch-fraktor"));
  let failure: Status = setup.sender_probe.expect_msg_type();
  assert!(failure.cause().is_some_and(|cause| cause.is::<UnknownHost>()), "{failure:?}");
  setup.dns_client1.expect_no_message(dilated(50));
  setup.end();
}

// Not in the original. `AsyncDnsResolver.scala:106-119`: the host is not asked for a zone that is a number.
#[test]
fn a_zone_that_is_a_number_is_kept() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  let name = "fe80::1%4294967";
  setup.ask(&r, Resolve::new(name));
  let ip = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
  let ttl = Ttl::effectively_forever();
  setup.expect_resolved(name, &[ResourceRecord::Aaaa { name: name.into(), ttl, ip, scope_id: Some(4_294_967) }]);
  setup.end();
}

// "return additional records for SRV requests"
#[test]
fn return_additional_records_for_srv_requests() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  let request = Resolve::with_request_type("cats.com", RequestType::Srv);
  setup.ask(&r, request.clone());
  let first = expect_srv_question(&mut setup.dns_client1, "cats.com");
  let srv_recs = vec![ResourceRecord::Srv {
    name: "cats.com".into(),
    ttl: ttl(5000),
    priority: 1,
    weight: 1,
    port: 1,
    target: "a.cats.com".into(),
  }];
  let a_recs = vec![localhost_v4("a.cats.com", ttl(1))];
  let both = Answer::new(first.id(), srv_recs.clone()).with_additional_records(a_recs.clone());
  reply(&setup.dns_client1, both);
  setup.dns_client2.expect_no_message(dilated(50));
  let expected = Resolved::new("cats.com", srv_recs).with_additional_records(a_recs);
  assert_eq!(setup.sender_probe.expect_msg_type::<Resolved>(), expected);

  // cached the second time, don't have the probe reply
  setup.ask(&r, request);
  assert_eq!(setup.sender_probe.expect_msg_type::<Resolved>(), expected);
  setup.end();
}

// "don't use resolver in failure case if negative-ttl != never"
#[test]
fn do_not_use_resolver_in_failure_case_if_negative_ttl_is_not_never() {
  let mut setup = Setup::new();
  let config = default_config().with_negative_ttl(TtlSetting::Duration(dilated(5000)));
  let r = setup.resolver_with_one_client(&config, random_ids());
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&first, &[]));
  setup.expect_resolved("cats.com", &[]);

  setup.ask(&r, cats_v4());
  setup.dns_client1.expect_no_message(dilated(50));
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "don't use resolver until record in cache will expired"
#[test]
fn do_not_use_resolver_until_record_in_cache_will_expired() {
  let mut setup = Setup::new();
  let r = setup.default_resolver();
  let ipv4_record = localhost_v4("cats.com", ttl(100));
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&first, from_ref(&ipv4_record)));
  setup.expect_resolved("cats.com", from_ref(&ipv4_record));

  setup.ask(&r, cats_v4());
  setup.dns_client1.expect_no_message(dilated(50));
  setup.expect_resolved("cats.com", &[ipv4_record]);
  setup.end();
}

// Not in the original. `AsyncDnsResolver.scala:351-363`: the search names are joined to the name as they
// are, a repeated one is asked again, and every name is asked in lower case. The answer has the name that was
// asked last (`:437-453`).
#[test]
fn search_names_are_joined_as_they_are_and_asked_in_lower_case() {
  let names = |given: &'static str, domains: [&str; 2], ndots: i32| {
    let mut setup = Setup::new();
    let config = DnsSettingsConfig::new(
      NameserversSetting::List(vec!["192.0.2.1".into()]),
      dilated(3000),
      SearchDomainsSetting::List(domains.map(String::from).into()),
      NdotsSetting::Value(ndots),
      TtlSetting::Forever,
      TtlSetting::Never,
      "thread-local-random",
    );
    let r = setup.resolver_with_one_client(&config, random_ids());
    setup.ask(&r, Resolve::with_request_type(given, IPV4_ONLY));
    let asked = [(); 3].map(|()| {
      let question = expect_question(&mut setup.dns_client1);
      reply(&setup.dns_client1, answer(&question, &[]));
      question.name().to_owned()
    });
    setup.expect_resolved(&asked[2], &[]);
    setup.end();
    asked
  };
  assert_eq!(names("Cats.COM", ["Test", "Test"], 1), ["cats.com", "cats.com.test", "cats.com.test"]);
  assert_eq!(names("Cats.", ["Test", "b"], 1), ["cats.", "cats..test", "cats..b"]);
  assert_eq!(names("Cats", ["Test", "b"], 1), ["cats.test", "cats.b", "cats"]);
}

// Not in the original. `AsyncDnsResolver.scala:90-91`: a DNS client that has the name of the resolver's own
// child makes the constructor throw, which stops the resolver.
#[test]
fn a_dns_client_with_the_name_of_the_id_injector_stops_the_resolver() {
  let mut setup = Setup::new();
  let settings = DnsSettingsValues::new(&default_config(), &NoHost).expect("the configuration names every value");
  let cache = SimpleDnsCache::new(Arc::new(SystemClock::new()), &SpinLockFactory);
  let make_client = |context: &mut ActorContext<'_>, _: &[SocketAddr]| {
    vec![context.actor_of(Props::empty(), "requestIdInjector").expect("the first child of that name")]
  };
  let interfaces = Arc::new(SystemNetworkInterfaces);
  let props = AsyncDnsResolver::props(Arc::new(settings), Arc::new(cache), make_client, random_ids(), interfaces);
  let r = setup.spec.system_mut().actor_of(props);
  setup.sender_probe.watch(&r);
  setup.sender_probe.expect_terminated(&r, Duration::from_secs(3));
  setup.end();
}

// "always use resolver if positive-ttl = never"
#[test]
fn always_use_resolver_if_positive_ttl_is_never() {
  let mut setup = Setup::new();
  let r = setup.resolver_with_one_client(&default_config().with_positive_ttl(TtlSetting::Never), random_ids());
  let records = [localhost_v4("cats.com", ttl(100))];
  for _ in 0..2 {
    setup.ask(&r, cats_v4());
    let question = expect_question4(&mut setup.dns_client1, "cats.com");
    reply(&setup.dns_client1, answer(&question, &records));
    setup.expect_resolved("cats.com", &records);
  }
  setup.end();
}

// "don't use resolver until cache record will be expired"
#[test]
fn do_not_use_resolver_until_cache_record_will_be_expired() {
  let mut setup = Setup::new();
  let config = default_config().with_positive_ttl(TtlSetting::Duration(dilated(200)));
  let r = setup.resolver_with_one_client(&config, random_ids());
  let records = [localhost_v4("cats.com", ttl(100))];
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&first, &records));
  setup.expect_resolved("cats.com", &records);

  setup.ask(&r, cats_v4());
  setup.dns_client1.expect_no_message(dilated(50));
  setup.expect_resolved("cats.com", &records);

  thread::sleep(dilated(200));
  setup.ask(&r, cats_v4());
  let second = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&second, &records));
  setup.expect_resolved("cats.com", &records);
  setup.end();
}

// "attempt to drop a failed question on timeout"
#[test]
fn attempt_to_drop_a_failed_question_on_timeout() {
  let mut setup = Setup::new();
  let r = setup.resolver_with_one_client(&config_with_timeout(1), random_ids());
  setup.ask(&r, cats_v4());
  let question = expect_question4(&mut setup.dns_client1, "cats.com");
  // The ask times out because there is no reply, so the pending question is dropped.
  expect_drop_of(&mut setup.dns_client1, &question);
  setup.end();
}

// "not reuse the request ids of pending requests"
#[test]
fn not_reuse_the_request_ids_of_pending_requests() {
  const RESOLVE_COUNT: usize = 10;
  let mut setup = Setup::new();
  let r = setup.resolver_with_two_clients(deterministic_ids([1, 2, 1, 3, 4, 5, 6, 7, 8, 9, 10]));

  // Different names, so that no request joins the resolution of another one.
  for i in 1..=RESOLVE_COUNT {
    setup.ask(&r, Resolve::with_request_type(format!("host{i}.cats.com"), IPV4_ONLY));
  }
  let received = [(); RESOLVE_COUNT].map(|()| {
    let question = expect_question(&mut setup.dns_client1);
    assert!(matches!(question, DnsQuestion::Question4 { .. }), "{question:?}");
    (question, setup.dns_client1.last_message().sender().clone())
  });
  let ids: BTreeSet<i16> = received.iter().map(|(question, _)| question.id()).collect();
  assert_eq!(ids.len(), RESOLVE_COUNT, "{received:?}");

  for (question, reply_to) in &received {
    reply_to.tell(answer(question, &[]), setup.dns_client1.ref_handle());
  }
  for _ in 0..RESOLVE_COUNT {
    setup.sender_probe.expect_msg_type::<Resolved>();
  }
  setup.end();
}

// "reuse confirmed dropped request ids"
#[test]
fn reuse_confirmed_dropped_request_ids() {
  let mut setup = Setup::new();
  let r = setup.resolver_with_one_client(&config_with_timeout(200), deterministic_ids([1, 1, 2]));
  setup.ask(&r, Resolve::with_request_type("host1.cats.com", IPV4_ONLY));
  let timed_out = expect_question4(&mut setup.dns_client1, "host1.cats.com");
  expect_drop_of(&mut setup.dns_client1, &timed_out);
  reply(&setup.dns_client1, Dropped::new(timed_out.id()));
  setup.expect_resolve_failed();

  setup.ask(&r, Resolve::with_request_type("host2.cats.com", IPV4_ONLY));
  let reused = expect_question4(&mut setup.dns_client1, "host2.cats.com");
  assert_eq!(reused.id(), timed_out.id());
  reply(&setup.dns_client1, answer(&reused, &[]));
  setup.expect_resolved("host2.cats.com", &[]);
  setup.end();
}

// "retry request ids that duplicate an untracked in-flight request"
#[test]
fn retry_request_ids_that_duplicate_an_untracked_in_flight_request() {
  let mut setup = Setup::new();
  let r = setup.resolver_with_one_client(&default_config(), deterministic_ids([1, 1, 2, 2, 3]));
  let [mut asker1, mut asker2] = [(); 2].map(|()| TestProbe::new(setup.spec.system_mut()));

  asker1.send(&r, Resolve::with_request_type("host1.cats.com", IPV4_ONLY));
  let first = expect_question4(&mut setup.dns_client1, "host1.cats.com");
  let first_sender = setup.dns_client1.last_message().sender().clone();

  asker2.send(&r, Resolve::with_request_type("host2.cats.com", IPV4_ONLY));
  let duplicated = expect_question4_after(&mut setup.dns_client1, "host2.cats.com", &first);
  reply(&setup.dns_client1, DuplicateId::new(duplicated.id()));
  let retried = expect_question4_after(&mut setup.dns_client1, "host2.cats.com", &duplicated);

  first_sender.tell(answer(&first, &[]), setup.dns_client1.ref_handle());
  reply(&setup.dns_client1, answer(&retried, &[]));
  expect_resolved(&mut asker1, "host1.cats.com", &[]);
  expect_resolved(&mut asker2, "host2.cats.com", &[]);
  setup.end();
}

// "allow duplicate id retries to use their own resolver timeout"
#[test]
fn allow_duplicate_id_retries_to_use_their_own_resolver_timeout() {
  let mut setup = Setup::new();
  let r = setup.resolver_with_one_client(&config_with_timeout(800), deterministic_ids([1, 2]));
  setup.ask(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  setup.dns_client1.expect_no_message(dilated(500));
  reply(&setup.dns_client1, DuplicateId::new(first.id()));

  let retried = expect_question4_after(&mut setup.dns_client1, "cats.com", &first);
  setup.dns_client1.expect_no_message(dilated(450));
  reply(&setup.dns_client1, answer(&retried, &[]));
  setup.expect_resolved("cats.com", &[]);
  setup.end();
}

// "reuse in-progress resolutions"
#[test]
fn reuse_in_progress_resolutions() {
  let mut setup = Setup::new();
  let [mut asker1, mut asker2] = [(); 2].map(|()| TestProbe::new(setup.spec.system_mut()));
  let r = setup.resolver_with_one_client(&default_config(), random_ids());

  asker1.send(&r, cats_v4());
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  // The second request joins the resolution of the first one, so there is no second question.
  asker2.send(&r, cats_v4());
  setup.dns_client1.expect_no_message(dilated(50));
  reply(&setup.dns_client1, answer(&first, &[]));

  expect_resolved(&mut asker1, "cats.com", &[]);
  expect_resolved(&mut asker2, "cats.com", &[]);
  setup.end();
}

// "clear failed in-flight requests so they can be retried"
#[test]
fn clear_failed_in_flight_requests_so_they_can_be_retried() {
  let mut setup = Setup::new();
  let mut senders = [(); 2].map(|()| TestProbe::new(setup.spec.system_mut()));
  let records = [localhost_v4("cats.com", ttl(60))];
  let r = setup.resolver_with_one_client(&default_config(), random_ids());

  senders.iter().for_each(|sender| sender.send(&r, cats_v4()));
  let first = expect_question4(&mut setup.dns_client1, "cats.com");
  // The second request joins the resolution of the first one, so there is no second question.
  setup.dns_client1.expect_no_message(dilated(50));
  reply(&setup.dns_client1, failure("Nope"));
  for sender in &mut senders {
    assert!(sender.expect_msg_type::<Status>().is_failure());
  }
  expect_drop_of(&mut setup.dns_client1, &first);
  reply(&setup.dns_client1, Dropped::new(first.id()));

  // if at first you don't succeed...
  senders.iter().for_each(|sender| sender.send(&r, cats_v4()));
  let second = expect_question4(&mut setup.dns_client1, "cats.com");
  reply(&setup.dns_client1, answer(&second, &records));
  for sender in &mut senders {
    expect_resolved(sender, "cats.com", &records);
  }
  setup.end();
}
