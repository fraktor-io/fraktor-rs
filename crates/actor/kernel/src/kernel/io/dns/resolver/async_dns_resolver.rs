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

//! The resolver.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use fraktor_actor_domain::dns::resolution::{AddressScope, AnswerCache, NumericName};
use fraktor_actor_port::dns::NetworkInterfaces;
use fraktor_actor_port::id::IdGenerator;

use super::dns_resolution_actor::DnsResolutionActor;
use super::request_id_injector::RequestIdInjector;
use super::resolution_answer::ResolutionAnswer;
use super::{ResolveFailed, UnknownHost};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::logging::{LogLevel, LogPublisher};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props, Status};
use crate::kernel::io::dns::dns_protocol::{RequestType, Resolve, Resolved};
use crate::kernel::io::dns::dns_resource_records::ResourceRecord;
use crate::kernel::io::dns::settings::{CachePolicy, DnsSettingsValues, Ttl};
use crate::kernel::io::dns::SimpleDnsCache;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// Answers each [`Resolve`] with a [`Resolved`], or with a [`Status::failure`] of a [`ResolveFailed`]. A name
/// that is written like an address and is none fails with an [`UnknownHost`], and so does an IPv6 address whose
/// zone names no network interface.
///
/// Mirrors `org.apache.pekko.io.dns.internal.AsyncDnsResolver`. An answer in the cache is given at once,
/// and so are `localhost` and a name that is written as an address. Every other name is asked for, first
/// with the first DNS client. The next client is asked when one fails or does not reply within the resolve
/// timeout. Askers for the same name and the same records share one resolution.
///
/// Make one with [`props`](Self::props).
pub struct AsyncDnsResolver {
  settings: Arc<DnsSettingsValues>,
  cache: Arc<SimpleDnsCache>,
  interfaces: Arc<dyn NetworkInterfaces>,
  resolvers: Arc<Vec<ActorRef>>,
  /// The error is reported by `pre_start`, so a running resolver has the injector.
  request_id_injector: Result<ActorRef, ActorCreationError>,
  /// The askers that wait for each resolution, the last one first.
  in_flight: BTreeMap<Resolve, Vec<ActorRef>>,
  log: LogPublisher,
}

impl AsyncDnsResolver {
  /// Returns the recipe of a resolver that keeps its answers in `cache`.
  ///
  /// `client_factory` makes one DNS client for each name server of `settings`, as children of the resolver.
  /// A resolver without a client fails every name that it has to ask for.
  /// `interfaces` give the scope id of an address whose zone is a name, such as `fe80::1%eth0`.
  /// The resolver fails its start when `client_factory` has given a child the name `requestIdInjector`,
  /// which it needs for a child of its own.
  pub fn props<F>(
    settings: Arc<DnsSettingsValues>,
    cache: Arc<SimpleDnsCache>,
    client_factory: F,
    id_generator: Arc<dyn IdGenerator>,
    interfaces: Arc<dyn NetworkInterfaces>,
  ) -> Props
  where
    F: Fn(&mut ActorContext<'_>, &[SocketAddr]) -> Vec<ActorRef> + Send + Sync + 'static,
  {
    Props::with_context(move |context| {
      put_localhost(&cache);
      let log = LogPublisher::for_actor(context);
      if log.is_debug_enabled() {
        let template = "Using name servers [{}] and search domains [{}] with ndots={}";
        let name_servers = format!("{:?}", settings.name_servers());
        let search_domains = settings.search_domains().join(", ");
        log.log(LogLevel::Debug, template, &[name_servers, search_domains, settings.ndots().to_string()]);
      }
      let resolvers = Arc::new(client_factory(context, settings.name_servers()));
      let injector = RequestIdInjector::props(Arc::clone(&id_generator));
      let request_id_injector = context.actor_of(injector, "requestIdInjector");
      Self {
        settings: Arc::clone(&settings),
        cache: Arc::clone(&cache),
        interfaces: Arc::clone(&interfaces),
        resolvers,
        request_id_injector,
        in_flight: BTreeMap::new(),
        log,
      }
    })
  }

  fn resolve(&mut self, context: &mut ActorContext<'_>, request: &Resolve) {
    let asker = context.sender();
    if let Some(resolved) = self.cache.cached(request) {
      self.log.log(LogLevel::Debug, "cached {}", &[resolved.name()]);
      return context.tell(&asker, Resolved::clone(&resolved));
    }
    if let Some(numeric) = NumericName::parse(request.name()) {
      return self.answer_numeric_name(context, request, numeric);
    }
    if let Some(waiters) = self.in_flight.get_mut(request) {
      return waiters.insert(0, asker);
    }
    let (false, Ok(request_id_injector)) = (self.resolvers.is_empty(), &self.request_id_injector) else {
      let failure = ResolveFailed::with_name_servers(request.name(), self.settings.name_servers());
      return context.tell(&asker, Status::failure(failure));
    };
    self.in_flight.insert(request.clone(), vec![asker]);
    let resolution = DnsResolutionActor::props(
      Arc::clone(&self.settings),
      request_id_injector.clone(),
      request.clone(),
      context.self_ref(),
      Arc::clone(&self.resolvers),
    );
    context.actor_of_anonymous(resolution);
  }

  /// Answers without a question, and keeps an address for good.
  fn answer_numeric_name(&self, context: &mut ActorContext<'_>, request: &Resolve, numeric: NumericName) {
    let asker = context.sender();
    let (name, ttl) = (request.name().to_string(), Ttl::effectively_forever());
    let record = match numeric {
      | NumericName::V4(ip) => Some(ResourceRecord::A { name, ttl, ip: IpAddr::V4(ip.into()) }),
      | NumericName::V6(ip, scope_id) => Some(ResourceRecord::Aaaa { name, ttl, ip: ip.into(), scope_id }),
      | NumericName::NamedZone(ip) => {
        let scope_id = self.scope_id_of_zone(&name, ip);
        scope_id.map(|id| ResourceRecord::Aaaa { name, ttl, ip: ip.into(), scope_id: Some(id) })
      },
      | NumericName::Malformed => None,
    };
    let Some(record) = record else {
      return context.tell(&asker, Status::failure(UnknownHost::new(request.name())));
    };
    let resolved = Arc::new(Resolved::new(request.name(), vec![record]));
    self.cache.put(request.clone(), Arc::clone(&resolved), CachePolicy::Ttl(ttl));
    context.tell(&asker, Resolved::clone(&resolved));
  }

  /// Looks the zone of `name` up among the network interfaces. An interface without an address whose scope id
  /// is good for `ip` counts as none.
  fn scope_id_of_zone(&self, name: &str, ip: [u8; 16]) -> Option<u32> {
    let (_, zone) = name.split_once('%')?;
    let scope = AddressScope::of(ip);
    let addresses = self.interfaces.ipv6_addresses(zone);
    let fitting = addresses.iter().find(|(address, _)| scope.takes_scope_id_of(AddressScope::of(address.octets())));
    fitting.map(|(_, scope_id)| *scope_id)
  }

  fn resolution_ended(&mut self, context: &mut ActorContext<'_>, ended: &ResolutionAnswer) {
    let Some(waiters) = self.in_flight.remove(&ended.request) else {
      return;
    };
    let reply = match &ended.result {
      | Ok(resolved) => {
        self.keep(&ended.request, resolved);
        self.log.log(LogLevel::Debug, "resolved {}", &[resolved.name()]);
        Message::new(resolved.clone())
      },
      | Err(failure) => Message::new(Status::failure(failure.clone())),
    };
    for waiter in waiters {
      waiter.send_message(reply.clone(), context.self_ref());
    }
  }

  /// Keeps an answer as long as each of its records and the policy allow. An answer without records has a
  /// policy of its own.
  fn keep(&self, request: &Resolve, resolved: &Resolved) {
    let negative = self.settings.negative_cache_policy();
    let policy = match AnswerCache::for_answer(resolved.records().is_empty(), negative == CachePolicy::Never) {
      | AnswerCache::Skip => return,
      | AnswerCache::Negative => negative,
      | AnswerCache::Positive => {
        let ttls = resolved.records().iter().map(|record| CachePolicy::Ttl(record.ttl()));
        ttls.fold(self.settings.positive_cache_policy(), CachePolicy::shorter)
      },
    };
    self.cache.put(request.clone(), Arc::new(resolved.clone()), policy);
  }
}

impl Actor for AsyncDnsResolver {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.request_id_injector.as_ref().map(|_| ()).map_err(|refusal| ActorError::from(refusal.clone()))
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<Resolve>() {
      self.resolve(context, request);
    } else if let Some(ended) = message.downcast_ref::<ResolutionAnswer>() {
      self.resolution_ended(context, ended);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

/// Puts `localhost` into the cache, so that no name server is ever asked for it.
///
/// As in the original, the answer to a request for IPv6 addresses alone is an [`ResourceRecord::A`] too.
fn put_localhost(cache: &SimpleDnsCache) {
  let ttl = Ttl::effectively_forever();
  let addresses: [(bool, bool, IpAddr); 3] = [
    (true, true, Ipv4Addr::LOCALHOST.into()),
    (true, false, Ipv4Addr::LOCALHOST.into()),
    (false, true, Ipv6Addr::LOCALHOST.into()),
  ];
  for (ipv4, ipv6, ip) in addresses {
    let request = Resolve::with_request_type("localhost", RequestType::Ip { ipv4, ipv6 });
    let record = ResourceRecord::A { name: "localhost".to_string(), ttl, ip };
    cache.put(request, Arc::new(Resolved::new("localhost", vec![record])), CachePolicy::Ttl(ttl));
  }
}
