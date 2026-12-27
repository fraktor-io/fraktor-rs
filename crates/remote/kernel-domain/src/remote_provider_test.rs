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

//! Tables of the decisions of the remote provider.

use super::{
  ActorOfRoute, AddressMatch, ExternalAddressRoute, MergedScope, PathText, ResolveRoute, RootGuardianRoute,
  StartupPolicy, TransportSecurity, UnsafeUseNotice, WatchRoute,
};

const BOTH: [bool; 2] = [false, true];

#[test]
fn an_own_address_wins_over_every_reason_to_refuse_it() {
  for known in BOTH {
    for host in BOTH {
      for accepted in BOTH {
        assert_eq!(AddressMatch::decide(true, known, host, accepted), AddressMatch::Own);
        let expected = if known && host && accepted { AddressMatch::Reachable } else { AddressMatch::Refused };
        assert_eq!(AddressMatch::decide(false, known, host, accepted), expected);
      }
    }
  }
}

#[test]
fn a_text_leads_to_the_reference_of_its_address() {
  assert_eq!(ResolveRoute::of_text(PathText::Ignore), ResolveRoute::Ignore);
  assert_eq!(ResolveRoute::of_text(PathText::Invalid), ResolveRoute::DeadLetters);
  for (address, route, anchor) in [
    (AddressMatch::Own, ResolveRoute::Local, RootGuardianRoute::RootGuardian),
    (AddressMatch::Reachable, ResolveRoute::Remote, RootGuardianRoute::Remote),
    (AddressMatch::Refused, ResolveRoute::Empty, RootGuardianRoute::Empty),
  ] {
    assert_eq!(ResolveRoute::of_text(PathText::Path(address)), route);
    assert_eq!(ResolveRoute::of_path(address), route);
    assert_eq!(RootGuardianRoute::decide(address), anchor);
  }
}

#[test]
fn the_transport_names_an_address_only_for_a_host_with_a_port() {
  assert_eq!(ExternalAddressRoute::decide(true, false, false, false), ExternalAddressRoute::Local);
  assert_eq!(ExternalAddressRoute::decide(false, true, true, true), ExternalAddressRoute::OfTransport);
  for (host, port, known) in [(false, true, true), (true, false, true), (true, true, false)] {
    assert_eq!(ExternalAddressRoute::decide(false, host, port, known), ExternalAddressRoute::Unreachable);
  }
}

#[test]
fn only_the_remote_watcher_watches_over_the_wire() {
  for is_watch in BOTH {
    assert_eq!(WatchRoute::decide(is_watch, true, false, true), WatchRoute::RemoteWatcher);
    assert_eq!(WatchRoute::decide(is_watch, true, true, true), WatchRoute::Wire);
    assert_eq!(WatchRoute::decide(is_watch, false, false, true), WatchRoute::Wire);
  }
  assert_eq!(WatchRoute::decide(true, true, false, false), WatchRoute::DropWithNotice);
  assert_eq!(WatchRoute::decide(false, true, false, false), WatchRoute::DropSilently);
}

#[test]
fn an_actor_is_made_elsewhere_only_when_everything_allows_it() {
  for scope in [MergedScope::NotRemote, MergedScope::RemoteHere] {
    assert_eq!(ActorOfRoute::decide(false, scope, true, true, true), ActorOfRoute::Local);
  }
  let elsewhere = MergedScope::RemoteElsewhere;
  assert_eq!(ActorOfRoute::decide(true, elsewhere, false, true, true), ActorOfRoute::Local);
  assert_eq!(ActorOfRoute::decide(false, elsewhere, true, true, true), ActorOfRoute::Refused);
  assert_eq!(ActorOfRoute::decide(false, elsewhere, false, true, true), ActorOfRoute::Remote);
  assert_eq!(ActorOfRoute::decide(false, elsewhere, false, false, true), ActorOfRoute::LocalWithNotice);
  assert_eq!(ActorOfRoute::decide(false, elsewhere, false, true, false), ActorOfRoute::LocalWithNotice);
}

#[test]
fn the_start_follows_the_settings() {
  let defaults = StartupPolicy::decide(false, false, true, true, TransportSecurity::PlainTcp);
  assert_eq!(
    defaults,
    StartupPolicy {
      starts_watchers: false,
      warns_of_dropped_use: true,
      warns_of_direct_use: true,
      unsafe_use: UnsafeUseNotice::ClusterRecommended,
      warns_of_plain_text: true,
    }
  );
  let unsafe_use = StartupPolicy::decide(false, true, true, false, TransportSecurity::PlainUdp);
  assert!(unsafe_use.starts_watchers && !unsafe_use.warns_of_dropped_use && unsafe_use.warns_of_plain_text);
  assert_eq!(unsafe_use.unsafe_use, UnsafeUseNotice::EnabledAnyway);
  let cluster = StartupPolicy::decide(true, false, true, false, TransportSecurity::Tls);
  assert!(cluster.starts_watchers && !cluster.warns_of_dropped_use && !cluster.warns_of_plain_text);
  assert_eq!(cluster.unsafe_use, UnsafeUseNotice::Silent);
}
