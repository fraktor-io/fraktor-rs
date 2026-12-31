// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `PropsLookup` answers as `Props` does for every chain of up to four nodes
//! (`Props.scala:104-131`).

use fraktor_actor_typed_domain::props::{PropsEntryKind, PropsLookup};
use fraktor_actor_typed_kernel::props::{ActorTags, DispatcherSelector, MailboxSelector, Props, PropsEntry};

const LONGEST_CHAIN: usize = 4;

fn prepended(chain: &Props) -> [Props; 5] {
  [
    chain.clone().with_dispatcher(DispatcherSelector::Default),
    chain.clone().with_dispatcher(DispatcherSelector::SameAsParent),
    chain.clone().with_dispatcher(DispatcherSelector::from_config("dispatcher")),
    chain.clone().with_mailbox(MailboxSelector::from_config("mailbox")),
    chain.clone().with_tags(ActorTags::create("tag")),
  ]
}

fn chains() -> Vec<Props> {
  let mut chains = vec![Props::empty()];
  let mut longest = chains.clone();
  for _ in 0..LONGEST_CHAIN {
    longest = longest.iter().flat_map(prepended).collect();
    chains.extend_from_slice(&longest);
  }
  chains
}

#[test]
fn every_chain_resolves_to_the_dispatcher_of_its_codes() {
  for props in chains() {
    let codes: Vec<u8> = props.entries().iter().map(PropsEntry::dispatcher_code).collect();
    assert_eq!(
      PropsLookup::resolve_dispatcher_code(&codes),
      props.first_dispatcher_or_default().kind_code(),
      "{props:?}"
    );
  }
}

#[test]
fn every_chain_holds_as_many_nodes_of_a_kind_as_the_lookup_counts() {
  for props in chains() {
    let kinds: Vec<PropsEntryKind> = props.entries().iter().map(PropsEntry::kind).collect();
    for (kind, held, found) in [
      (PropsEntryKind::Dispatcher, props.all_dispatchers().len(), props.first_dispatcher().is_some()),
      (PropsEntryKind::Mailbox, props.all_mailboxes().len(), props.first_mailbox().is_some()),
      (PropsEntryKind::Tags, props.all_tags().len(), props.first_tags().is_some()),
    ] {
      assert_eq!(PropsLookup::count_of(&kinds, kind), held, "{kind:?} in {props:?}");
      assert_eq!(PropsLookup::first_index_of(&kinds, kind).is_some(), found, "{kind:?} in {props:?}");
    }
  }
}
