// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The local receptionist's service and subscriber table.

use alloc::{collections::BTreeMap, sync::Arc, vec::Vec};

use super::{registry_entry::RegistryEntry, Membership, ReceptionistAction};

type EntriesByKey<K, A, S, U> = BTreeMap<K, Arc<Vec<RegistryEntry<A, S, U>>>>;

/// Stores both roles an actor can hold for each service key.
/// `K` and `A` identify a key and actor incarnation. `S` and `U` retain
/// the service and subscriber handles. Clones share each key's entries
/// until that key changes.
#[derive(Clone)]
pub struct Registry<K, A, S, U> {
  entries: EntriesByKey<K, A, S, U>,
}

impl<K, A, S, U> Default for Registry<K, A, S, U> {
  fn default() -> Self {
    Self { entries: BTreeMap::new() }
  }
}

impl<K: Ord, A, S, U> Registry<K, A, S, U> {
  /// Returns the services to include in a listing for `key`.
  pub fn services(&self, key: &K) -> impl Iterator<Item = &S> {
    self.entries(key).iter().filter_map(|entry| entry.instance.as_ref())
  }

  /// Returns the recipients of an update to `key`.
  pub fn subscribers(&self, key: &K) -> impl Iterator<Item = &U> {
    self.entries(key).iter().filter_map(|entry| entry.subscriber.as_ref())
  }

  fn entries(&self, key: &K) -> &[RegistryEntry<A, S, U>] {
    self.entries.get(key).map_or(&[], |entries| entries.as_slice())
  }
}

impl<K: Clone + Ord, A: Clone + Eq, S: Clone, U: Clone> Registry<K, A, S, U> {
  /// Registers one service and returns whether the actor needs a service
  /// watch, which is when it provides no other service yet
  /// (`LocalReceptionist.scala:187-188`).
  pub fn register(&mut self, key: &K, actor: A, instance: S) -> bool {
    let watch = self.roles_across_keys(&actor).needs_watch(ReceptionistAction::Register);
    self.apply(key, RegistryEntry { actor, instance: Some(instance), subscriber: None }, ReceptionistAction::Register);
    watch
  }

  /// Removes one registration. Returns `None` if the command is silent,
  /// or `Some` with whether the service watch should be cancelled, which is
  /// when the actor provides no other service (`LocalReceptionist.scala:197-203`).
  pub fn deregister(&mut self, key: &K, actor: &A) -> Option<bool> {
    let has_registration = self.roles_across_keys(actor).registered;
    let change = RegistryEntry { actor: actor.clone(), instance: None, subscriber: None };
    self
      .apply(key, change, ReceptionistAction::Deregister { has_registration })
      .then(|| self.roles_across_keys(actor).ends_service_watch())
  }

  /// Adds a subscriber and returns whether the actor needs a subscriber
  /// watch, which is when it subscribes to no other key yet
  /// (`LocalReceptionist.scala:225-226`).
  pub fn subscribe(&mut self, key: &K, actor: A, subscriber: U) -> bool {
    let watch = self.roles_across_keys(&actor).needs_watch(ReceptionistAction::Subscribe);
    self.apply(
      key,
      RegistryEntry { actor, instance: None, subscriber: Some(subscriber) },
      ReceptionistAction::Subscribe,
    );
    watch
  }

  /// Removes every registration of a stopped service and returns the keys
  /// whose service set changed (`LocalReceptionist.scala:240-246`).
  pub fn service_terminated(&mut self, actor: &A) -> Vec<K> {
    self.terminated(actor, ReceptionistAction::ServiceTerminated)
  }

  /// Removes every subscription of a stopped subscriber
  /// (`LocalReceptionist.scala:248-253`).
  pub fn subscriber_terminated(&mut self, actor: &A) {
    drop(self.terminated(actor, ReceptionistAction::SubscriberTerminated));
  }

  /// Returns the keys under which `actor` provides a service.
  pub fn services_of(&self, actor: &A) -> Vec<K> {
    self.keys_where(actor, |role| role.registered)
  }

  /// Returns the keys to which `actor` subscribes.
  pub fn subscriptions_of(&self, actor: &A) -> Vec<K> {
    self.keys_where(actor, |role| role.subscribed)
  }

  fn terminated(&mut self, actor: &A, action: ReceptionistAction) -> Vec<K> {
    let keys: Vec<K> = self.entries.keys().cloned().collect();
    keys
      .into_iter()
      .filter(|key| {
        let change = RegistryEntry { actor: actor.clone(), instance: None, subscriber: None };
        self.apply(key, change, action)
      })
      .collect()
  }

  fn keys_where(&self, actor: &A, role: impl Fn(Membership) -> bool) -> Vec<K> {
    self
      .entries
      .iter()
      .filter(|(_, entries)| entries.iter().any(|entry| &entry.actor == actor && role(entry.membership())))
      .map(|(key, _)| key.clone())
      .collect()
  }

  fn roles<'a>(&'a self, actor: &'a A) -> impl Iterator<Item = Membership> + 'a {
    self
      .entries
      .values()
      .filter_map(move |entries| entries.iter().find(|entry| &entry.actor == actor).map(RegistryEntry::membership))
  }

  fn roles_across_keys(&self, actor: &A) -> Membership {
    self.roles(actor).fold(Membership::default(), Membership::merge)
  }

  fn apply(&mut self, key: &K, change: RegistryEntry<A, S, U>, action: ReceptionistAction) -> bool {
    let entries = self.entries(key);
    let previous = entries.iter().position(|entry| entry.actor == change.actor);
    let membership = previous.map_or_else(Membership::default, |index| entries[index].membership());
    let decision = membership.apply(action);
    if membership == decision.membership {
      return decision.publish;
    }
    let entries = Arc::make_mut(self.entries.entry(key.clone()).or_default());
    match previous {
      | Some(index) if decision.membership.holds_a_role() => entries[index].update(change, decision.membership),
      | Some(index) => drop(entries.swap_remove(index)),
      | None => entries.push(change),
    }
    if entries.is_empty() {
      self.entries.remove(key);
    }
    decision.publish
  }
}
