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

//! Unit tests for the values a pool carries and how a section pool takes the
//! ones it leaves unset (`RouterConfig.scala:116-133`, `Pool.enrichWithPoolDispatcher`).

use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::deploy::DefaultResizer,
  actor::supervision::{Directive, RestartWindow, SupervisorStrategy},
  actor::Props,
  routing::router_config::{FromConfig, PoolKind, RouterConfig},
};

fn resizer(lower_bound: u32) -> DefaultResizer {
  DefaultResizer::new(lower_bound, 10, 1, 0.2, 0.3, 0.1, 10).expect("the resizer is valid")
}

fn stopping() -> SupervisorStrategy {
  SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Stop)
}

#[test]
fn a_pool_without_settings_takes_the_strategy_and_the_resizer_of_the_other_pool() {
  let section = RouterConfig::new(PoolKind::Random, 4).with_pool_dispatcher(true);
  let other = RouterConfig::new(PoolKind::RoundRobin, 12)
    .with_router_dispatcher("other-head")
    .with_resizer(resizer(2))
    .with_supervisor_strategy(stopping());

  let merged = section.override_unset_config(&other);

  assert_eq!(merged.pool, PoolKind::Random);
  assert_eq!(merged.nr_of_instances, 4);
  assert_eq!(merged.router_dispatcher, None);
  assert!(merged.use_pool_dispatcher());
  assert_eq!(merged.resizer().and_then(|resizer| resizer.downcast_ref::<DefaultResizer>()), Some(&resizer(2)));
  assert!(merged.supervisor_strategy().expect("the strategy is taken").equals_as_pekko(&stopping()));
}

#[test]
fn a_pool_keeps_the_strategy_and_the_resizer_it_sets() {
  let own = SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded);
  let section = RouterConfig::new(PoolKind::Random, 4).with_resizer(resizer(1)).with_supervisor_strategy(own.clone());
  let other = RouterConfig::new(PoolKind::RoundRobin, 12).with_resizer(resizer(2)).with_supervisor_strategy(stopping());

  let merged = section.override_unset_config(&other);

  assert_eq!(merged.resizer().and_then(|resizer| resizer.downcast_ref::<DefaultResizer>()), Some(&resizer(1)));
  assert!(merged.supervisor_strategy().expect("the strategy is kept").equals_as_pekko(&own));
}

#[test]
fn an_other_pool_without_settings_changes_nothing() {
  let section = RouterConfig::new(PoolKind::Random, 4);
  assert_eq!(section.override_unset_config(&RouterConfig::new(PoolKind::RoundRobin, 12)), section);
}

#[test]
fn strategies_compare_as_pekko_case_classes_without_the_decider() {
  // `FromConfig` folds an unset strategy into `Pool.defaultSupervisorStrategy` as a pool does.
  assert_eq!(
    FromConfig::default().with_supervisor_strategy(SupervisorStrategy::default_strategy()),
    FromConfig::default()
  );
  assert_ne!(FromConfig::default().with_supervisor_strategy(stopping()), FromConfig::default());
  let pool = RouterConfig::new(PoolKind::Random, 4);
  // `OneForOneStrategy()` with any decider equals `Pool.defaultSupervisorStrategy`.
  assert_eq!(pool.clone().with_supervisor_strategy(SupervisorStrategy::default_strategy()), pool);
  assert_eq!(
    pool.clone().with_supervisor_strategy(stopping()),
    pool.clone().with_supervisor_strategy(SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Resume))
  );
  assert_ne!(pool.clone().with_supervisor_strategy(stopping()), pool);
  assert_ne!(
    pool.clone().with_supervisor_strategy(SupervisorStrategy::one_for_one(3)),
    pool.clone().with_supervisor_strategy(SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded))
  );
  assert_ne!(
    pool.clone().with_supervisor_strategy(SupervisorStrategy::default_strategy().with_logging_enabled(false)),
    pool
  );
}

#[test]
fn a_pool_dispatcher_replaces_only_the_default_dispatcher_of_the_routees() {
  let path = ActorPath::from_string("pekko://sys/user/parent/config").expect("the path is valid");
  let pool = RouterConfig::new(PoolKind::Random, 4).with_pool_dispatcher(true);

  let enriched = pool.enrich_with_pool_dispatcher(Props::empty(), &path);
  assert_eq!(enriched.dispatcher(), Some("pekko.actor.deployment./parent/config.pool-dispatcher"));

  let empty = pool.enrich_with_pool_dispatcher(Props::empty().with_dispatcher(""), &path);
  assert_eq!(empty.dispatcher(), Some("pekko.actor.deployment./parent/config.pool-dispatcher"));

  let named = pool.enrich_with_pool_dispatcher(Props::empty().with_dispatcher("mine"), &path);
  assert_eq!(named.dispatcher(), Some("mine"));

  let unused = RouterConfig::new(PoolKind::Random, 4).enrich_with_pool_dispatcher(Props::empty(), &path);
  assert_eq!(unused.dispatcher(), None);
}
