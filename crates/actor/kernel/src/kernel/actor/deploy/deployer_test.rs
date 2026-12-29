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

//! Unit tests for the boundaries of the deployer that the ported
//! cases do not reach (design of #195, section 3).

use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::time::Duration;
use fraktor_actor_domain::actor::DeploySetting;
use fraktor_actor_port::executor::ExecutorSettings;

use super::split_deployment_path;
use crate::kernel::actor::deploy::CustomRouterRegistry;
use crate::kernel::actor::deploy::DefaultResizer;
use crate::kernel::actor::deploy::Deploy;
use crate::kernel::actor::deploy::DeployError;
use crate::kernel::actor::deploy::DeployedRouter;
use crate::kernel::actor::deploy::Deployer;
use crate::kernel::actor::deploy::DeploymentSection;
use crate::kernel::actor::deploy::DeploymentValue;
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::deploy::NumberOfInstances;
use crate::kernel::actor::deploy::ResizerSection;
use crate::kernel::actor::deploy::RouterSelection;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::Directive;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Props;
use crate::kernel::collections::wildcard_index::WildcardIndexError;
use crate::kernel::message::Message;
use crate::kernel::routing::router_config::CustomRouterConfig;
use crate::kernel::routing::router_config::FromConfig;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::Routee;
use crate::kernel::routing::Router;
use crate::kernel::routing::RoutingLogic;
use crate::kernel::sync::Arc;
use spin::Mutex;

fn deploy_value(path: &str) -> Deploy {
  Deploy {
    path: path.to_string(),
    section: DeploymentSection::default(),
    router: DeployedRouter::NoRouter,
    scope: DeploySetting::NotGiven,
    dispatcher: DeploySetting::NotGiven,
    mailbox: DeploySetting::NotGiven,
    ..Deploy::default()
  }
}

#[test]
fn split_follows_the_java_rules() {
  assert_eq!(split_deployment_path("/service/"), vec!["service".to_string()]);
  assert_eq!(split_deployment_path("/"), Vec::<String>::new());
  assert_eq!(split_deployment_path(""), Vec::<String>::new());
  assert_eq!(split_deployment_path("service"), Vec::<String>::new());
  assert_eq!(split_deployment_path("a/b"), vec!["b".to_string()]);
  assert_eq!(split_deployment_path("//a"), vec!["".to_string(), "a".to_string()]);
  assert_eq!(split_deployment_path("/a/b/c"), vec!["a".to_string(), "b".to_string(), "c".to_string()]);
}

#[test]
fn a_trailing_slash_key_is_found_by_its_trimmed_path() {
  let mut deployer = Deployer::from_sections([]).expect("empty");
  deployer.deploy(deploy_value("/service/")).expect("a trailing slash is not an error");
  let found = deployer.lookup_path("/service").expect("found by the trimmed path");
  assert_eq!(found.path, "/service/");
}

#[test]
fn keys_that_split_to_nothing_are_silently_not_registered() {
  let deployer = Deployer::from_sections([
    ("/".to_string(), DeploymentSection::default()),
    ("svc".to_string(), DeploymentSection::default()),
  ])
  .expect("these keys are not errors");
  assert_eq!(deployer.lookup_path("/"), None);
  assert_eq!(deployer.lookup_path("/svc"), None);
}

#[test]
fn an_empty_element_is_the_deployment_specific_error() {
  let mut deployer = Deployer::from_sections([]).expect("empty");
  let error = deployer.deploy(deploy_value("//a")).unwrap_err();
  match error {
    | DeployError::InvalidName(error) => {
      assert_eq!(error.to_string(), "Actor name in deployment [//a] must not be empty");
    },
    | other => panic!("expected an invalid name error, got {other:?}"),
  }
}

#[test]
fn a_double_wildcard_suffix_fails_at_insertion_after_validation() {
  for path in ["/a/***", "/a/a**"] {
    let mut deployer = Deployer::from_sections([]).expect("empty");
    let error = deployer.deploy(deploy_value(path)).unwrap_err();
    assert!(
      matches!(error, DeployError::Index(WildcardIndexError::DoubleWildcardAsSuffix { .. })),
      "path {path}: {error:?}"
    );
  }
}

#[test]
fn a_double_wildcard_in_the_middle_is_an_ordinary_element() {
  let mut deployer = Deployer::from_sections([]).expect("empty");
  deployer.deploy(deploy_value("/a/**/b")).expect("not an error");
  assert_eq!(deployer.lookup_path("/a/x/b"), None);
  assert!(deployer.lookup_path("/a/**/b").is_some());
}

#[test]
fn the_default_key_is_skipped_and_a_later_duplicate_wins() {
  let deployer = Deployer::from_sections([
    (
      "default".to_string(),
      DeploymentSection { dispatcher: DeploySetting::Given("ignored".to_string()), ..DeploymentSection::empty() },
    ),
    (
      "/svc".to_string(),
      DeploymentSection { dispatcher: DeploySetting::Given("first".to_string()), ..DeploymentSection::empty() },
    ),
    (
      "/svc".to_string(),
      DeploymentSection { dispatcher: DeploySetting::Given("second".to_string()), ..DeploymentSection::empty() },
    ),
  ])
  .expect("valid sections");
  assert_eq!(deployer.lookup_path("/default"), None);
  assert_eq!(deployer.lookup_path("/svc").expect("deployed").dispatcher, DeploySetting::Given("second".to_string()));
}

#[test]
fn the_no_router_class_name_is_refused_like_the_original() {
  let section = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::from_setting("org.apache.pekko.routing.NoRouter")),
    ..DeploymentSection::empty()
  };
  assert_eq!(
    section.router,
    DeploySetting::Given(RouterSelection::Custom("org.apache.pekko.routing.NoRouter".to_string()))
  );
  let error = Deployer::from_sections([("/svc".to_string(), section)]).unwrap_err();
  assert!(matches!(error, DeployError::UnsupportedRouter { .. }), "{error:?}");
}

#[test]
fn a_resizer_section_with_a_lower_bound_only_keeps_the_other_defaults() {
  let section = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::RoundRobinPool),
    resizer: DeploySetting::Given(ResizerSection { lower_bound: 2.into(), ..ResizerSection::default() }),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/svc".to_string(), section)]).expect("valid");
  match &deployer.lookup_path("/svc").expect("deployed").router {
    | DeployedRouter::Pool { resizer, .. } => {
      let resizer = resizer.as_ref().expect("the resizer is on");
      assert_eq!(resizer.lower_bound(), 2);
      assert_eq!(resizer.upper_bound(), 10);
    },
    | other => panic!("expected a pool, got {other:?}"),
  }
}

#[test]
fn durations_of_a_section_are_read_as_whole_milliseconds() {
  let tail_chopping = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::TailChoppingPool),
    within: DeploySetting::Given(Duration::from_micros(1_500)),
    tail_chopping_interval: DeploySetting::Given(Duration::from_micros(2_500)),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/svc".to_string(), tail_chopping)]).expect("valid");
  match &deployer.lookup_path("/svc").expect("deployed").router {
    | DeployedRouter::Pool { kind: PoolKind::TailChopping { within, interval }, .. } => {
      assert_eq!(*within, Duration::from_millis(1));
      assert_eq!(*interval, Duration::from_millis(2));
    },
    | other => panic!("expected a tail-chopping pool, got {other:?}"),
  }
  let scatter_gather = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::ScatterGatherGroup),
    routees_paths: DeploySetting::Given(vec!["/a".to_string()]),
    within: DeploySetting::Given(Duration::from_micros(1_999)),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/grp".to_string(), scatter_gather)]).expect("valid");
  match &deployer.lookup_path("/grp").expect("deployed").router {
    | DeployedRouter::Group { kind: GroupKind::ScatterGatherFirstCompleted { within }, .. } => {
      assert_eq!(*within, Duration::from_millis(1));
    },
    | other => panic!("expected a scatter-gather group, got {other:?}"),
  }
}

#[test]
fn a_negative_pressure_threshold_is_held_as_written() {
  let section = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::RoundRobinPool),
    resizer: DeploySetting::Given(ResizerSection {
      pressure_threshold: DeploySetting::Given(-1),
      ..ResizerSection::default()
    }),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/svc".to_string(), section)]).expect("a negative threshold builds");
  match &deployer.lookup_path("/svc").expect("deployed").router {
    | DeployedRouter::Pool { resizer, .. } => {
      assert_eq!(resizer.as_ref().and_then(|r| r.as_default()).expect("the resizer is on").pressure_threshold(), -1);
    },
    | other => panic!("expected a pool, got {other:?}"),
  }
}

#[test]
fn a_negative_count_is_held_as_written() {
  let section = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::RoundRobinPool),
    nr_of_instances: DeploySetting::Given(NumberOfInstances::Value(-1)),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/svc".to_string(), section)]).expect("a negative count builds");
  match &deployer.lookup_path("/svc").expect("deployed").router {
    | DeployedRouter::Pool { nr_of_instances, .. } => assert_eq!(*nr_of_instances, -1),
    | other => panic!("expected a pool, got {other:?}"),
  }
}

fn config_pool(resizer: Option<super::DefaultResizer>) -> Deploy {
  Deploy {
    router: DeployedRouter::Pool {
      kind: PoolKind::Random,
      nr_of_instances: 4,
      resizer: resizer.map(super::DeployedResizer::Default),
      use_pool_dispatcher: true,
      routee_placement: None,
    },
    ..deploy_value("/config")
  }
}

fn stopping() -> SupervisorStrategy {
  SupervisorStrategy::one_for_one(2).with_decider(|_, _| Directive::Stop)
}

// `ConfiguredLocalRoutingSpec.scala:147-151` with the `overrideUnsetConfig` of a
// `Props` pool (`RouterConfig.scala:116-133`).
#[test]
fn a_section_pool_keeps_its_pool_dispatcher_and_takes_the_unset_values_of_the_props_pool() {
  let resizer = super::DefaultResizer::defaults();
  let props = Props::empty().with_router(
    RouterConfig::new(PoolKind::RoundRobin, 12).with_resizer(resizer.clone()).with_supervisor_strategy(stopping()),
  );

  let routed = config_pool(None).routed_props(props).expect("the routers layer");

  let router = routed.router().expect("the section pool is the router");
  assert_eq!(router.pool, PoolKind::Random);
  assert_eq!(router.nr_of_instances, 4);
  assert!(router.use_pool_dispatcher());
  assert_eq!(router.resizer().and_then(|resizer| resizer.downcast_ref::<DefaultResizer>()), Some(&resizer));
  assert!(router.supervisor_strategy().expect("the strategy is taken").equals_as_pekko(&stopping()));
}

#[test]
fn a_section_pool_keeps_its_own_resizer() {
  let own = super::DefaultResizer::new(2, 5, 1, 0.2, 0.3, 0.1, 10).expect("valid");
  let props = Props::empty()
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 12).with_resizer(super::DefaultResizer::defaults()));

  let routed = config_pool(Some(own.clone())).routed_props(props).expect("the routers layer");

  assert_eq!(
    routed.router().expect("routed").resizer().and_then(|resizer| resizer.downcast_ref::<DefaultResizer>()),
    Some(&own)
  );
}

// `FromConfig` is a pool, so the section takes its unset values too (`RouterConfig.scala:305-345`).
#[test]
fn a_section_pool_takes_the_unset_values_of_from_config() {
  let resizer = super::DefaultResizer::defaults();
  let props = Props::empty()
    .with_from_config(FromConfig::default().with_resizer(resizer.clone()).with_supervisor_strategy(stopping()));

  let routed = config_pool(None).routed_props(props).expect("the routers layer");

  let router = routed.router().expect("the section pool is the router");
  assert_eq!(router.resizer().and_then(|resizer| resizer.downcast_ref::<DefaultResizer>()), Some(&resizer));
  assert!(router.supervisor_strategy().expect("the strategy is taken").equals_as_pekko(&stopping()));
}

struct NoRoutee;

impl RoutingLogic for NoRoutee {
  fn select<'a>(&self, _message: &Message, _routees: &'a [Routee]) -> SelectedRoutee<'a> {
    SelectedRoutee::None
  }
}

struct Recorded;

impl CustomRouterConfig for Recorded {
  fn create_router(&self) -> Result<Router, ActorError> {
    Ok(Router::new(Arc::new(NoRoutee), Vec::new()))
  }
}

const MY_ROUTER: &str = "com.example.MyRouter";

/// The `resizer` object the user's router factory is given for `resizer`,
/// and the one the deployment keeps.
fn resizer_seen_by_the_factory(resizer: DeploySetting<ResizerSection>) -> (ResizerSection, ResizerSection) {
  let seen = Arc::new(Mutex::new(None));
  let routers = CustomRouterRegistry::new().with_router(MY_ROUTER, {
    let seen = Arc::clone(&seen);
    move |section: &DeploymentSection| {
      *seen.lock() = section.resizer.given().cloned();
      Arc::new(Recorded) as Arc<dyn CustomRouterConfig>
    }
  });
  let section = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::from_setting(MY_ROUTER)),
    resizer,
    ..DeploymentSection::empty()
  };
  let deployer =
    Deployer::from_sections_with_routers([("/svc".to_string(), section)], &routers).expect("the section is valid");
  let kept = deployer.lookup_path("/svc").expect("deployed").section.resizer.given().cloned().expect("the defaults");
  let seen = seen.lock().take().expect("the factory is called");
  (seen, kept)
}

// `createRouterConfig` hands the router's constructor the deployment with
// `resizer.enabled = on` layered over it when the section as written holds
// `resizer` (`Deployer.scala:288-292, 304-305`), and `parseConfig` keeps the
// deployment without it (`Deployer.scala:275`): a user's router sees the
// resizer enabled for a partial or an explicitly disabled object, and off when
// the section holds none, with the other keys and the kept section unchanged.
#[test]
fn a_users_router_is_given_the_resizer_enabled_when_the_section_holds_it() {
  let (unset, unset_kept) = resizer_seen_by_the_factory(DeploySetting::NotGiven);
  assert_eq!(unset.enabled, DeploySetting::Given(false));
  assert_eq!(unset_kept.enabled, DeploySetting::Given(false));

  let (partial, partial_kept) = resizer_seen_by_the_factory(DeploySetting::Given(ResizerSection {
    lower_bound: DeploySetting::Given(2),
    ..ResizerSection::empty()
  }));
  assert_eq!(partial.enabled, DeploySetting::Given(true));
  assert_eq!((partial.lower_bound, partial.upper_bound), (DeploySetting::Given(2), DeploySetting::Given(10)));
  assert_eq!(partial_kept.enabled, DeploySetting::Given(false), "the deployment keeps the section as filled in");
  assert_eq!(partial_kept.lower_bound, DeploySetting::Given(2));

  let (off, off_kept) = resizer_seen_by_the_factory(DeploySetting::Given(ResizerSection {
    enabled: DeploySetting::Given(false),
    ..ResizerSection::empty()
  }));
  assert_eq!(off.enabled, DeploySetting::Given(true));
  assert_eq!(off_kept.enabled, DeploySetting::Given(false));
}

/// `ActorSystem.scala:397`: `checkValid` refuses a configuration that holds an unresolved value anywhere, so no
/// deployment falls back to the default of a key that waits.
#[test]
fn a_section_that_waits_for_a_substitution_is_refused() {
  let b = || DeploymentValue::Substitution("${b}".to_string());
  let layers = DeploymentValue::DelayedMerge(vec!["5s".into(), b()]);
  for (key, path, value) in [
    ("/svc", "within", b()),
    ("/svc", "resizer", layers),
    ("/svc", "custom", DeploymentValue::List(vec![b()])),
    ("default", "router", b()),
  ] {
    let mut section = DeploymentSection::empty();
    section.settings.insert(path.to_string(), value);
    let error = Deployer::from_sections([(key.to_string(), section)]).unwrap_err();
    assert_eq!(error, DeployError::NotResolved { key: key.to_string(), path: path.to_string() });
    assert_eq!(error.to_string(), format!("[{path}] of [{key}] holds a substitution that is not resolved"));
  }
}

/// A field that is set after the section was read replaces the substitution at its path, so nothing waits for it.
#[test]
fn a_field_set_over_a_substitution_is_deployed() {
  let missing = || DeploymentValue::Substitution("${missing}".to_string());
  let enabled = || ResizerSection { enabled: DeploySetting::Given(true), ..ResizerSection::empty() };
  let mut section = DeploymentSection::empty();
  for path in ["within", "resizer", "routees"] {
    section.settings.insert(path.to_string(), missing());
  }
  section.settings.insert("mailbox.nested".to_string(), missing());
  section.settings.insert("nr-of-instances".to_string(), DeploymentValue::Number("1.5".to_string()));
  section.nr_of_instances = DeploySetting::Given(NumberOfInstances::Value(1));
  section.router = RouterSelection::RoundRobinPool.into();
  section.within = DeploySetting::Given(Duration::from_secs(3));
  section.resizer = DeploySetting::Given(enabled());
  section.routees_paths = DeploySetting::Given(vec!["/user/a".to_string()]);
  section.mailbox = DeploySetting::Given("own".to_string());

  let deployer = Deployer::from_sections([("/svc".to_string(), section.clone())]).expect("no setting waits");
  let deploy = deployer.lookup_path("/svc").expect("the deployment");
  assert_eq!(deploy.section.within, DeploySetting::Given(Duration::from_secs(3)));
  assert_eq!(deploy.mailbox, "own".to_string().into());
  let kept: Vec<_> = deploy.section.settings.keys().map(String::as_str).collect();
  assert_eq!(kept, ["nr-of-instances"], "only what waits is dropped");
  let DeployedRouter::Pool { resizer, .. } = &deploy.router else { panic!("a pool, got {:?}", deploy.router) };
  assert!(resizer.is_some(), "the resizer that was set is enabled");

  let layered =
    DeploymentSection { resizer: DeploySetting::Given(ResizerSection::empty()), ..DeploymentSection::empty() }
      .with_fallback(section);
  assert_eq!(layered.resizer, DeploySetting::Given(enabled()), "the fallback's field counts, not its substitution");
}

/// A field replaces the values at its own path only, and the settings of an executor are kept beside a substitution.
#[test]
fn a_substitution_that_no_field_replaces_is_refused() {
  let resizer =
    DeploySetting::Given(ResizerSection { lower_bound: DeploySetting::Given(2), ..ResizerSection::empty() });
  let executor = DeploySetting::Given(ExecutorSettings::empty());
  for (path, section) in [
    ("resizer.enabled", DeploymentSection { resizer, ..DeploymentSection::empty() }),
    ("pool-dispatcher", DeploymentSection { pool_dispatcher: executor, ..DeploymentSection::empty() }),
  ] {
    let mut waits = DeploymentSection::empty();
    waits.settings.insert(path.to_string(), DeploymentValue::Substitution("${b}".to_string()));
    let error = Deployer::from_sections([("/svc".to_string(), waits.with_fallback(section))]).unwrap_err();
    assert_eq!(error, DeployError::NotResolved { key: "/svc".to_string(), path: path.to_string() });
  }
}
