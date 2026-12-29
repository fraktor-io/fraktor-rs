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

//! Unit tests for [`Props`](super::Props).

use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use core::time::Duration;
use fraktor_actor_domain::actor::DeploySetting;

use alloc::{collections::BTreeSet, string::String, vec, vec::Vec};

use crate::kernel::actor::deploy::{
  DefaultResizer, Deploy, DeployError, DeployedResizer, DeployedRouter, Deployer, DeploymentSection, DeploymentValue,
  LocalScope, OptimalSizeExploringResizerSection, ResizerSection, RouterSelection, Scope,
};
use crate::kernel::actor::supervision::{Directive, SupervisorStrategy};
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::routing::router_config::FromConfig;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::sync::Arc;

/// A behaviour that only has to exist, so a recipe can create it.
use crate::kernel::actor::supervision::ActorError;
struct NoOp;

impl Actor for NoOp {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn a_recipe_is_send_and_sync_so_it_can_travel_as_a_message() {
  assert_send_sync::<Props>();
}

#[test]
fn a_recipe_can_be_carried_inside_a_message() {
  let props = Props::new(|| NoOp);

  let message = Message::new(props);

  assert!(message.is::<Props>());
}

#[test]
fn a_recipe_records_the_dispatcher_name_it_is_given() {
  let props = Props::new(|| NoOp).with_dispatcher("pinned-dispatcher");

  assert_eq!(props.dispatcher(), Some("pinned-dispatcher"));
}

#[test]
fn a_recipe_has_no_dispatcher_name_until_one_is_set() {
  let props = Props::new(|| NoOp);

  assert_eq!(props.dispatcher(), None);
}

#[test]
fn an_empty_recipe_records_no_dispatcher_name() {
  let props = Props::empty();

  assert_eq!(props.dispatcher(), None);
}

#[test]
fn an_empty_recipe_can_be_cloned_like_any_other() {
  let props = Props::empty();
  let clone = props.clone();

  assert_eq!(clone.dispatcher(), None);
  assert_eq!(props.dispatcher(), None);
}

#[test]
fn a_context_recipe_is_send_sync_cloneable_and_chainable() {
  let props = Props::with_context(|_context| NoOp).with_dispatcher("pinned-dispatcher");
  let clone = props.clone();

  assert_eq!(clone.dispatcher(), Some("pinned-dispatcher"));
  let message = Message::new(props);
  assert!(message.is::<Props>());
}

// `Props.withDeploy` (`Props.scala:203`) is `d.withFallback(props.deploy)`, whose
// dispatcher and mailbox are those of `d` unless `d` names none
// (`Deployer.scala:115-116`).
#[test]
fn a_deployment_names_the_dispatcher_and_mailbox_it_gives_and_keeps_the_others() {
  let props = Props::new(|| NoOp).with_dispatcher("props-dispatcher").with_mailbox("props-mailbox");

  let given = props
    .clone()
    .with_deploy(&Deploy {
      dispatcher: DeploySetting::Given("deploy-dispatcher".into()),
      mailbox: DeploySetting::Given("deploy-mailbox".into()),
      ..Deploy::default()
    })
    .expect("the routers layer");
  let kept = props.with_deploy(&Deploy::default()).expect("the routers layer");

  assert_eq!((given.dispatcher(), given.mailbox()), (Some("deploy-dispatcher"), Some("deploy-mailbox")));
  assert_eq!((kept.dispatcher(), kept.mailbox()), (Some("props-dispatcher"), Some("props-mailbox")));
}

// `RoundRobinPool.withFallback` is `overrideUnsetConfig` (`RoundRobin.scala:129`,
// `RouterConfig.scala:116-133`): the pool of the deployment replaces the pool of
// the props, and `NoRouter.withFallback` keeps it (`RouterConfig.scala:373`).
#[test]
fn a_deployment_router_replaces_the_router_of_the_recipe_unless_it_names_none() {
  let props = Props::new(|| NoOp).with_router(RouterConfig::new(PoolKind::Random, 3));
  let pool = Deploy {
    router: DeployedRouter::Pool {
      kind: PoolKind::RoundRobin,
      nr_of_instances: 12,
      resizer: None,
      use_pool_dispatcher: false,
      routee_placement: None,
    },
    ..Deploy::default()
  };

  let replaced = props.clone().with_deploy(&pool).expect("the routers layer");
  let kept = props.with_deploy(&Deploy::default()).expect("the routers layer");

  assert_eq!(replaced.router().map(|router| (&router.pool, router.nr_of_instances)), Some((&PoolKind::RoundRobin, 12)));
  assert_eq!(kept.router().map(|router| (&router.pool, router.nr_of_instances)), Some((&PoolKind::Random, 3)));
}

fn within(within: DeploySetting<Duration>) -> Deploy {
  Deploy { section: DeploymentSection { within, ..DeploymentSection::empty() }, ..Deploy::default() }
}

fn stopping() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop)
}

// `Props.deploy` (`Props.scala:123`) reads back what `withDeploy` layered:
// the latest path, the scope unless the latest gives none, and the dispatcher
// and mailbox the accessors report.
#[test]
fn the_deployment_reads_back_what_was_layered() {
  let first = Deploy {
    path: String::from("/first"),
    scope: LocalScope.into(),
    dispatcher: DeploySetting::Given(String::from("d1")),
    ..Deploy::default()
  };
  let second =
    Deploy { path: String::from("/second"), mailbox: DeploySetting::Given(String::from("m2")), ..Deploy::default() };

  let props = Props::new(|| NoOp)
    .with_deploy(&first)
    .expect("the routers layer")
    .with_deploy(&second)
    .expect("the routers layer");
  let deploy = props.deploy();

  assert_eq!(deploy.path, "/second");
  assert_eq!(deploy.scope, LocalScope.into());
  assert_eq!((deploy.dispatcher.given().map(String::as_str), props.dispatcher()), (Some("d1"), Some("d1")));
  assert_eq!((deploy.mailbox.given().map(String::as_str), props.mailbox()), (Some("m2"), Some("m2")));
  assert_eq!(deploy.router, DeployedRouter::NoRouter);
}

// A scope given by a later deployment replaces nothing it does not give
// (`NoScopeGiven.withFallback(other) = other`, `Deployer.scala:214`).
#[test]
fn an_unset_scope_keeps_the_scope_given_before() {
  let local = Props::new(|| NoOp)
    .with_deploy(&Deploy { scope: LocalScope.into(), ..Deploy::default() })
    .expect("the routers layer");

  assert_eq!(local.with_deploy(&Deploy::default()).expect("the routers layer").deploy().scope, LocalScope.into());
  assert_eq!(
    Props::new(|| NoOp).with_deploy(&Deploy::default()).expect("the routers layer").deploy().scope,
    DeploySetting::NotGiven
  );
}

/// A scope of a user that counts the scopes below it, and is unset over none.
#[derive(Clone, Debug, PartialEq)]
struct StackedScope(usize);

impl Scope for StackedScope {
  fn with_fallback(&self, other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
    let below = other?.downcast_ref::<Self>().map_or(1, |Self(below)| below + 1);
    Some(Arc::new(Self(self.0 + below)))
  }

  fn equals(&self, other: &dyn Scope) -> bool {
    other.downcast_ref() == Some(self)
  }

  fn to_message(&self) -> Message {
    Message::new(self.clone())
  }
}

// `scope.withFallback(other.scope)` (`Deployer.scala:114`) asks the given scope, also one of a user, which may
// answer with another scope or with `NoScopeGiven`.
#[test]
fn a_given_scope_decides_what_it_makes_of_the_scope_before() {
  let stacked = |count| DeploySetting::Given(Arc::new(StackedScope(count)) as Arc<dyn Scope>);
  let layered =
    |props: Props, scope| props.with_deploy(&Deploy { scope, ..Deploy::default() }).expect("the routers layer");
  let scope = |props: &Props| props.deploy().scope;

  let over_none = layered(Props::new(|| NoOp), stacked(0));
  assert_eq!(scope(&over_none), DeploySetting::NotGiven);
  let over_local = layered(layered(Props::new(|| NoOp), LocalScope.into()), stacked(0));
  assert_eq!(scope(&over_local), stacked(1));
  let over_itself = layered(over_local, stacked(0));
  assert_eq!(scope(&over_itself), stacked(2));
  assert_ne!(scope(&over_itself), stacked(1));
  assert_ne!(scope(&over_itself), LocalScope.into());
  assert_eq!(scope(&layered(over_itself, LocalScope.into())), LocalScope.into());
}

// The empty name is `NoDispatcherGiven` and `NoMailboxGiven` (`Deployer.scala:29-30`)
// whichever way the deployment is built: given empty, it keeps the props' name.
#[test]
fn an_empty_dispatcher_or_mailbox_name_is_unset() {
  let props = Props::new(|| NoOp).with_dispatcher("props-dispatcher").with_mailbox("props-mailbox");
  let empty = Deploy {
    dispatcher: DeploySetting::Given(String::new()),
    mailbox: DeploySetting::Given(String::new()),
    ..Deploy::default()
  };

  let layered = props.with_deploy(&empty).expect("the routers layer");

  assert_eq!((layered.dispatcher(), layered.mailbox()), (Some("props-dispatcher"), Some("props-mailbox")));
  assert_eq!(
    Props::new(|| NoOp).with_deploy(&empty).expect("the routers layer").deploy().dispatcher,
    DeploySetting::NotGiven
  );
}

#[test]
fn a_recipe_without_a_deployment_reads_back_the_empty_deployment() {
  let props = Props::new(|| NoOp).with_router(RouterConfig::new(PoolKind::Random, 2));

  let deploy = props.deploy();

  assert_eq!(
    deploy,
    Deploy { router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::Random, 2)), ..Deploy::default() }
  );
}

// `config.withFallback` (`Deployer.scala:112`): over props whose configuration
// holds `within = 9s`, a `Deploy` built with an empty configuration keeps 9s,
// one that writes 5s, the default value, gives 5s, and a section the deployer
// read, whose 5s is the default it filled in (`Deployer.scala:271`), gives 5s.
#[test]
fn a_configuration_key_is_taken_from_the_deployment_that_holds_it() {
  let props =
    Props::new(|| NoOp).with_deploy(&within(DeploySetting::Given(Duration::from_secs(9)))).expect("the routers layer");
  let parsed = Deployer::from_sections([(String::from("/svc"), DeploymentSection::empty())])
    .expect("an empty section is valid")
    .lookup_path("/svc")
    .expect("deployed")
    .clone();

  let empty = props.clone().with_deploy(&Deploy::default()).expect("the routers layer");
  let written =
    props.clone().with_deploy(&within(DeploySetting::Given(Duration::from_secs(5)))).expect("the routers layer");
  let filled = props.with_deploy(&parsed).expect("the routers layer");

  assert_eq!(empty.deploy().section.within, DeploySetting::Given(Duration::from_secs(9)));
  assert_eq!(written.deploy().section.within, DeploySetting::Given(Duration::from_secs(5)));
  assert_eq!(filled.deploy().section.within, DeploySetting::Given(Duration::from_secs(5)));
}

// A key held on one side only is kept, and a key both hold is the upper one's;
// a second layering keeps which keys are held.
#[test]
fn a_setting_key_is_taken_from_the_deployment_that_holds_it() {
  let mut lower = DeploymentSection::empty();
  lower.settings.extend([(String::from("a"), "props".into()), (String::from("b"), "props".into())]);
  lower.dispatcher = DeploySetting::Given(String::new());
  let mut upper = DeploymentSection::empty();
  upper.settings.insert(String::from("b"), "deploy".into());
  upper.router = DeploySetting::Given(RouterSelection::RoundRobinPool);

  let props = Props::new(|| NoOp)
    .with_deploy(&Deploy { section: lower, ..Deploy::default() })
    .expect("the routers layer")
    .with_deploy(&Deploy { section: upper, ..Deploy::default() })
    .expect("the routers layer")
    .with_deploy(&Deploy::default())
    .expect("the routers layer");
  let section = props.deploy().section;

  assert_eq!(section.settings.get("a").map(DeploymentValue::as_text), Some(Ok(Some("props"))));
  assert_eq!(section.settings.get("b").map(DeploymentValue::as_text), Some(Ok(Some("deploy"))));
  assert_eq!(section.router, DeploySetting::Given(RouterSelection::RoundRobinPool));
  assert_eq!(section.dispatcher, DeploySetting::Given(String::new()), "an empty value in the config is written");
  assert_eq!(section.within, DeploySetting::NotGiven);
}

// `Props(deploy, clazz, args)` takes the deployment as it is, tags included.
#[test]
fn a_replaced_deployment_leaves_nothing_of_the_old_one() {
  let mut section = DeploymentSection::empty();
  section.settings.insert(String::from("a"), "old".into());
  let old = Props::new(|| NoOp)
    .with_deploy(&Deploy { path: String::from("old"), section, ..Deploy::default() })
    .expect("the routers layer")
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 5))
    .with_dispatcher("old")
    .with_mailbox("old")
    .with_tags([String::from("old")].into());
  let new = Deploy { mailbox: DeploySetting::Given(String::from("new")), ..Deploy::default() }
    .with_tags([String::from("new")].into());

  assert_eq!(old.clone().with_replaced_deploy(&new).deploy(), new);
  assert_eq!(old.with_replaced_deploy(&Deploy::default()).deploy(), Deploy::default());
}

// `Props(deploy, clazz, args)` (`DaemonMsgCreateSerializer.scala:222`) asks no scope for a fallback, while
// `withDeploy` does. A scope that is unset over none is therefore kept by the first and lost by the second.
#[test]
fn a_replaced_deployment_keeps_a_scope_that_is_unset_over_none() {
  let stacked = |count| DeploySetting::Given(Arc::new(StackedScope(count)) as Arc<dyn Scope>);
  let local = Props::new(|| NoOp)
    .with_deploy(&Deploy { scope: LocalScope.into(), ..Deploy::default() })
    .expect("the routers layer");
  let accumulated =
    local.clone().with_deploy(&Deploy { scope: stacked(0), ..Deploy::default() }).expect("the routers layer").deploy();
  assert_eq!(accumulated.scope, stacked(1));

  for recipe in [Props::new(|| NoOp), local] {
    assert_eq!(recipe.with_replaced_deploy(&accumulated).deploy(), accumulated);
  }
  assert_eq!(
    Props::new(|| NoOp).with_deploy(&accumulated).expect("the routers layer").deploy().scope,
    DeploySetting::NotGiven
  );
}

// `config.hasPath("pool-dispatcher")` holds when either configuration has it.
#[test]
fn a_pool_dispatcher_of_either_configuration_is_kept() {
  let with_pool_dispatcher = Deploy {
    section: DeploymentSection { pool_dispatcher_given: true, ..DeploymentSection::empty() },
    ..Deploy::default()
  };

  let lower = Props::new(|| NoOp)
    .with_deploy(&with_pool_dispatcher)
    .expect("the routers layer")
    .with_deploy(&Deploy::default())
    .expect("the routers layer");
  let upper = Props::new(|| NoOp)
    .with_deploy(&Deploy::default())
    .expect("the routers layer")
    .with_deploy(&with_pool_dispatcher)
    .expect("the routers layer");

  assert!(lower.deploy().section.pool_dispatcher_given);
  assert!(upper.deploy().section.pool_dispatcher_given);
  assert!(!Props::new(|| NoOp).deploy().section.pool_dispatcher_given);
}

// A section's negative size survives the strategy the props' pool fills in,
// and creates no routees.
#[test]
fn a_negative_section_size_survives_the_fallback() {
  let props =
    Props::new(|| NoOp).with_router(RouterConfig::new(PoolKind::Random, 3).with_supervisor_strategy(stopping()));
  let negative = Deploy {
    router: DeployedRouter::Pool {
      kind: PoolKind::RoundRobin,
      nr_of_instances: -1,
      resizer: None,
      use_pool_dispatcher: false,
      routee_placement: None,
    },
    ..Deploy::default()
  };

  let layered = props.with_deploy(&negative).expect("the routers layer");
  let router = layered.router().expect("the deployment names a pool");

  assert_eq!((router.nr_of_instances, router.negative_nr_of_instances()), (0, Some(-1)));
  assert!(router.supervisor_strategy().is_some(), "the props' strategy fills the unset one");
  assert_eq!(layered.deploy().router, DeployedRouter::PoolConfig(router.clone()));
}

// `FromConfig`, a group and a user's router keep themselves
// (`RouterConfig.scala:94`); a pool fills from `FromConfig`.
#[test]
fn from_config_given_in_code_replaces_a_pool_and_a_pool_fills_from_it() {
  let from_config = FromConfig::default().with_supervisor_strategy(stopping());
  let pool = Props::new(|| NoOp).with_router(RouterConfig::new(PoolKind::Random, 3));

  let replaced = pool
    .with_deploy(&Deploy { router: DeployedRouter::FromConfig(from_config.clone()), ..Deploy::default() })
    .expect("the routers layer");
  let filled = replaced
    .clone()
    .with_deploy(&Deploy {
      router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 12)),
      ..Deploy::default()
    })
    .expect("the routers layer");

  assert_eq!(replaced.router_from_config(), Some(&from_config));
  let router = filled.router().expect("the pool replaces FromConfig");
  assert_eq!((&router.pool, router.nr_of_instances), (&PoolKind::RoundRobin, 12));
  assert!(router.supervisor_strategy().is_some());
}

#[test]
fn a_balancing_pool_given_in_code_takes_no_resizer() {
  let props = Props::new(|| NoOp).with_router(
    RouterConfig::new(PoolKind::Random, 3)
      .with_resizer(DefaultResizer::defaults())
      .with_supervisor_strategy(stopping()),
  );

  let layered = props
    .with_deploy(&Deploy {
      router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::Balancing, 2)),
      ..Deploy::default()
    })
    .expect("the routers layer");
  let router = layered.router().expect("balancing pool");

  assert!(router.resizer().is_none());
  assert!(router.supervisor_strategy().is_some());
}

// The empty name is `NoDispatcherGiven` and `NoMailboxGiven`, so a deployment
// given it equals one that leaves the name unset.
#[test]
fn an_empty_name_equals_an_unset_one() {
  let empty = Deploy {
    dispatcher: DeploySetting::Given(String::new()),
    mailbox: DeploySetting::Given(String::new()),
    ..Deploy::default()
  };
  let named = Deploy { dispatcher: DeploySetting::Given(String::from("d")), ..Deploy::default() };

  assert_eq!(empty, Deploy::default());
  assert_ne!(named, Deploy::default());
}

fn with_resizer(resizer: ResizerSection) -> Deploy {
  Deploy {
    section: DeploymentSection { resizer: DeploySetting::Given(resizer), ..DeploymentSection::empty() },
    ..Deploy::default()
  }
}

// `config.withFallback` merges the `resizer` objects key by key
// (`Deployer.scala:112`): over props whose resizer writes `upper-bound = 9`, a
// deployment writing `lower-bound = 2` reads 2 and 9, and one that also writes
// the default `upper-bound = 10` reads 2 and 10. Taking the upper object whole
// would read 2 and the default 10 in the first case.
#[test]
fn the_resizer_objects_are_layered_key_by_key() {
  let props = Props::new(|| NoOp)
    .with_deploy(&with_resizer(ResizerSection { upper_bound: DeploySetting::Given(9), ..ResizerSection::empty() }))
    .expect("the routers layer");

  let lower_only = props
    .clone()
    .with_deploy(&with_resizer(ResizerSection { lower_bound: DeploySetting::Given(2), ..ResizerSection::empty() }))
    .expect("the routers layer");
  let both = props
    .with_deploy(&with_resizer(ResizerSection {
      lower_bound: DeploySetting::Given(2),
      upper_bound: DeploySetting::Given(10),
      ..ResizerSection::empty()
    }))
    .expect("the routers layer");

  let bounds = |props: &Props| {
    let section = props.deploy().section;
    let resizer = section.resizer.given().expect("the resizer object is held").clone();
    (resizer.lower_bound, resizer.upper_bound)
  };
  assert_eq!(bounds(&lower_only), (DeploySetting::Given(2), DeploySetting::Given(9)));
  assert_eq!(bounds(&both), (DeploySetting::Given(2), DeploySetting::Given(10)));
}

// A resizer object read back from the configuration does not make the props
// a resizable pool: `withDeploy` layers the configuration, and only the
// deployer creates routers from it (`Deployer.scala:276-291`).
#[test]
fn a_resizer_in_the_configuration_is_not_a_resizer_of_the_router() {
  let props = Props::new(|| NoOp)
    .with_router(RouterConfig::new(PoolKind::Random, 3))
    .with_deploy(&with_resizer(ResizerSection { enabled: DeploySetting::Given(true), ..ResizerSection::empty() }))
    .expect("the routers layer");

  assert!(props.router().expect("the pool is kept").resizer().is_none());
  assert_eq!(
    props.deploy().section.resizer.given().map(|resizer| resizer.enabled.clone()),
    Some(DeploySetting::Given(true))
  );
}

fn exploring(enabled: Option<bool>) -> DeploymentSection {
  let mut section = OptimalSizeExploringResizerSection::empty();
  if let Some(enabled) = enabled {
    section.enabled = DeploySetting::Given(enabled);
  }
  DeploymentSection {
    router: DeploySetting::Given(RouterSelection::RoundRobinPool),
    optimal_size_exploring_resizer: DeploySetting::Given(section),
    ..DeploymentSection::empty()
  }
}

fn deployed_resizer(section: DeploymentSection) -> Result<Option<DeployedResizer>, DeployError> {
  let deployer = Deployer::from_sections([(String::from("/svc"), section)])?;
  match &deployer.lookup_path("/svc").expect("deployed").router {
    | DeployedRouter::Pool { resizer, .. } => Ok(resizer.clone()),
    | other => panic!("a pool section deploys a pool, not {other:?}"),
  }
}

// `Resizer.fromConfig` (`Resizer.scala:80-90`): the optimal-size-exploring
// resizer is enabled only when its `enabled` reads on; an object that leaves it
// unset or writes it off enables nothing, and enabling it beside a `resizer`
// object, which the section as written enables (`Deployer.scala:288-291`), is
// refused.
#[test]
fn the_exploring_resizer_is_enabled_only_by_enabled_on() {
  assert_eq!(deployed_resizer(exploring(None)), Ok(None));
  assert_eq!(deployed_resizer(exploring(Some(false))), Ok(None));
  assert!(matches!(deployed_resizer(exploring(Some(true))), Ok(Some(DeployedResizer::OptimalSizeExploring(_)))));

  let both = DeploymentSection { resizer: DeploySetting::Given(ResizerSection::empty()), ..exploring(Some(true)) };
  assert!(matches!(deployed_resizer(both), Err(DeployError::ResizerInitialization { .. })));
  let written_off = DeploymentSection {
    resizer: DeploySetting::Given(ResizerSection { enabled: DeploySetting::Given(false), ..ResizerSection::empty() }),
    ..exploring(None)
  };
  assert!(matches!(deployed_resizer(written_off), Ok(Some(DeployedResizer::Default(_)))), "written at all enables it");
}

// The `optimal-size-exploring-resizer` objects are layered key by key too
// (`Deployer.scala:112`).
#[test]
fn the_exploring_resizer_objects_are_layered_key_by_key() {
  let exploring = |section: OptimalSizeExploringResizerSection| Deploy {
    section: DeploymentSection {
      optimal_size_exploring_resizer: DeploySetting::Given(section),
      ..DeploymentSection::empty()
    },
    ..Deploy::default()
  };
  let props = Props::new(|| NoOp)
    .with_deploy(&exploring(OptimalSizeExploringResizerSection {
      upper_bound: DeploySetting::Given(9),
      ..OptimalSizeExploringResizerSection::empty()
    }))
    .expect("the routers layer")
    .with_deploy(&exploring(OptimalSizeExploringResizerSection {
      enabled: DeploySetting::Given(true),
      lower_bound: DeploySetting::Given(2),
      ..OptimalSizeExploringResizerSection::empty()
    }))
    .expect("the routers layer");

  let section = props.deploy().section;
  let layered = section.optimal_size_exploring_resizer.given().expect("the object is held");
  assert_eq!(
    (&layered.enabled, &layered.lower_bound, &layered.upper_bound),
    (&DeploySetting::Given(true), &DeploySetting::Given(2), &DeploySetting::Given(9))
  );
}

// `routees.paths` is one list: an empty list written is held and wins over the
// props' paths, and an unset one keeps them.
#[test]
fn an_empty_routees_list_is_written_and_an_unset_one_keeps_the_paths() {
  let paths = |paths: DeploySetting<Vec<String>>| Deploy {
    section: DeploymentSection { routees_paths: paths, ..DeploymentSection::empty() },
    ..Deploy::default()
  };
  let props = Props::new(|| NoOp)
    .with_deploy(&paths(DeploySetting::Given(vec![String::from("/user/a")])))
    .expect("the routers layer");

  let kept = props.clone().with_deploy(&paths(DeploySetting::NotGiven)).expect("the routers layer");
  let emptied = props.with_deploy(&paths(DeploySetting::Given(Vec::new()))).expect("the routers layer");

  assert_eq!(kept.deploy().section.routees_paths, DeploySetting::Given(vec![String::from("/user/a")]));
  assert_eq!(emptied.deploy().section.routees_paths, DeploySetting::Given(Vec::new()));
}

// `tail-chopping-router.interval` is a leaf: a deployment that writes other
// keys keeps it, and one that writes it replaces it.
#[test]
fn the_tail_chopping_interval_survives_other_keys() {
  let props = Props::new(|| NoOp)
    .with_deploy(&Deploy {
      section: DeploymentSection {
        tail_chopping_interval: DeploySetting::Given(Duration::from_millis(30)),
        ..DeploymentSection::empty()
      },
      ..Deploy::default()
    })
    .expect("the routers layer");

  let other_keys = props
    .clone()
    .with_deploy(&Deploy {
      section: DeploymentSection {
        within: DeploySetting::Given(Duration::from_secs(2)),
        router: DeploySetting::Given(RouterSelection::TailChoppingPool),
        ..DeploymentSection::empty()
      },
      ..Deploy::default()
    })
    .expect("the routers layer");
  let replaced = props
    .with_deploy(&Deploy {
      section: DeploymentSection {
        tail_chopping_interval: DeploySetting::Given(Duration::from_millis(50)),
        ..DeploymentSection::empty()
      },
      ..Deploy::default()
    })
    .expect("the routers layer");

  assert_eq!(other_keys.deploy().section.tail_chopping_interval, DeploySetting::Given(Duration::from_millis(30)));
  assert_eq!(other_keys.deploy().section.within, DeploySetting::Given(Duration::from_secs(2)));
  assert_eq!(replaced.deploy().section.tail_chopping_interval, DeploySetting::Given(Duration::from_millis(50)));
}

// A section written over `DeploymentSection::default()` holds the `resizer`
// object as written, so the deployer enables a resizer for its pool, as the
// original does when the section includes `resizer` (`Deployer.scala:288-291`);
// one written over `empty()` does not.
#[test]
fn a_section_written_over_the_defaults_holds_the_resizer() {
  let pool = |base: DeploymentSection| DeploymentSection {
    router: DeploySetting::Given(RouterSelection::RoundRobinPool),
    ..base
  };

  assert!(matches!(deployed_resizer(pool(DeploymentSection::default())), Ok(Some(DeployedResizer::Default(_)))));
  assert_eq!(deployed_resizer(pool(DeploymentSection::empty())), Ok(None));
}

#[test]
fn deploy_tags_round_trip_through_props_and_affect_equality() {
  let tags = BTreeSet::from([String::from("my-tag")]);
  let props = Props::new(|| NoOp).with_tags(tags.clone());

  assert_eq!(props.tags(), &tags);
  assert_eq!(props.deploy().tags, tags);
  assert_ne!(props.deploy(), Deploy::default());
  assert_eq!(props.deploy(), Deploy::default().with_tags(tags.clone()));
  assert_eq!(props.with_dispatcher("other").deploy().tags, tags);
}

#[test]
fn explicit_with_deploy_clears_both_tag_sets() {
  let props = Props::new(|| NoOp).with_tags(BTreeSet::from([String::from("a")]));
  let deploy = Deploy::default().with_tags(BTreeSet::from([String::from("b")]));
  assert!(props.clone().with_deploy(&deploy).expect("the routers layer").deploy().tags.is_empty());
  assert!(props.with_deploy(&Deploy::default()).expect("the routers layer").deploy().tags.is_empty());
  assert!(Props::new(|| NoOp).with_deploy(&deploy).expect("the routers layer").deploy().tags.is_empty());
}

#[test]
fn deployment_lookup_preserves_props_tags() {
  let tags = BTreeSet::from([String::from("a")]);
  let props = Props::new(|| NoOp).with_tags(tags.clone());
  let deploy = Deploy::default().with_tags(BTreeSet::from([String::from("b")]));
  assert_eq!(deploy.applied_props_with_parent(props, None).expect("the routers layer").deploy().tags, tags);
}

#[test]
fn router_lookup_preserves_head_and_routee_tags() {
  let tags = BTreeSet::from([String::from("a")]);
  let props = Props::new(|| NoOp).with_tags(tags.clone()).with_router(RouterConfig::new(PoolKind::Random, 2));
  let deploy = Deploy::default().with_tags(BTreeSet::from([String::from("b")]));
  let routed = deploy.applied_props_with_parent(props, None).expect("the routers layer");
  assert_eq!(routed.for_router_head("head", || NoOp).deploy().tags, tags);
  assert_eq!(routed.without_router().deploy().tags, tags);
}
