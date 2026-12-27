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

//! Delivery tests for `BalancingRoutingLogic` and `BalancingPool` (#1254).

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::{
  management::GetRoutees, management::Routees, BalancingRoutingLogic, Broadcast, Routee, RoutingLogic,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct EchoRef;

impl Actor for EchoRef {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    context.tell(&sender, context.self_ref());
    Ok(())
  }
}

#[test]
fn balancing_routing_logic_selects_head_or_no_routee() {
  let logic = BalancingRoutingLogic::new();
  assert_eq!(logic.select(&Message::new("ping"), &[]), SelectedRoutee::None);

  let mut system = ActorSystem::new("BalancingLogicTest", Arc::new(ChannelBoundary::new()));
  let a1 = system.actor_of(Props::new(|| EchoRef));
  let a2 = system.actor_of(Props::new(|| EchoRef));
  let routees = [Routee::ActorRef(a1.clone()), Routee::ActorRef(a2)];
  assert_eq!(logic.select(&Message::new("ping"), &routees), SelectedRoutee::One(&Routee::ActorRef(a1)));
}

#[test]
fn balancing_pool_creates_routees_and_delivers_messages() {
  let section = DeploymentSection {
    router: RouterSelection::BalancingPool.into(),
    nr_of_instances: NumberOfInstances::Value(2).into(),
    ..DeploymentSection::empty()
  };
  let deployer =
    Deployer::from_sections([(String::from("/bal-from-config"), section)]).expect("valid balancing deployment");
  let mut system = ActorSystem::with_setup(
    "BalancingPoolDeliveryTest",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });

  let pool = system.actor_of(Props::new(|| EchoRef).with_router(RouterConfig::new(PoolKind::Balancing, 3)));
  system.run_until_idle();

  pool.tell(GetRoutees, probe.clone());
  system.run_until_idle();
  let routees = replies.lock().unwrap().pop().expect("GetRoutees reply");
  assert_eq!(routees.downcast_ref::<Routees>().expect("Routees").routees().len(), 3);

  pool.tell("work", probe.clone());
  system.run_until_idle();
  assert!(replies.lock().unwrap().pop().and_then(|msg| msg.downcast_ref::<ActorRef>().cloned()).is_some());

  pool.tell(Broadcast::new("all"), probe.clone());
  system.run_until_idle();
  assert_eq!(replies.lock().unwrap().drain(..).count(), 3);

  let from_cfg = system
    .actor_of_named(Props::new(|| EchoRef).with_from_config(FromConfig::default()), "bal-from-config")
    .expect("bal-from-config");
  system.run_until_idle();

  from_cfg.tell("work", probe);
  system.run_until_idle();
  assert_eq!(replies.lock().unwrap().len(), 1);
}
