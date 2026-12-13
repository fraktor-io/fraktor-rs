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

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
mod support {
  mod split_mix64;

  pub(super) use split_mix64::SplitMix64;
}

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use support::SplitMix64;

const NAMES: [&str; 4] = ["alpha", "beta", "gamma", "delta"];

#[derive(Clone, Copy, PartialEq, Debug)]
enum Creation {
  Good,
  BadFactory,
  BadStart,
}
struct Child(Creation);
impl Actor for Child {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert_ne!(self.0, Creation::BadStart, "injected pre_start failure");
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Default)]
struct Observations {
  created: Option<ActorRef>,
  children: Vec<Option<ActorRef>>,
}
struct Parent(Arc<Mutex<Observations>>);
struct Query;
impl Actor for Parent {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    if let Some(&(slot, mode)) = msg.downcast_ref::<(usize, Creation)>() {
      let props = Props::new(move || {
        assert_ne!(mode, Creation::BadFactory, "injected factory failure");
        Child(mode)
      });
      self.0.lock().unwrap().created = ctx.actor_of(props, NAMES[slot]).ok();
    } else if msg.is::<Query>() {
      self.0.lock().unwrap().children = NAMES.iter().map(|name| ctx.child(name)).collect();
    };
    Ok(())
  }
}

// ActorRefSpec's initialization failures and child(name) lookup, interleaved under one parent.
#[test]
fn named_children_match_the_live_set_after_every_settlement() {
  for seed in 1..=16 {
    let mut rng = SplitMix64::new(seed);
    let mut system =
      ActorSystem::with_failure_catcher("Children", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
    let obs = Arc::<Mutex<Observations>>::default();
    let sink = obs.clone();
    let parent = system.actor_of(Props::new(move || Parent(sink.clone())));
    let mut live = vec![None; NAMES.len()];
    let mut history = Vec::new();
    for step in 0..96 {
      let slot = rng.below(4) as usize;
      let op = rng.below(4);
      if op == 3 {
        if let Some(child) = live[slot].take() {
          system.stop(&child);
        }
      } else {
        let mode = [Creation::Good, Creation::BadFactory, Creation::BadStart][op as usize];
        parent.tell((slot, mode), system.dead_letters());
        system.run_until_idle();
        let created = obs.lock().unwrap().created.take();
        assert_eq!(created.is_some(), live[slot].is_none(), "seed {seed} step {step}");
        if let Some(child) = created {
          assert!(!history.contains(&child), "reused ref at seed {seed} step {step}");
          history.push(child.clone());
          if mode == Creation::Good {
            live[slot] = Some(child);
          }
        }
      }
      system.run_until_idle();
      parent.tell(Query, system.dead_letters());
      system.run_until_idle();
      assert_eq!(obs.lock().unwrap().children, live, "seed {seed} step {step}");
    }
  }
}
