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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay ClassicActorContextOps against a classic parent and its typed child.

use std::collections::BTreeMap;
use std::sync::mpsc::{self, Sender};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props as ClassicProps, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::classic::ClassicActorContextOps;
use fraktor_actor_typed_kernel::adapter::typed::TypedActorRefOps;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Snapshot {
  stopped: bool,
  watching: bool,
  notices: Vec<String>,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  #[serde(flatten)]
  expected: Snapshot,
}

struct Parent {
  child: Option<ActorRef<()>>,
  notices: Vec<String>,
  observations: Sender<Snapshot>,
}

impl Actor for Parent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.child = Some(ctx.spawn(Behaviors::ignore(), "child", &Props::empty()).unwrap());
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let child = self.child.as_ref().unwrap();
    let target = child.to_classic().unwrap();
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let identity = if terminated.target() == &target { "child" } else { "other" };
      self.notices.push(identity.to_owned());
    } else {
      match message.downcast_ref::<String>().unwrap().as_str() {
        | "watch" => ctx.watch_typed(child),
        | "unwatch" => ctx.unwatch_typed(child),
        | "stop" => ctx.stop_typed(child),
        | "observe" => self
          .observations
          .send(Snapshot {
            stopped: ctx.is_terminated(&target),
            watching: ctx.is_watching(&target),
            notices: self.notices.clone(),
          })
          .unwrap(),
        | unknown => panic!("unknown action {unknown}"),
      }
    }
    Ok(())
  }
}

type Divergence = Box<(String, usize, String, Snapshot, Snapshot)>;

fn replay(json: &str) -> Result<(), Divergence> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).unwrap();
  for (run, frames) in runs {
    let mut spec = FraktorSpec::new("ClassicTypedWatch");
    let (tx, rx) = mpsc::channel();
    let parent = spec.system_mut().actor_of(ClassicProps::new(move || Parent {
      child: None,
      notices: Vec::new(),
      observations: tx.clone(),
    }));
    for (step, Frame { action, expected }) in frames.into_iter().enumerate() {
      if !matches!(action.as_str(), "init" | "drain") {
        parent.tell(action.clone(), parent.no_sender());
      }
      spec.system_mut().run_until_idle();
      parent.tell("observe".to_owned(), parent.no_sender());
      spec.system_mut().run_until_idle();
      let actual = rx.try_recv().expect("parent reports after each action");
      if actual != expected {
        spec.terminate();
        return Err(Box::new((run, step, action, expected, actual)));
      }
    }
    spec.terminate();
  }
  Ok(())
}

#[test]
fn classic_typed_watch_replays_the_runs() {
  replay(include_str!("classic_typed_watch_traces.json")).unwrap();
}

#[test]
fn rejects_wrong_child() {
  let (run, step, action, expected, actual) =
    *replay(include_str!("classic_typed_watch_wrong_child_traces.json")).unwrap_err();
  assert_eq!(run, "watchedTest");
  assert_eq!(step, 2);
  assert_eq!(action, "stop");
  assert_eq!(expected.notices, ["sibling"]);
  assert_eq!(actual.notices, ["child"]);
}

#[test]
fn rejects_late_notice() {
  let (run, step, action, expected, actual) =
    *replay(include_str!("classic_typed_watch_late_notice_traces.json")).unwrap_err();
  assert_eq!(run, "cancelledTest");
  assert_eq!(step, 3);
  assert_eq!(action, "stop");
  assert_eq!(expected.notices, ["child"]);
  assert!(actual.notices.is_empty());
}
