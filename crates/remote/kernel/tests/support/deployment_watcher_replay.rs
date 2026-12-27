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

//! Replay remote_deployment_watcher_contract.qnt against the system actor and its actual watch table.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  path::Path,
  rc::Rc,
  sync::mpsc::{self, Receiver, Sender},
};

use super::serializing_system::start_system;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props, Terminated,
  },
  message::Message,
};
use fraktor_remote_kernel::kernel::remote_deployment_watcher::{RemoteDeploymentWatcher, WatchRemoteDeployment};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Notice {
  #[default]
  Silent,
  Notified(usize),
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
  watched: BTreeSet<usize>,
  notice: Notice,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
  LoseNotice,
  KeepWatch,
}

struct Inspect;

struct Observed {
  actor: RemoteDeploymentWatcher,
  children: [ActorRef; 2],
  report: Sender<BTreeSet<usize>>,
}

impl Actor for Observed {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Inspect>() {
      let watched =
        self.children.iter().enumerate().filter(|(_, child)| context.is_watching(child)).map(|(i, _)| i + 1).collect();
      self.report.send(watched).unwrap();
      Ok(())
    } else {
      self.actor.receive(context, message)
    }
  }
}

struct System {
  system: ActorSystem,
  monitor: ActorRef,
  children: [ActorRef; 2],
  parents: [ActorRef; 2],
  watches: Receiver<BTreeSet<usize>>,
  notices: Receiver<(usize, ActorRef)>,
}

impl System {
  fn new(fault: Option<Fault>) -> Self {
    let mut system = start_system();
    let children = [system.actor_of(Props::empty()), system.actor_of(Props::empty())];
    let (report, watches) = mpsc::channel();
    let refs = children.clone();
    let monitor = system
      .system_actor_of(
        Props::new(move || Observed {
          actor: RemoteDeploymentWatcher::default(),
          children: refs.clone(),
          report: report.clone(),
        }),
        "remote-deployment-watcher",
      )
      .unwrap();
    let (send, notices) = mpsc::channel();
    let parents = [1, 2].map(|index| {
      let send = send.clone();
      system.function_ref(&format!("parent{index}"), move |_, message| {
        let event = message.downcast_ref::<Terminated>().expect("system notification");
        if fault != Some(Fault::LoseNotice) {
          send.send((index, event.target().clone())).unwrap();
        }
      })
    });
    system.run_until_idle();
    Self { system, monitor, children, parents, watches, notices }
  }

  fn watch(&self, index: usize) {
    self.monitor.tell(
      WatchRemoteDeployment { actor: self.children[index - 1].clone(), supervisor: self.parents[index - 1].clone() },
      self.monitor.no_sender(),
    );
  }

  fn terminate(&mut self, index: usize, registered: bool, fault: Option<Fault>) {
    let child = &self.children[index - 1];
    if !registered {
      // Deliver an unrelated Terminated through death watch without registering a supervisor.
      self.system.watch(&self.monitor, child);
      self.system.run_until_idle();
    }
    self.monitor.send_death_watch_notification(child, true, false);
    self.system.run_until_idle();
    if registered && fault == Some(Fault::KeepWatch) {
      self.watch(index);
    }
  }

  fn view(&mut self) -> View {
    self.monitor.tell(Inspect, self.monitor.no_sender());
    self.system.run_until_idle();
    let watched = self.watches.try_recv().expect("inspected actor context");
    let notice = match self.notices.try_recv() {
      | Ok((index, child)) => {
        assert_eq!(child, self.children[index - 1], "notification went to the wrong supervisor");
        Notice::Notified(index)
      },
      | Err(_) => Notice::Silent,
    };
    assert!(self.notices.try_recv().is_err(), "duplicate supervisor notification");
    View { watched, notice }
  }
}

impl Drop for System {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Debug, Default)]
struct Log {
  step: usize,
  action: String,
  actions: BTreeSet<String>,
  first_registered_stop: Option<(usize, usize, BTreeSet<usize>)>,
  divergence: Option<(View, View)>,
}

#[derive(Debug, Deserialize)]
struct Comparison {
  state: View,
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl PartialEq for Comparison {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (actual, expected) = if self.log.is_some() { (self, other) } else { (other, self) };
    actual.log.as_ref().unwrap().borrow_mut().divergence.get_or_insert((expected.state.clone(), actual.state.clone()));
    false
  }
}

struct Walk {
  host: Option<System>,
  current: View,
  fault: Option<Fault>,
  log: Rc<RefCell<Log>>,
}

impl ReplayDriver for Walk {
  type State = Comparison;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    let action = step.action_taken();
    let pick = |name| usize::deserialize(step.nondet_pick(name).expect("child pick").clone()).unwrap();
    let mut log = self.log.borrow_mut();
    log.step += 1;
    log.actions.insert(action.to_owned());
    action.clone_into(&mut log.action);
    match action {
      | "init" => {
        log.step = 0;
        self.host = Some(System::new(self.fault));
      },
      | "watchRemote" => self.host.as_ref().unwrap().watch(pick("registeredChild")),
      | "terminated" => {
        let index = pick("terminatedChild");
        let watched = &self.current.watched;
        if watched.contains(&index) && log.first_registered_stop.is_none() {
          log.first_registered_stop = Some((log.step, index, watched.clone()));
        }
        self.host.as_mut().unwrap().terminate(index, watched.contains(&index), self.fault);
      },
      | other => panic!("unexpected action {other}"),
    }
    self.current = self.host.as_mut().unwrap().view();
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    Ok(Comparison { state: self.current.clone(), log: Some(self.log.clone()) })
  }
}

impl State<Walk> for Comparison {
  fn from_driver(driver: &Walk) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Walk {
  type State = Comparison;
  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(fault: Option<Fault>) -> (ReplayResult<()>, Rc<RefCell<Log>>) {
  let log = Rc::new(RefCell::new(Log::default()));
  let driver = Walk { host: None, current: View::default(), fault, log: log.clone() };
  let result = match ReplayMode::from_env().unwrap() {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), "remote_deployment_watcher_contract/init", driver)
    },
    | ReplayMode::Live => run_test(
      driver,
      Config {
        test_name: "remote_deployment_watcher".to_owned(),
        gen_config: RunConfig {
          spec: "specs/interface/remote_deployment_watcher_contract.qnt".into(),
          main: None,
          init: Some("init".into()),
          step: Some("step".into()),
          max_samples: Some(8),
          max_steps: Some(12),
          seed: "0x2804".into(),
        },
      },
    ),
  };
  (result, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_deployment_watcher_matches_quint_spec() {
  let (result, log) = replay(None);
  result.unwrap();
  assert_eq!(log.borrow().actions, ["init", "watchRemote", "terminated"].map(str::to_owned).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_deployment_watcher_rejects_each_mutant() {
  for fault in [Fault::LoseNotice, Fault::KeepWatch] {
    let (result, log) = replay(Some(fault));
    let log = log.borrow();
    let (step, index, before) = log.first_registered_stop.clone().expect("supervised termination");
    let mut remaining = before.clone();
    remaining.remove(&index);
    let expected = View { watched: remaining.clone(), notice: Notice::Notified(index) };
    let actual = match fault {
      | Fault::LoseNotice => View { watched: remaining, notice: Notice::Silent },
      | Fault::KeepWatch => View { watched: before, notice: Notice::Notified(index) },
    };
    assert_eq!((log.step, log.action.as_str()), (step, "terminated"), "first failing action {result:?}");
    assert_eq!(log.divergence, Some((expected, actual)), "expected and actual after terminated");
    assert!(result.is_err(), "terminated must reject the divergent watch table or notice at step {step}");
  }
}
