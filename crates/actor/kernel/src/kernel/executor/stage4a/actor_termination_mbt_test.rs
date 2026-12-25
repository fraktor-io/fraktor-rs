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

//! Replays runs of `specs/actor_termination.qnt` on an actor tree (#739).
//!
//! The traces come from `tests/actor_termination_traces.json`, written by
//! `scripts/quint_run_fixtures.py`; each state keeps the action that led to
//! it. The tree of the model (`p` below the guardian, `c1` and `c2` below
//! `p`, `g` below `c1`, and `p` watching `c1`) is built in a real system,
//! and the inputs of the model are driven here: `spawn`, `send`, `stop`,
//! `killGuardian`, and `rootIsAFunctionRef` (the root becomes the `/system`
//! guardian, which resumes a child when its decider fails; the action keeps
//! the name the recorded traces hold). The model's run steps (`sysStep`,
//! `runSys`, `runSysWith`, `receive`, `tellRest`, and `unwind`, the catch of
//! a run that threw) are the system's own work. Their arguments script what
//! the actors and the deciders do: each step on the head of an actor's system
//! queue says whether a start succeeds, which directive a parent's decider
//! answers (a failing decider for `DEscalate`), whether a `pre_restart`
//! panics, whether a parent's `handleChildTerminated` hook panics, and
//! whether a received message fails.
//!
//! A run that leaves nothing pending before each input and at the end runs the
//! system until idle after each input. A run that leaves system messages
//! pending before an input (#347, #348) or at the end (#486) is stepped
//! instead: the run of each model actor's mailbox waits aside until the model
//! steps that actor, and every other piece of work (the guardian's, its
//! decisions, the boundary) runs at once. One real run handles every system
//! message waiting for its actor, so such a run steps an actor's queue to the
//! end before it steps another actor. Where the model has nothing pending, the
//! stepped system first runs until idle.
//!
//! The replay compares, before each input and at the end, every actor's phase
//! (whether its parent holds its name, it has ended, it has started, and it
//! has an instance), incarnation, instance count, and `postStop`,
//! `preRestart`, and `postRestart` counts, the names each actor holds for its
//! children, whether the `/user` guardian is down, and how many `Terminated`
//! notices an outside watcher got for each incarnation. For each open actor
//! it also compares the suspend count, the perpetrator of the failure the
//! actor waits on, and whether it failed fatally (#482, #486). A stepped run
//! also compares, after each step, the order of each send that reaches two
//! or more idle children of one parent with the order in which the sends
//! reserve the runs of those children's mailboxes (#1222, #1230).
//!
//! A `postStop` the script makes throw (`runSysPostStopFail`, #1542) panics,
//! and the replay also compares how many did and how many Error events the
//! system published for them.
//!
//! Negative controls: the same runs with `init` in fourteen of the model's
//! broken modes, a run of its own for each of eight more, and a run for each
//! of the model's two bug actions after a run that threw (fraktor before
//! #1150, #1278), must not replay. Each must part from the system at the
//! state, after the action, and in the actors, or the order of the sends,
//! the mode or the bug action changes.

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  string::{String, ToString},
  vec::Vec,
};

use serde::Deserialize;

use super::resuming_supervisor_deciding_with;
use super::run_popped_task;
use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::setup::ActorSystemSetup,
  actor::supervision::{Directive, FailureCause, GuardianSupervisorStrategy, SupervisorStrategy},
  actor::{
    logging::{Error, LogEvent},
    Actor, ActorContext, Kill, Props, Terminated,
  },
  dispatch::calling_thread::{CountedTask, ManualTask},
  event::EventClass,
  executor::{ActorCell, Executor},
  message::Message,
  sync::Arc,
  tests::{ChannelBoundary, UnwindCatcher},
};

use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use alloc::format;
use alloc::vec;
use core::fmt;
use core::mem;
use serde::de::MapAccess;
use serde::de::Visitor;
#[cfg(test)]
use std::sync::Mutex;
const ACTORS: [&str; 4] = ["p", "c1", "c2", "g"];
const ROOT: &str = "root";
const WATCHER: &str = "p";
const WATCHED: &str = "c1";

fn parent_of(name: &str) -> &'static str {
  match name {
    | "p" => ROOT,
    | "c1" | "c2" => "p",
    | "g" => "c1",
    | other => panic!("no actor {other} in the model"),
  }
}

fn children_of(name: &str) -> &'static [&'static str] {
  match name {
    | ROOT => &["p"],
    | "p" => &["c1", "c2"],
    | "c1" => &["g"],
    | _ => &[],
  }
}

#[derive(Debug, Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelActor {
  phase: Tag,
  inc: i64,
  inst: bool,
  instance: i64,
  post_stops: i64,
  restarts: i64,
  pre_restarts: i64,
  children: BTreeSet<String>,
  sys: Vec<Tag>,
  stash: Vec<Tag>,
  suspend: i64,
  failed: String,
  fatal: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelWorld {
  actors: BTreeMap<String, ModelActor>,
  // (name, incarnation, notices), written so by the fixture script.
  notices: Vec<(String, i64, i64)>,
  root_children: BTreeSet<String>,
  guardian_down: bool,
  // The idle children each send to more than one idle child goes to, in its
  // order.
  child_sends: Vec<Vec<String>>,
  // How many `postStop` hooks threw, and how many Error events told so
  // (#1542).
  post_stop_failures: i64,
  post_stop_errors_logged: i64,
}

impl ModelWorld {
  fn has_pending(&self) -> bool {
    self.actors.values().any(|actor| !actor.sys.is_empty())
  }
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  w: ModelWorld,
}

/// Each run's states by the run's name, written by
/// scripts/quint_run_fixtures.py. A mutant's fixture holds only some of the
/// runs.
struct Traces(BTreeMap<String, Vec<Step>>);

impl<'de> Deserialize<'de> for Traces {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    struct Runs;

    impl<'a> Visitor<'a> for Runs {
      type Value = Traces;

      fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a record of runs")
      }

      fn visit_map<A: MapAccess<'a>>(self, mut runs: A) -> Result<Traces, A::Error> {
        let mut traces = BTreeMap::new();
        while let Some((run, steps)) = runs.next_entry::<String, Vec<Step>>()? {
          traces.insert(run, steps);
        }
        Ok(Traces(traces))
      }
    }

    // The ITF decoder reads a record only as a struct.
    deserializer.deserialize_struct("Traces", &[], Runs)
  }
}

fn load(text: &str) -> BTreeMap<String, Vec<Step>> {
  itf::from_str::<Traces>(text).expect("decode the actor termination traces").0
}

/// A directive of the model; `Escalate` is a decider that fails.
#[derive(Clone, Copy, Debug)]
enum Answer {
  Restart,
  Stop,
  Escalate,
  Default,
  Resume,
}

impl Answer {
  fn parse(text: &str) -> Self {
    match text {
      | "DRestart" => Self::Restart,
      | "DStop" => Self::Stop,
      | "DEscalate" => Self::Escalate,
      | "DDefault" => Self::Default,
      | "DResume" => Self::Resume,
      | other => panic!("unknown directive {other}"),
    }
  }

  fn decide(self, child: &ActorRef, failure: &FailureCause) -> Directive {
    match self {
      | Self::Restart => Directive::Restart,
      | Self::Stop => Directive::Stop,
      | Self::Resume => Directive::Resume,
      | Self::Default => SupervisorStrategy::default_decider(child, failure),
      | Self::Escalate => panic!("the decider failed"),
    }
  }
}

/// What one incarnation of an actor did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Counts {
  inst: bool,
  instance: i64,
  post_stops: i64,
  restarts: i64,
  pre_restarts: i64,
}

/// What the run's steps script, and what the actors record.
#[derive(Default)]
struct Script {
  // The outcome of each start (Create, or a retried start) of an actor.
  starts: BTreeMap<&'static str, VecDeque<bool>>,
  // Whether each received message of an actor fails.
  receives: BTreeMap<&'static str, VecDeque<bool>>,
  // Whether each pre_restart of an actor returns, and whether it stops its
  // children without unwatching (as SupervisorSpec case 18 does).
  pre_restarts: BTreeMap<&'static str, VecDeque<(bool, bool)>>,
  // Each `handleChildTerminated` hook of a parent in run order: whether it
  // returns, and the child it spawns again under the same name.
  child_terminations: BTreeMap<&'static str, VecDeque<(bool, Option<&'static str>)>>,
  respawned: Option<(&'static str, ActorRef)>,
  // The answers of each parent's decider, the root's included.
  decisions: BTreeMap<&'static str, VecDeque<Answer>>,
  // The actors whose next `post_stop` throws (the model's
  // `runSysPostStopFail`, #1542), and how many did.
  post_stop_fails: BTreeSet<&'static str>,
  post_stop_failures: i64,
  counts: BTreeMap<&'static str, Counts>,
  // The actors whose incarnation has run `pre_start`.
  started: BTreeSet<&'static str>,
}

type Shared = Arc<Mutex<Script>>;

fn actor_name(name: &str) -> &'static str {
  ACTORS.into_iter().find(|actor| *actor == name).unwrap_or_else(|| panic!("no actor {name} in the model"))
}

/// The quoted name and the other arguments of an action.
fn parse(action: &str) -> (&str, &'static str, Vec<String>) {
  let kind = action.split('(').next().unwrap_or(action);
  let name = action.split('"').nth(1).map(actor_name).unwrap_or(ROOT);
  let args = action
    .split_once(')')
    .and_then(|(head, _)| head.split_once('('))
    .map(|(_, inner)| inner.split(", ").skip(1).map(str::to_string).collect())
    .unwrap_or_default();
  (kind, name, args)
}

impl Script {
  fn push<T>(map: &mut BTreeMap<&'static str, VecDeque<T>>, key: &'static str, value: T) {
    map.entry(key).or_default().push_back(value);
  }

  /// Reads what each run step does from the step and the state before it.
  fn of(steps: &[Step]) -> Self {
    let mut script = Self::default();
    for (before, step) in steps.iter().zip(steps.iter().skip(1)) {
      let (kind, name, args) = parse(&step.action);
      let flag = |index: usize| args.get(index).is_some_and(|arg| arg == "true");
      match kind {
        | "sysStep" | "runSys" | "runSysWith" => {
          let (ok, d, rd) = if kind == "sysStep" {
            (flag(0), Answer::Restart, Answer::Restart)
          } else {
            (flag(0), Answer::parse(&args[1]), Answer::parse(&args[2]))
          };
          let stop_kids = kind != "sysStep" && flag(3);
          let pre_ok = kind != "runSysWith" || flag(4);
          let actor = &before.w.actors[name];
          let kept_aside = step.w.actors[name].stash.len() > actor.stash.len();
          let head = actor.sys.first().map(|message| message.tag.as_str());
          if kept_aside {
            continue;
          }
          let top_level = parent_of(name) == ROOT;
          match head {
            | Some("Create") => {
              Self::push(&mut script.starts, name, ok);
              if !ok && top_level {
                Self::push(&mut script.decisions, ROOT, rd);
              }
            },
            | Some("Recreate") if !actor.inst => Self::push(&mut script.starts, name, ok),
            | Some("Recreate") => Self::push(&mut script.pre_restarts, name, (pre_ok, stop_kids)),
            | Some("ChildTerm") => {
              Self::push(&mut script.child_terminations, name, (pre_ok, None));
              if !pre_ok && top_level {
                Self::push(&mut script.decisions, ROOT, rd);
              }
            },
            | Some("Failed") => {
              Self::push(&mut script.decisions, name, d);
              if matches!(d, Answer::Escalate) && top_level {
                Self::push(&mut script.decisions, ROOT, rd);
              }
            },
            | Some("Terminate" | "SelfStopAfterRestart" | "SupervisorStop" | "Resume" | "Suspend") | None => {},
            | Some(other) => panic!("unexpected sys message: {other}"),
          }
        },
        // The catch of a run that threw tells the parent, or, for a top-level
        // actor, asks the guardian's decider.
        | "unwind" => {
          if parent_of(name) == ROOT {
            Self::push(&mut script.decisions, ROOT, Answer::parse(&args[0]));
          }
        },
        | "runChildTermWithRespawn" => {
          let child = actor_name(args[0].trim_matches('"'));
          Self::push(&mut script.child_terminations, name, (true, Some(child)));
        },
        | "runSysPostStopFail" => {
          script.post_stop_fails.insert(name);
        },
        | "receive" => {
          let fails = flag(0);
          Self::push(&mut script.receives, name, fails);
          if fails && parent_of(name) == ROOT {
            Self::push(&mut script.decisions, ROOT, Answer::parse(&args[1]));
          }
        },
        | "spawn"
        | "send"
        | "stop"
        | "killGuardian"
        | "rootIsAFunctionRef"
        | "tellRest"
        | "assertBugGoesOnRestarting"
        | "unwindBugEndsTheProcess"
        | "init" => {},
        | other if other.starts_with("initWith") => {},
        | other => panic!("unexpected action: {other}"),
      }
    }
    script
  }

  fn counts(&mut self, name: &'static str) -> &mut Counts {
    self.counts.entry(name).or_default()
  }
}

/// What a `post_stop` that the script makes throw panics with.
const POST_STOP_FAILURE: &str = "the post_stop failed";

/// One actor of the model, which does what the script says.
struct Node {
  name: &'static str,
  shared: Shared,
}

impl Actor for Node {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let ok = {
      let mut script = self.shared.lock().unwrap();
      let ok = script.starts.get_mut(self.name).and_then(VecDeque::pop_front).unwrap_or(true);
      script.started.insert(self.name);
      let counts = script.counts(self.name);
      counts.inst = ok;
      counts.instance += i64::from(ok);
      ok
    };
    assert!(ok, "the start failed");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let fails = self.shared.lock().unwrap().receives.get_mut(self.name).and_then(VecDeque::pop_front).unwrap_or(false);
    assert!(!fails, "the receive failed");
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let (returns, stop_kids) = {
      let mut script = self.shared.lock().unwrap();
      let (returns, stop_kids) =
        script.pre_restarts.get_mut(self.name).and_then(VecDeque::pop_front).unwrap_or((true, false));
      let counts = script.counts(self.name);
      counts.pre_restarts += 1;
      counts.inst = false;
      (returns, stop_kids)
    };
    if stop_kids {
      for child in context.children() {
        context.stop(&child);
      }
    }
    assert!(returns, "the pre_restart failed");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let mut script = self.shared.lock().unwrap();
    let counts = script.counts(self.name);
    counts.inst = true;
    counts.instance += 1;
    counts.restarts += 1;
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let throws = {
      let mut script = self.shared.lock().unwrap();
      let counts = script.counts(self.name);
      counts.inst = false;
      counts.post_stops += 1;
      let throws = script.post_stop_fails.remove(self.name);
      script.post_stop_failures += i64::from(throws);
      throws
    };
    assert!(!throws, "{POST_STOP_FAILURE}");
    Ok(())
  }

  // Pekko's handleFailure asks the parent's own supervisorStrategy. Under a
  // top-level parent, the decider given at the spawn answers only a failed
  // start or an escalation, so the script reaches a child's failed receive
  // only through this strategy.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    strategy(&self.shared, self.name)
  }
}

fn node_props(shared: &Shared, name: &'static str) -> Props {
  let shared = shared.clone();
  Props::new(move || Node { name, shared: shared.clone() })
}

/// A strategy whose decider gives the answers the script holds for `parent`.
fn strategy(shared: &Shared, parent: &'static str) -> SupervisorStrategy {
  let deciding = shared.clone();
  let hooking = shared.clone();
  SupervisorStrategy::one_for_one(10)
    .with_decider(move |child: &ActorRef, failure| {
      let answer = deciding.lock().unwrap().decisions.get_mut(parent).and_then(VecDeque::pop_front);
      answer.unwrap_or(Answer::Default).decide(child, failure)
    })
    .with_child_terminated(move |context, child, _| {
      let (returns, respawn) = hooking
        .lock()
        .unwrap()
        .child_terminations
        .get_mut(parent)
        .and_then(VecDeque::pop_front)
        .unwrap_or((true, None));
      assert!(returns, "the handleChildTerminated hook failed");
      if let Some(name) = respawn {
        assert_eq!(child.path().name(), name);
        if let Ok(replacement) = context.actor_of(node_props(&hooking, name), child.path().name()) {
          assert_eq!(replacement.path(), child.path());
          assert_ne!(replacement.uid(), child.uid());
          assert_eq!(context.child(name).as_ref(), Some(&replacement));
          hooking.lock().unwrap().respawned = Some((name, replacement));
        }
      }
    })
}

/// The failure an open actor holds: its suspend count, the perpetrator of
/// the failure it waits on (the name, or empty), and whether it failed
/// fatally.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Fault {
  suspend: i64,
  failed: String,
  fatal: bool,
}

fn is_open(phase: &str) -> bool {
  matches!(phase, "Unborn" | "Alive" | "StartFailed")
}

/// What the replay compares of one actor: its phase, incarnation, counts, the
/// names it holds for its children, and, while it is open, its failure.
type ActorView = (String, i64, Counts, BTreeSet<String>, Option<Fault>);

/// What the replay compares.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  actors: BTreeMap<String, ActorView>,
  root_children: BTreeSet<String>,
  guardian_down: bool,
  notices: BTreeMap<(String, i64), i64>,
  /// (the `postStop` hooks that threw, the Error events that told so).
  post_stop_failures: (i64, i64),
}

impl Observed {
  fn of_model(world: &ModelWorld) -> Self {
    Self {
      actors: world
        .actors
        .iter()
        .map(|(name, actor)| {
          let counts = Counts {
            inst: actor.inst,
            instance: actor.instance,
            post_stops: actor.post_stops,
            restarts: actor.restarts,
            pre_restarts: actor.pre_restarts,
          };
          let fault = is_open(&actor.phase.tag).then(|| Fault {
            suspend: actor.suspend,
            failed: actor.failed.clone(),
            fatal: actor.fatal,
          });
          (name.clone(), (actor.phase.tag.clone(), actor.inc, counts, actor.children.clone(), fault))
        })
        .collect(),
      root_children: world.root_children.clone(),
      guardian_down: world.guardian_down,
      notices: world.notices.iter().map(|(name, inc, count)| ((name.clone(), *inc), *count)).collect(),
      post_stop_failures: (world.post_stop_failures, world.post_stop_errors_logged),
    }
  }

  /// The actors, and the other parts, that differ from `other`.
  fn differing(&self, other: &Self) -> Vec<String> {
    let mut parts: Vec<String> = self
      .actors
      .iter()
      .filter(|(name, value)| other.actors.get(*name) != Some(*value))
      .map(|(name, _)| name.clone())
      .collect();
    for (part, differs) in [
      ("rootChildren", self.root_children != other.root_children),
      ("guardianDown", self.guardian_down != other.guardian_down),
      ("notices", self.notices != other.notices),
      ("postStopFailures", self.post_stop_failures != other.post_stop_failures),
    ] {
      if differs {
        parts.push(part.to_string());
      }
    }
    parts
  }
}

/// How the system goes from one input to the next.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pace {
  /// Runs until idle after each input.
  Idle,
  /// Runs a model actor's mailbox only when the model steps that actor.
  Stepped,
  /// Steps the same mailboxes but compares every state without draining pending work.
  EveryStep,
}

struct World {
  system: ActorSystem,
  // Keeps the outside watcher running while the system's actors end.
  _outside: ActorSystem,
  recorder: ActorRef,
  shared: Shared,
  user: ActorRef,
  root: Option<ActorRef>,
  refs: BTreeMap<&'static str, ActorRef>,
  incs: BTreeMap<&'static str, i64>,
  // Every actor the replay spawned, with the incarnation it was: a name
  // spawned again keeps the notices of its earlier incarnation apart (#1542).
  spawned: Vec<(&'static str, i64, ActorRef)>,
  notices: Arc<Mutex<Vec<ActorRef>>>,
  // The Error events that told of a `post_stop` that threw.
  post_stop_errors: Arc<Mutex<i64>>,
  pace: Pace,
  // The runs of the model actors' mailboxes, kept aside under `Stepped`.
  held: Vec<(&'static str, CountedTask<ActorCell>)>,
  // Whose run each run kept aside was, in the order the runs were reserved.
  reserved: Vec<&'static str>,
}

impl World {
  fn new(run: &str, shared: Shared, pace: Pace) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new({
      let shared = shared.clone();
      move || strategy(&shared, ROOT)
    }));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      run,
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let user_path: ActorPath = system.dead_letters().path().parent().with_child("user");
    let user = system.resolve_actor_ref(&user_path);
    let mut outside = ActorSystem::with_failure_catcher(
      &format!("{run}Outside"),
      Arc::new(ChannelBoundary::new()),
      Arc::new(UnwindCatcher),
    );
    let notices = Arc::new(Mutex::new(Vec::new()));
    let recorder = outside.function_ref("recorder", {
      let notices = notices.clone();
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          notices.lock().unwrap().push(terminated.target().clone());
        }
      }
    });
    system.watch(&recorder, &user);
    let post_stop_errors = Arc::new(Mutex::new(0));
    let errors = system.function_ref("postStopErrors", {
      let post_stop_errors = post_stop_errors.clone();
      move |_: Option<&ActorRef>, message: Message| {
        if message
          .downcast_ref::<Error>()
          .is_some_and(|error| LogEvent::message(error).is_some_and(|text| text.contains(POST_STOP_FAILURE)))
        {
          *post_stop_errors.lock().unwrap() += 1;
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(errors), EventClass::of::<Error>()));
    system.run_until_idle();
    Self {
      system,
      _outside: outside,
      recorder,
      shared,
      user,
      root: None,
      refs: BTreeMap::new(),
      incs: BTreeMap::new(),
      spawned: Vec::new(),
      notices,
      post_stop_errors,
      pace,
      held: Vec::new(),
      reserved: Vec::new(),
    }
  }

  fn root(&self) -> &ActorRef {
    self.root.as_ref().unwrap_or(&self.user)
  }

  fn spawn(&mut self, name: &'static str) {
    let props = node_props(&self.shared, name);
    let parent = parent_of(name);
    let spawned = if parent == ROOT && self.root.is_none() {
      self.system.actor_of_named(props, name).ok()
    } else {
      let parent_ref = if parent == ROOT { self.root().clone() } else { self.refs[parent].clone() };
      self.system.downgrade().try_spawn_child(&parent_ref, props, Some(name), strategy(&self.shared, parent)).ok()
    };
    if let Some(actor) = spawned {
      self.record_spawn(name, actor);
    }
  }

  fn record_spawn(&mut self, name: &'static str, actor: ActorRef) {
    let mut script = self.shared.lock().unwrap();
    script.counts.insert(name, Counts::default());
    script.started.remove(name);
    drop(script);
    *self.incs.entry(name).or_default() += 1;
    self.spawned.push((name, self.incs[name], actor.clone()));
    self.system.watch(&self.recorder, &actor);
    // p watches c1 in the model.
    if name == WATCHED {
      let watcher = self.refs[WATCHER].clone();
      self.system.watch(&watcher, &actor);
    }
    self.refs.insert(name, actor);
  }

  /// Runs every piece of work but the runs of the model actors' mailboxes,
  /// which it keeps aside.
  fn settle(&mut self) {
    let refs = &self.refs;
    let held = &mut self.held;
    let reserved = &mut self.reserved;
    Executor::lend(self.system.executor_for_test(), |executor| {
      let mailboxes: Vec<_> =
        refs.iter().filter_map(|(name, actor)| executor.mailbox_of(actor).map(|mailbox| (*name, mailbox))).collect();
      loop {
        let polled = executor.take_one_from_boundary();
        let Some((task, turn)) = ManualExecutor::pop(&executor.manual) else {
          if polled {
            continue;
          }
          return;
        };
        let owner = match &*task {
          | ManualTask::Run(run) => mailboxes.iter().find(|(_, mailbox)| run.is_for(mailbox)).map(|(name, _)| *name),
          | _ => None,
        };
        match owner {
          | Some(name) => {
            reserved.push(name);
            held.push((name, task));
          },
          | None => {
            run_popped_task(executor, (task, turn));
          },
        }
      }
    });
  }

  /// Runs the mailbox of `name`, if it has work, and then the rest but the
  /// model actors' runs.
  fn step(&mut self, name: &str) {
    let (mine, others) = mem::take(&mut self.held).into_iter().partition::<Vec<_>, _>(|(owner, _)| *owner == name);
    self.held = others;
    Executor::lend(self.system.executor_for_test(), |executor| {
      for (_, task) in mine {
        run_popped_task(executor, (task, None));
      }
    });
    let respawned = self.shared.lock().unwrap().respawned.take();
    if let Some((child, actor)) = respawned {
      self.record_spawn(child, actor);
    }
    self.settle();
  }

  /// A spawn from outside tells the parent in a `Supervise`, and the parent's
  /// run starts the child's `Create`; the model's spawn makes that `Create`
  /// wait at once. Under `Stepped`, a parent with nothing else waiting in the
  /// model runs now, so that the child's start waits for the child's own step.
  fn supervise(&mut self, child: &str, before: &ModelWorld) {
    let parent = parent_of(child);
    if self.pace != Pace::Idle && parent != ROOT && before.actors[parent].sys.is_empty() {
      self.step(parent);
    }
  }

  /// Puts the runs kept aside back.
  fn release(&mut self) {
    let held = mem::take(&mut self.held);
    if held.is_empty() {
      return;
    }
    Executor::lend(self.system.executor_for_test(), |executor| {
      for (_, task) in held {
        executor.manual.submit(task.into_parts().1);
      }
    });
  }

  /// Puts the runs kept aside back and runs the system until idle.
  fn run_until_idle(&mut self) {
    self.release();
    self.system.run_until_idle();
  }

  /// Drives one input of the model, or, under `Stepped`, the run of the
  /// actor a step names. Returns false for a step the system takes by
  /// itself.
  fn drive(&mut self, action: &str) -> bool {
    let (kind, name, _) = parse(action);
    match kind {
      | "spawn" => self.spawn(name),
      | "send" => {
        let target = self.refs[name].clone();
        target.tell("message", self.system.dead_letters());
      },
      | "stop" => {
        let target = self.refs[name].clone();
        self.system.stop(&target);
      },
      | "killGuardian" => {
        let user_path = self.user.path();
        self.system.actor_selection(&user_path).tell(Kill, self.system.dead_letters());
      },
      | "rootIsAFunctionRef" => {
        let decides = strategy(&self.shared, ROOT);
        self.root = Some(resuming_supervisor_deciding_with(self.system.executor_for_test(), decides));
      },
      | "sysStep" | "runSys" | "runSysWith" | "runSysPostStopFail" | "runChildTermWithRespawn" | "receive" => {
        if self.pace != Pace::Idle {
          self.step(name);
        }
        return false;
      },
      // The system tells the parent and the watchers in one run.
      | "tellRest" => return false,
      // The run that threw unwinds in the same run (the model's unwind, or
      // the bug actions of fraktor before #1150).
      | "unwind" | "assertBugGoesOnRestarting" | "unwindBugEndsTheProcess" => return false,
      | _ if kind.starts_with("initWith") => return false,
      | other => panic!("unknown actor termination action {other}"),
    }
    match self.pace {
      | Pace::Idle => self.system.run_until_idle(),
      | Pace::Stepped | Pace::EveryStep => self.settle(),
    }
    true
  }

  fn fault(&self, actor: &ActorRef) -> Option<Fault> {
    let mailbox = self.system.executor_for_test().mailbox_of(actor)?;
    let suspend = i64::try_from(mailbox.suspend_count()).expect("a suspend count fits in i64");
    mailbox.with_cell(|cell| Fault {
      suspend,
      failed: cell.perpetrator().map(|perpetrator| perpetrator.path().name().to_string()).unwrap_or_default(),
      fatal: cell.is_failed_fatally(),
    })
  }

  fn holds(&self, parent: &ActorRef, child: &str) -> bool {
    self.system.executor_for_test().child_of(parent, child).is_some()
  }

  fn observe(&self) -> Observed {
    let (counts, started) = {
      let script = self.shared.lock().unwrap();
      (script.counts.clone(), script.started.clone())
    };
    let held_by = |name: &str| -> BTreeSet<String> {
      let parent = if name == ROOT { Some(self.root()) } else { self.refs.get(name) };
      parent.map_or_else(BTreeSet::new, |parent| {
        children_of(name).iter().filter(|child| self.holds(parent, child)).map(|child| child.to_string()).collect()
      })
    };
    let actors = ACTORS
      .into_iter()
      .map(|name| {
        let held = held_by(parent_of(name)).contains(name);
        let actor = self.refs.get(name);
        let ended = actor.is_some_and(|actor| self.system.is_actor_terminated(actor));
        let mine = counts.get(name).cloned().unwrap_or_default();
        let phase = if !held {
          "Free"
        } else if ended {
          "Closed"
        } else if mine.inst {
          "Alive"
        } else if started.contains(name) {
          "StartFailed"
        } else {
          "Unborn"
        };
        let children = if held && !ended { held_by(name) } else { BTreeSet::new() };
        let inc = self.incs.get(name).copied().unwrap_or(0);
        let fault = actor.filter(|_| is_open(phase)).and_then(|actor| self.fault(actor));
        (name.to_string(), (phase.to_string(), inc, mine, children, fault))
      })
      .collect();
    let mut notices = BTreeMap::new();
    for target in self.notices.lock().unwrap().iter() {
      let spawned = self.spawned.iter().find(|(_, _, actor)| actor == target);
      if let Some((name, inc, _)) = spawned {
        *notices.entry((name.to_string(), *inc)).or_insert(0) += 1;
      }
    }
    Observed {
      actors,
      root_children: held_by(ROOT),
      // The handle of `/user` reports itself ended, so the outside watcher's
      // notice tells whether the guardian has gone down.
      guardian_down: self.root.is_none()
        && self.notices.lock().unwrap().iter().any(|target| target.path() == self.user.path()),
      notices,
      post_stop_failures: (self.shared.lock().unwrap().post_stop_failures, *self.post_stop_errors.lock().unwrap()),
    }
  }
}

// A run kept aside would leave the system's end waiting for an actor that
// never runs again.
impl Drop for World {
  fn drop(&mut self) {
    self.release();
  }
}

fn is_input(action: &str) -> bool {
  ["spawn(", "send(", "stop(", "killGuardian", "rootIsAFunctionRef"].iter().any(|input| action.starts_with(input))
}

/// Where a replay parts from the model: the index of the state, the action that
/// led to it, the actors and the other parts that differ there, and both
/// observations.
#[derive(Debug)]
struct Divergence {
  index: usize,
  action: String,
  parts: Vec<String>,
  detail: String,
  // The model's and the system's observations, when the states differ.
  states: Option<Box<(Observed, Observed)>>,
}

/// The sends of `step` to two or more children whose order the system did not
/// keep: each must reserve the runs of those children in its order during the
/// step, so a child whose run was already reserved fails the check too.
fn misordered_child_sends(before: &[Vec<String>], step: &Step, reserved: &[&'static str]) -> Vec<String> {
  step.w.child_sends[before.len()..]
    .iter()
    .filter(|order| {
      let seen: Vec<&str> =
        reserved.iter().copied().filter(|name| order.iter().any(|child| child.as_str() == *name)).collect();
      seen != order.iter().map(String::as_str).collect::<Vec<_>>()
    })
    .map(|order| order.join(","))
    .collect()
}

/// Replays one run and returns the first point where the system and the model
/// differ.
fn replay(run: &str, steps: &[Step]) -> Result<(), Divergence> {
  let pending_at_a_check = steps
    .windows(2)
    .any(|pair| is_input(&pair[1].action) && (pair[0].w.has_pending() || pair[0].action.starts_with("send(")));
  let scripted_hook = steps.iter().any(|step| step.action.starts_with("runChildTermWithRespawn("));
  let pace = if scripted_hook || pending_at_a_check || steps.last().is_some_and(|step| step.w.has_pending()) {
    Pace::Stepped
  } else {
    Pace::Idle
  };
  replay_with_pace(run, steps, pace)
}

fn replay_with_pace(run: &str, steps: &[Step], pace: Pace) -> Result<(), Divergence> {
  assert!(
    pace != Pace::Idle || steps.last().is_none_or(|step| step.w.child_sends.is_empty()),
    "{run}: only a stepped run shows the order of the sends to the children"
  );
  let shared: Shared = Arc::new(Mutex::new(Script::of(steps)));
  let mut world = World::new(run, shared, pace);
  for (index, step) in steps.iter().enumerate() {
    let reserved_before = world.reserved.len();
    let driven = world.drive(&step.action);
    assert_eq!(driven, is_input(&step.action), "{run}: {} is an input exactly when it is driven", step.action);
    if let (Some(before), ("spawn", name, _)) = (index.checked_sub(1).map(|at| &steps[at].w), parse(&step.action)) {
      world.supervise(name, before);
    }
    let sent_before = index.checked_sub(1).map_or(&[][..], |at| steps[at].w.child_sends.as_slice());
    let misordered = misordered_child_sends(sent_before, step, &world.reserved[reserved_before..]);
    if !misordered.is_empty() {
      return Err(Divergence {
        index,
        action: step.action.clone(),
        parts: vec!["childSends".to_string()],
        states: None,
        detail: format!(
          "{run}, state {index} after {}: the model sends to {misordered:?}, the system reserves {:?}",
          step.action,
          &world.reserved[reserved_before..]
        ),
      });
    }
    let hook_step = step.action.starts_with("runChildTermWithRespawn(");
    if pace != Pace::EveryStep
      && !hook_step
      && steps
        .get(index + 1)
        .is_some_and(|next| !is_input(&next.action) && !next.action.starts_with("runChildTermWithRespawn("))
    {
      continue;
    }
    if !hook_step && pace == Pace::Stepped && !step.w.has_pending() && !step.action.starts_with("send(") {
      world.run_until_idle();
    }
    let expected = Observed::of_model(&step.w);
    let observed = world.observe();
    if observed != expected {
      return Err(Divergence {
        index,
        action: step.action.clone(),
        parts: expected.differing(&observed),
        detail: format!("{run}, state {index} after {}: model {expected:?}, system {observed:?}", step.action),
        states: Some(Box::new((expected, observed))),
      });
    }
  }
  Ok(())
}

const REPLAYED: [&str; 27] = [
  "aWatchingParentLearnsOfItsChildFirstTest",
  "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",
  "aParentsRestartRecreatesTheChildrenItKeepsTest",
  "aResumeAnswersThePerpetratorsFailureTest",
  "aKilledGuardianStopsEveryActorTest",
  "aFailingGuardianDeciderStopsTheGuardianTest",
  "noTopLevelActorStartsUnderADownGuardianTest",
  "aPanickingPreRestartStillRestartsTest",
  "aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest",
  "aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",
  "aChildStoppedFromOutsideIsNotWaitedForTest",
  "aChildStoppedByADecisionIsWaitedForTest",
  "aFailedStartStoppedFromOutsideIsCreatedAgainTest",
  "aStuckParentStoppedAgainEndsTest",
  "aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest",
  "enteringTerminationSetsFailedSelfAndOverwritesPriorFailedRefTest",
  "aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest",
  "aResumeAnswersOnlyTheFailedChildTest",
  "childSuspendAndRecreateGoByNameTest",
  "childTerminateGoesByNameTest",
  "childTerminateOfARetriedStartGoesByNameTest",
  "threeLevelMiddleKillRestartsChildChainTest",
  "recreateSameNameChildInHandleChildTerminatedTest",
  "respawnSameNameDuringChildTerminatedTest",
  "respawnRefusedWhileTheParentTerminatesTest",
  "postStopFailureLogsErrorAndCompletesTerminateTest",
  "noSystemMessageLostOnDeciderFailureTest",
];

#[test]
fn actor_termination_runs_replay_on_the_system() {
  let runs = load(include_str!("../../../../../bundle/tests/actor_termination_traces.json"));
  assert_eq!(runs.keys().map(String::as_str).collect::<BTreeSet<_>>(), REPLAYED.into_iter().collect::<BTreeSet<_>>());
  let differences: Vec<String> =
    runs.iter().filter_map(|(run, steps)| replay(run, steps).err()).map(|divergence| divergence.detail).collect();
  assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// A broken mode, its fixture, and, for each of its runs, the state where
/// the system parts from it, the action that led there, and what differs there.
type Rejection = (&'static str, &'static str, &'static [(&'static str, usize, &'static str, &'static [&'static str])]);

const REJECTIONS: [Rejection; 24] = [
  (
    "NotifyBeforePostStop",
    include_str!("../../../../../bundle/tests/actor_termination_notify_before_post_stop_traces.json"),
    &[
      ("aWatchingParentLearnsOfItsChildFirstTest", 9, "receive(\"p\", false, DRestart)", &["notices"]),
      ("aFailingGuardianDeciderStopsTheGuardianTest", 6, "tellRest(\"p\")", &["notices"]),
    ],
  ),
  (
    "NotifyTwice",
    include_str!("../../../../../bundle/tests/actor_termination_notify_twice_traces.json"),
    &[
      ("aWatchingParentLearnsOfItsChildFirstTest", 9, "receive(\"p\", false, DRestart)", &["notices"]),
      ("aKilledGuardianStopsEveryActorTest", 10, "tellRest(\"p\")", &["notices"]),
      ("aFailingGuardianDeciderStopsTheGuardianTest", 6, "tellRest(\"p\")", &["notices"]),
    ],
  ),
  (
    "IgnoreUndecidedRecreate",
    include_str!("../../../../../bundle/tests/actor_termination_ignore_undecided_recreate_traces.json"),
    &[("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest", 7, "sysStep(\"c1\", true)", &["c1"])],
  ),
  (
    "NoSurvivorRecreate",
    include_str!("../../../../../bundle/tests/actor_termination_no_survivor_recreate_traces.json"),
    &[
      ("aParentsRestartRecreatesTheChildrenItKeepsTest", 9, "sysStep(\"c1\", true)", &["c1"]),
      ("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest", 7, "sysStep(\"c1\", true)", &["c1"]),
      ("threeLevelMiddleKillRestartsChildChainTest", 12, "sysStep(\"g\", true)", &["g"]),
    ],
  ),
  (
    "GuardianKeepsSpawning",
    include_str!("../../../../../bundle/tests/actor_termination_guardian_keeps_spawning_traces.json"),
    &[("noTopLevelActorStartsUnderADownGuardianTest", 6, "spawn(\"p\")", &["p", "rootChildren"])],
  ),
  (
    "GuardianIgnoresFailure",
    include_str!("../../../../../bundle/tests/actor_termination_guardian_ignores_failure_traces.json"),
    &[("aFailingGuardianDeciderStopsTheGuardianTest", 6, "tellRest(\"p\")", &["p", "rootChildren", "notices"])],
  ),
  (
    "PreRestartPanicAborts",
    include_str!("../../../../../bundle/tests/actor_termination_pre_restart_panic_aborts_traces.json"),
    &[(
      "aPanickingPreRestartStillRestartsTest",
      5,
      "runSysWith(\"p\", true, DRestart, DRestart, false, false)",
      &["p"],
    )],
  ),
  (
    "PreRestartPanicFatal",
    include_str!("../../../../../bundle/tests/actor_termination_pre_restart_panic_fatal_traces.json"),
    &[(
      "aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",
      5,
      "runSysWith(\"p\", true, DRestart, DRestart, false, false)",
      &["p"],
    )],
  ),
  (
    "UntoldEscalation",
    include_str!("../../../../../bundle/tests/actor_termination_untold_escalation_traces.json"),
    &[
      (
        "untoldEscalationLeavesTheParentSuspendedTest",
        10,
        "runSys(\"p\", true, DEscalate, DRestart, false)",
        &["c1", "g", "p"],
      ),
      ("noSystemMessageLostOnDeciderFailureTest", 8, "runSys(\"p\", true, DEscalate, DRestart, false)", &["c1", "p"]),
    ],
  ),
  (
    "StashWhileTerminating",
    include_str!("../../../../../bundle/tests/actor_termination_stash_while_terminating_traces.json"),
    &[("aFailedStartStoppedFromOutsideIsCreatedAgainTest", 14, "sysStep(\"c1\", true)", &["c1"])],
  ),
  (
    "MarkAnyStop",
    include_str!("../../../../../bundle/tests/actor_termination_mark_any_stop_traces.json"),
    &[(
      "markAnyStopWaitsForAChildStoppedFromOutsideTest",
      11,
      "runSys(\"p\", true, DRestart, DRestart, false)",
      &["p"],
    )],
  ),
  (
    "UnmarkedStopDecision",
    include_str!("../../../../../bundle/tests/actor_termination_unmarked_stop_decision_traces.json"),
    &[(
      "unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest",
      12,
      "runSys(\"p\", true, DRestart, DRestart, false)",
      &["p"],
    )],
  ),
  (
    "RestartWhileTerminating",
    include_str!("../../../../../bundle/tests/actor_termination_restart_while_terminating_traces.json"),
    &[("restartWhileTerminatingRestartsAStoppingChildTest", 13, "sysStep(\"c1\", true)", &["c1"])],
  ),
  (
    "NoRestopWhileTerminating",
    include_str!("../../../../../bundle/tests/actor_termination_no_restop_while_terminating_traces.json"),
    &[(
      "noRestopWhileTerminatingLeavesTheStuckParentTest",
      18,
      "sysStep(\"p\", true)",
      &["c1", "p", "rootChildren", "notices"],
    )],
  ),
  (
    "IgnoreStaleFailedEnvelope",
    include_str!("../../../../../bundle/tests/actor_termination_ignore_stale_failed_envelope_traces.json"),
    &[(
      "aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest",
      14,
      "runSysWith(\"p\", true, DRestart, DStop, false, false)",
      &["p"],
    )],
  ),
  (
    "NoSetFailedOnTerminate",
    include_str!("../../../../../bundle/tests/actor_termination_no_set_failed_on_terminate_traces.json"),
    &[("noSetFailedOnTerminateLeavesFailedUnsetTest", 6, "sysStep(\"p\", true)", &["p"])],
  ),
  // After c1's run throws at the assert of faultRecreate, the restart goes
  // on to postRestart (fraktor's release build before #1150), so c1 neither
  // fails nor tells p.
  (
    "assertBugGoesOnRestarting",
    include_str!("../../../../../bundle/tests/actor_termination_assert_bug_goes_on_restarting_traces.json"),
    &[(
      "assertBugGoesOnRestartingTest",
      19,
      "assertBugGoesOnRestarting(\"c1\")",
      &["c1", "p", "rootChildren", "guardianDown", "notices"],
    )],
  ),
  // After c1's run throws, the panic ends the process (fraktor's debug
  // build before #1150), so c1 is left unsuspended and p never learns.
  (
    "unwindBugEndsTheProcess",
    include_str!("../../../../../bundle/tests/actor_termination_unwind_bug_ends_the_process_traces.json"),
    &[(
      "unwindBugEndsTheProcessTest",
      19,
      "unwindBugEndsTheProcess(\"c1\")",
      &["c1", "p", "rootChildren", "guardianDown", "notices"],
    )],
  ),
  // p's Resume for c1 also wakes c2, whose own failure waits for p, so the
  // Recreate that answers it fails c2 instead of restarting it.
  (
    "ResumeSiblings",
    include_str!("../../../../../bundle/tests/actor_termination_resume_siblings_traces.json"),
    &[("resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest", 16, "unwind(\"c2\", DRestart)", &["c2"])],
  ),
  // p's sends reach c2, spawned first, before c1 (fraktor before #1222).
  (
    "CreationOrderChildren",
    include_str!("../../../../../bundle/tests/actor_termination_creation_order_children_traces.json"),
    &[("childSuspendAndRecreateGoByNameTest", 8, "receive(\"p\", true, DRestart)", &["childSends"])],
  ),
  // p's stop and its retried start reach c2, spawned first, before c1
  // (fraktor before #1230).
  (
    "CreationOrderTerminate",
    include_str!("../../../../../bundle/tests/actor_termination_creation_order_terminate_traces.json"),
    &[
      ("childTerminateGoesByNameTest", 8, "sysStep(\"p\", true)", &["childSends"]),
      ("childTerminateOfARetriedStartGoesByNameTest", 9, "sysStep(\"p\", true)", &["childSends"]),
    ],
  ),
  (
    "SpawnWhileTerminating",
    include_str!("../../../../../bundle/tests/actor_termination_spawn_while_terminating_traces.json"),
    &[("spawnWhileTerminatingViolatesInvariantTest", 7, "spawn(\"c2\")", &["c2", "p"])],
  ),
  (
    "PostStopFailureUnlogged",
    include_str!("../../../../../bundle/tests/actor_termination_post_stop_failure_unlogged_traces.json"),
    &[("postStopFailureLogsErrorAndCompletesTerminateTest", 5, "tellRest(\"p\")", &["postStopFailures"])],
  ),
  (
    "PostStopFailureAbortsTerminate",
    include_str!("../../../../../bundle/tests/actor_termination_post_stop_failure_aborts_terminate_traces.json"),
    &[("postStopFailureLogsErrorAndCompletesTerminateTest", 5, "tellRest(\"p\")", &["p", "rootChildren", "notices"])],
  ),
];

#[test]
fn actor_termination_replay_rejects_each_broken_mode() {
  let mut mismatches = Vec::new();
  for (mode, text, expected) in REJECTIONS {
    let runs = load(text);
    assert_eq!(
      runs.keys().map(String::as_str).collect::<BTreeSet<_>>(),
      expected.iter().map(|(run, ..)| *run).collect::<BTreeSet<_>>(),
      "the runs of {mode}"
    );
    for (run, index, action, parts) in expected {
      match replay(run, &runs[*run]) {
        | Ok(()) => mismatches.push(format!("the system replays {run} in {mode}")),
        | Err(divergence)
          if (
            divergence.index,
            divergence.action.as_str(),
            divergence.parts.iter().map(String::as_str).collect::<Vec<_>>(),
          ) != (*index, *action, parts.to_vec()) =>
        {
          mismatches.push(format!(
            "{mode}: {run} parts at state {} after {} in {:?}, not at {index} after {action} in {parts:?}: {}",
            divergence.index, divergence.action, divergence.parts, divergence.detail
          ));
        },
        | Err(_) => {},
      }
    }
  }
  assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn actor_termination_replay_rejects_name_release_after_the_hook() {
  let runs =
    load(include_str!("../../../../../bundle/tests/actor_termination_release_name_after_child_term_hook_traces.json"));
  let run = "respawnSameNameDuringChildTerminatedTest";
  assert_eq!(runs.keys().map(String::as_str).collect::<Vec<_>>(), [run]);
  let divergence = replay(run, &runs[run]).expect_err("the name was still held during the hook");
  assert_eq!(
    (divergence.index, divergence.action.as_str(), divergence.parts.as_slice()),
    (8, r#"runChildTermWithRespawn("p", "c1")"#, &["c1".to_string(), "p".to_string()][..]),
    "{}",
    divergence.detail
  );
  let (model, system) = divergence.states.as_deref().expect("the states differ at the hook");
  let held = |observed: &Observed, name: &str| {
    let (phase, inc, _, children, _) = &observed.actors[name];
    (phase.clone(), *inc, children.contains("c1"))
  };
  // The mutant releases c1's name only after the hook, so its actorOf finds the
  // old name taken: the old c1 stays freed and p holds no c1.
  assert_eq!((held(model, "c1"), held(model, "p").2), (("Free".to_string(), 1, false), false), "{}", divergence.detail);
  // The system releases the name first, so the hook creates c1 again under p.
  assert_eq!((held(system, "c1").1, held(system, "p").2), (2, true), "{}", divergence.detail);
}

#[test]
fn smoke_spawn_replays_on_the_system() {
  let runs = load(include_str!("../../../../../bundle/tests/actor_termination_smoke_traces.json"));
  let steps = &runs["smokeSpawnTest"];
  assert_eq!(steps.len(), 3);
  replay_with_pace("smokeSpawnTest", steps, Pace::EveryStep).expect("the guardian retains the started child");
}

#[test]
fn smoke_spawn_rejects_a_missing_root_child() {
  for (index, action) in [(1, r#"spawn("p")"#), (2, r#"sysStep("p", true)"#)] {
    let mut runs = load(include_str!("../../../../../bundle/tests/actor_termination_smoke_traces.json"));
    let mut steps = runs.remove("smokeSpawnTest").unwrap();
    assert!(steps[index].w.root_children.remove("p"));
    let divergence =
      replay_with_pace("smokeSpawnTest", &steps, Pace::EveryStep).expect_err("the child is absent from the model");
    assert_eq!(divergence.index, index);
    assert_eq!(divergence.action, action);
    assert_eq!(divergence.parts, ["rootChildren"]);
    let (model, system) = divergence.states.as_deref().unwrap();
    assert!(!model.root_children.contains("p"));
    assert!(system.root_children.contains("p"));
  }
}
