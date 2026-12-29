// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! 1:1 model-based test replaying `crates/actor-typed/kernel/specs/interface/typed_extensions_contract.qnt`.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::adapter::classic::ClassicActorSystemOps;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::extension::{
  Extension, ExtensionId, ExtensionKey, ExtensionSetup, TypedExtensionsSetup,
};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit_typed::TestKitSettings;
use serde_json::Value;

#[derive(Debug)]
struct ModelExt(&'static str);
impl Extension for ModelExt {}

#[derive(Clone, Default)]
struct ModelExtId {
  key: u64,
  creations: Arc<AtomicUsize>,
  fail: Arc<AtomicBool>,
  reenter: Arc<Mutex<Option<&'static str>>>,
  trigger_reentry: Arc<AtomicBool>,
}

impl ExtensionId for ModelExtId {
  type Ext = ModelExt;
  fn key(&self) -> ExtensionKey {
    ExtensionKey::with_discriminator::<Self>(self.key)
  }
  fn create_extension(&self, sys: &ActorSystem<Infallible>) -> Result<ModelExt, ExtensionError> {
    if self.trigger_reentry.swap(false, Ordering::SeqCst) {
      let ok = matches!(sys.register_extension(self), Err(e) if e.cause_name() == "ExtensionInProgress");
      *self.reenter.lock().expect("reentry") = Some(if ok { "reentry_rejected" } else { "unexpected" });
    }
    self.creations.fetch_add(1, Ordering::SeqCst);
    if self.fail.load(Ordering::SeqCst) {
      Err(ExtensionError::new("ModelFailure", "err"))
    } else {
      Ok(ModelExt("default"))
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Obs([String; 2], [usize; 2], [String; 2], bool, String);

fn pair<T>(v: &Value, f: impl Fn(&Value) -> T) -> [T; 2] {
  let m: BTreeMap<u64, T> = v["#map"]
    .as_array()
    .expect("#map")
    .iter()
    .map(|p| (p[0]["#bigint"].as_str().expect("k").parse().expect("u64"), f(&p[1])))
    .collect();
  let mut vals = m.into_values();
  [vals.next().expect("1"), vals.next().expect("2")]
}
fn expected(s: &Value) -> Obs {
  let sv = |v: &Value| v.as_str().expect("s").to_owned();
  let nv = |v: &Value| v["#bigint"].as_str().expect("n").parse().expect("usize");
  Obs(
    pair(&s["status"], sv),
    pair(&s["createCount"], nv),
    pair(&s["source"], sv),
    s["startupFailed"].as_bool().expect("b"),
    sv(&s["lastOutcome"]),
  )
}
fn run_missing(is_lib: bool) -> bool {
  let err: Result<ModelExtId, ExtensionError> = Err(ExtensionError::new("ClassNotFoundException", "missing"));
  let ext = if is_lib {
    TypedExtensionsSetup::new().with_library_extension_result(err)
  } else {
    TypedExtensionsSetup::new().with_extension_result(err)
  };
  match ActorSystem::<()>::try_with_setup(
    Behaviors::empty(),
    "MbtMissing",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ext),
  ) {
    | Ok(mut s) => {
      s.close().expect("close");
      false
    },
    | Err(e) => {
      assert_eq!(e.cause_name(), "ClassNotFoundException");
      true
    },
  }
}

fn replay(run: &str, steps: &[Value]) -> Result<(), Box<(usize, String, Obs, Obs)>> {
  let ids = [ModelExtId { key: 1, ..Default::default() }, ModelExtId { key: 2, ..Default::default() }];
  let mut setup = ActorSystemSetup::empty();
  if run == "overrideSetupTest" {
    let c = Arc::clone(&ids[0].creations);
    setup = setup.with_setup(ExtensionSetup::new(&ids[0], move |_| {
      c.fetch_add(1, Ordering::SeqCst);
      Ok(ModelExt("override"))
    }));
  }
  let mut sys =
    ActorSystem::<()>::with_setup(Behaviors::empty(), &format!("Mbt_{run}"), Arc::new(ChannelBoundary::new()), setup);
  let (mut in_flight, mut failed, mut startup_failed, mut last) = ([false; 2], [false; 2], false, "none");

  for (idx, step) in steps.iter().enumerate() {
    let action = step["action"].as_str().expect("action");
    let next = steps.get(idx + 1).and_then(|s| s["action"].as_str());
    let (name, arg) = action.split_once('(').map_or((action, ""), |(n, r)| (n, r.trim_end_matches(')')));
    let k = arg.parse::<usize>().unwrap_or(1).saturating_sub(1);
    match name {
      | "initWith" | "stutter" => {},
      | n if n.starts_with("all {") => {},
      | "hasExtension" => last = if sys.has_extension(&ids[k]) { "has_true" } else { "has_false" },
      | "lookupExtension" => {
        last = match sys.extension(&ids[k]) {
          | Ok(_) => "cached",
          | Err(e) if e.cause_name() == "ExtensionNotRegistered" => "not_registered",
          | Err(_) => "failed",
        };
      },
      | "beginCreate" => {
        in_flight[k] = true;
        if next.is_some_and(|n| n.starts_with("registerReentry(")) {
          ids[k].trigger_reentry.store(true, Ordering::SeqCst);
        }
        last = "creating";
      },
      | "registerReentry" => last = "reentry_rejected",
      | "finishCreateOk" => {
        ids[k].fail.store(false, Ordering::SeqCst);
        let ext = sys.register_extension(&ids[k]).expect("ok");
        assert!(ids[k].reenter.lock().expect("reentry").take().is_none_or(|r| r == "reentry_rejected"));
        in_flight[k] = false;
        last = if ext.0 == "override" { "created_override" } else { "created_default" };
      },
      | "finishCreateErr" => {
        ids[k].fail.store(true, Ordering::SeqCst);
        assert_eq!(sys.register_extension(&ids[k]).expect_err("err").cause_name(), "ModelFailure");
        (in_flight[k], failed[k], last) = (false, true, "failed");
      },
      | "registerCreated" => {
        let _ = sys.register_extension(&ids[k]).expect("cached");
        last = "cached";
      },
      | "registerFailed" => {
        let _ = sys.register_extension(&ids[k]).expect_err("err");
        last = "failed";
      },
      | "startupResolveMissing" => {
        let is_lib = arg == "true";
        let did_fail = run_missing(is_lib);
        assert_eq!(did_fail, is_lib);
        startup_failed |= did_fail;
        last = if is_lib { "startup_failed" } else { "startup_skipped" };
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    let cell = |i: usize| {
      if in_flight[i] {
        ("creating", "none")
      } else if sys.has_extension(&ids[i]) {
        ("created", sys.extension(&ids[i]).expect("e").0)
      } else if failed[i] {
        ("failed", "none")
      } else {
        ("absent", "none")
      }
    };
    let ((s0, r0), (s1, r1)) = (cell(0), cell(1));
    let counts = [ids[0].creations.load(Ordering::SeqCst), ids[1].creations.load(Ordering::SeqCst)];
    let act =
      Obs([s0.to_owned(), s1.to_owned()], counts, [r0.to_owned(), r1.to_owned()], startup_failed, last.to_owned());
    let exp = expected(step);
    if act != exp {
      sys.close().expect("close");
      return Err(Box::new((idx, action.to_owned(), exp, act)));
    }
  }
  sys.close().expect("close");
  Ok(())
}

#[test]
fn typed_extensions_replays_the_runs() {
  let runs: BTreeMap<String, Vec<Value>> =
    serde_json::from_str(include_str!("typed_extensions_traces.json")).expect("json");
  assert_eq!(runs.len(), 4);
  for (name, steps) in &runs {
    if let Err(err) = replay(name, steps) {
      let (i, a, exp, act) = *err;
      panic!("{name} diverged at {i} ({a}): exp={exp:?}, act={act:?}");
    }
  }
}
#[test]
fn typed_extensions_rejects_retrying_failed_creation() {
  let runs: BTreeMap<String, Vec<Value>> =
    serde_json::from_str(include_str!("typed_extensions_retries_failed_creation_traces.json")).expect("json");
  let (i, a, exp, act) = *replay("failedCreationNoRetryTest", &runs["failedCreationNoRetryTest"]).expect_err("diverge");
  assert_eq!((i, a.as_str(), exp.1[0], act.1[0]), (3, "registerFailed(1)", 2, 1));
}
#[test]
fn typed_extensions_rejects_ignoring_setup_override() {
  let runs: BTreeMap<String, Vec<Value>> =
    serde_json::from_str(include_str!("typed_extensions_ignores_setup_override_traces.json")).expect("json");
  let (i, a, exp, act) = *replay("overrideSetupTest", &runs["overrideSetupTest"]).expect_err("diverge");
  assert_eq!((i, a.as_str(), exp.2[0].as_str(), act.2[0].as_str()), (2, "finishCreateOk(1)", "default", "override"));
}
#[test]
fn guardian_and_classic_spawn_see_bound_typed_system_and_eager_extensions() {
  let timeout = TestKitSettings::default().dilated(Duration::from_secs(3));
  let eager = ModelExtId { key: 99, ..Default::default() };
  let (tx, rx) = mpsc::channel();
  let check_id = eager.clone();
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let typed = ctx.system().as_typed_system();
    tx.send((typed.is_some(), typed.is_some_and(|s| s.has_extension(&check_id)))).expect("send");
    Behaviors::empty()
  });
  let cfg = ActorSystemSetup::empty().with_setup(TypedExtensionsSetup::new().with_extension(eager));
  let mut sys = ActorSystem::with_setup(guardian, "ThreadedGuardianExt", Arc::new(ChannelBoundary::new()), cfg);
  sys.run_until_idle();
  assert_eq!(rx.recv_timeout(timeout).expect("guardian"), (true, true));
  sys.close().expect("close");
  let mut classic = ClassicActorSystem::new("ClassicSpawnExt", Arc::new(ChannelBoundary::new()));
  let (tx, rx) = mpsc::channel();
  let probe = |tx: mpsc::Sender<bool>| {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      tx.send(ctx.system().as_typed_system().is_some()).expect("send");
      Behaviors::empty()
    })
  };
  let _ = classic.spawn(probe(tx.clone()), "named", &Props::empty());
  let _ = classic.spawn_anonymous(probe(tx), &Props::empty());
  classic.run_until_idle();
  assert!(rx.recv_timeout(timeout).expect("1") && rx.recv_timeout(timeout).expect("2"));
  classic.close().expect("close");
}
