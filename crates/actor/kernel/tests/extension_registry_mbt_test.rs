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

//! Replays the extension registry traces on the real registry.

mod support {
  mod extension_preparation;
  mod extension_property;
  mod extension_registration;
  mod extension_registry_host;
  mod extension_registry_live;
  mod extension_startup_probe;
  mod split_mix64;

  pub(super) use extension_preparation::{classic_startup, host, joined_startup, prepared_startup, PreparationOutcome};
  pub(super) use extension_registry_host::Boundary;
  pub(super) use extension_registry_live::{Creator, Entry, Joiner, LiveReplay, Registry, Reply, Wait};
  pub(super) use extension_startup_probe::StartupProbe;
}

use std::{
  cell::RefCell,
  iter::repeat_n,
  ptr,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::{
  kernel::actor::{
    actor_system::{
      coordinated_shutdown::{CoordinatedShutdown, CoordinatedShutdownId},
      ActorSystem,
    },
    extension::{Extension, ExtensionError, ExtensionId, LibraryExtension, WasmManifest},
  },
  library_extension,
};
use itf::from_str;
use serde::Deserialize;
use support::{
  classic_startup, host, joined_startup, prepared_startup, Boundary, Creator, Entry, Joiner, LiveReplay,
  PreparationOutcome, Registry, Reply, StartupProbe, Wait,
};

const LINKED_SYSTEM: &str = "extension-linked-mbt";
static LINKED_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

struct LinkedId;

impl Extension for LinkedId {}

impl ExtensionId for LinkedId {
  type Ext = LinkedId;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<LinkedId, ExtensionError> {
    if system.name() == LINKED_SYSTEM {
      LINKED_ATTEMPTS.fetch_add(1, Ordering::SeqCst);
    }
    Ok(LinkedId)
  }
}

library_extension!(LinkedId);
library_extension!(LinkedId);

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Mode {
  #[default]
  Fresh,
  Wasm,
  Live,
  Startup,
  PreparedStartup,
  JoinedStartup,
  ClassicStartup,
  LocalCoordinator,
  ForeignCoordinator,
}

/// What a preparation's factory does, and what the creator of its system sees.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Outcome {
  #[default]
  None,
  Ok,
  Error,
  Panic,
}

impl Outcome {
  fn preparation(self) -> PreparationOutcome {
    match self {
      | Self::Ok => PreparationOutcome::Prepared,
      | Self::Error => PreparationOutcome::Failed,
      | Self::Panic => PreparationOutcome::Panicked,
      | Self::None => panic!("a prepared startup names its factory's outcome"),
    }
  }

  fn observed(reported: &str) -> Self {
    from_str(&format!("\"{reported}\"")).expect("creator's observation")
  }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
struct Startup {
  attempted: Vec<u8>,
  failure: bool,
  terminated: bool,
  outcome: Outcome,
  reported: Outcome,
  selected: Vec<u8>,
}

#[derive(Debug, Default, Deserialize, Eq, PartialEq)]
struct Snapshot {
  mode: Mode,
  #[serde(default)]
  wasm: WasmState,
  registry: Registry,
  startup: Startup,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  mode: Mode,
  #[serde(default)]
  wasm: WasmState,
  entry: Entry,
  factories: usize,
  owner: Reply,
  reentry: Reply,
  joiner: Joiner,
  queued: Wait,
  contender: Reply,
  observed: Reply,
  classic_deadline: Reply,
  startup: Startup,
}

impl Step {
  fn into_parts(self) -> (String, Snapshot) {
    let snapshot = Snapshot {
      mode: self.mode,
      wasm: self.wasm,
      registry: Registry {
        entry: self.entry,
        factories: self.factories,
        owner: self.owner,
        reentry: self.reentry,
        joiner: self.joiner,
        queued: self.queued,
        contender: self.contender,
        observed: self.observed,
        classic_deadline: self.classic_deadline,
      },
      startup: self.startup,
    };
    (self.action, snapshot)
  }
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  concurrent_registration_test: Vec<Step>,
  failed_registration_test: Vec<Step>,
  concurrent_lookup_test: Vec<Step>,
  concurrent_membership_test: Vec<Step>,
  anonymous_registration_test: Vec<Step>,
  anonymous_waiter_with_named_owner_test: Vec<Step>,
  unwound_registration_test: Vec<Step>,
  timed_out_registration_test: Vec<Step>,
  reentered_registration_test: Vec<Step>,
  reentry_failure_wakes_waiter_test: Vec<Step>,
  reentry_failure_survives_unwind_test: Vec<Step>,
  classic_unwind_test: Vec<Step>,
  classic_against_weak_test: Vec<Step>,
  weak_against_classic_test: Vec<Step>,
  typed_against_classic_test: Vec<Step>,
  classic_reentry_test: Vec<Step>,
  classic_reentry_failure_wakes_waiter_test: Vec<Step>,
  classic_concurrent_lookup_test: Vec<Step>,
  classic_concurrent_membership_test: Vec<Step>,
  no_wait_signal_test: Vec<Step>,
  local_coordinator_registration_test: Vec<Step>,
  foreign_coordinator_registration_test: Vec<Step>,
  wasm_repeated_test: Vec<Step>,
  wasm_lost_test: Vec<Step>,
  wasm_duplicate_test: Vec<Step>,
  wasm_omitted_test: Vec<Step>,
  wasm_empty_test: Vec<Step>,
  autoload_library_test: Vec<Step>,
  autoload_listed_test: Vec<Step>,
  duplicate_startup_test: Vec<Step>,
  listed_startup_failure_test: Vec<Step>,
  library_startup_failure_test: Vec<Step>,
  typed_past_deadline_test: Vec<Step>,
  typed_failure_after_deadline_test: Vec<Step>,
  typed_reentry_test: Vec<Step>,
  typed_unwind_test: Vec<Step>,
  unprepared_no_signal_typed_test: Vec<Step>,
  prepared_startup_test: Vec<Step>,
  prepared_no_signal_startup_test: Vec<Step>,
  failed_preparation_test: Vec<Step>,
  panicked_preparation_test: Vec<Step>,
  joined_preparation_startup_test: Vec<Step>,
  joined_same_extension_test: Vec<Step>,
  joined_reversed_order_test: Vec<Step>,
  joined_failure_test: Vec<Step>,
  unprepared_classic_startup_test: Vec<Step>,
  unprepared_no_signal_classic_startup_test: Vec<Step>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<Step>); 47] {
    [
      ("concurrentRegistrationTest", self.concurrent_registration_test),
      ("failedRegistrationTest", self.failed_registration_test),
      ("concurrentLookupTest", self.concurrent_lookup_test),
      ("concurrentMembershipTest", self.concurrent_membership_test),
      ("anonymousRegistrationTest", self.anonymous_registration_test),
      ("anonymousWaiterWithNamedOwnerTest", self.anonymous_waiter_with_named_owner_test),
      ("unwoundRegistrationTest", self.unwound_registration_test),
      ("timedOutRegistrationTest", self.timed_out_registration_test),
      ("reenteredRegistrationTest", self.reentered_registration_test),
      ("reentryFailureWakesWaiterTest", self.reentry_failure_wakes_waiter_test),
      ("reentryFailureSurvivesUnwindTest", self.reentry_failure_survives_unwind_test),
      ("classicUnwindTest", self.classic_unwind_test),
      ("classicAgainstWeakTest", self.classic_against_weak_test),
      ("weakAgainstClassicTest", self.weak_against_classic_test),
      ("typedAgainstClassicTest", self.typed_against_classic_test),
      ("classicReentryTest", self.classic_reentry_test),
      ("classicReentryFailureWakesWaiterTest", self.classic_reentry_failure_wakes_waiter_test),
      ("classicConcurrentLookupTest", self.classic_concurrent_lookup_test),
      ("classicConcurrentMembershipTest", self.classic_concurrent_membership_test),
      ("noWaitSignalTest", self.no_wait_signal_test),
      ("localCoordinatorRegistrationTest", self.local_coordinator_registration_test),
      ("foreignCoordinatorRegistrationTest", self.foreign_coordinator_registration_test),
      ("wasmRepeatedTest", self.wasm_repeated_test),
      ("wasmLostTest", self.wasm_lost_test),
      ("wasmDuplicateTest", self.wasm_duplicate_test),
      ("wasmOmittedTest", self.wasm_omitted_test),
      ("wasmEmptyTest", self.wasm_empty_test),
      ("autoloadLibraryTest", self.autoload_library_test),
      ("autoloadListedTest", self.autoload_listed_test),
      ("duplicateStartupTest", self.duplicate_startup_test),
      ("listedStartupFailureTest", self.listed_startup_failure_test),
      ("libraryStartupFailureTest", self.library_startup_failure_test),
      ("typedPastDeadlineTest", self.typed_past_deadline_test),
      ("typedFailureAfterDeadlineTest", self.typed_failure_after_deadline_test),
      ("typedReentryTest", self.typed_reentry_test),
      ("typedUnwindTest", self.typed_unwind_test),
      ("unpreparedNoSignalTypedTest", self.unprepared_no_signal_typed_test),
      ("preparedStartupTest", self.prepared_startup_test),
      ("preparedNoSignalStartupTest", self.prepared_no_signal_startup_test),
      ("failedPreparationTest", self.failed_preparation_test),
      ("panickedPreparationTest", self.panicked_preparation_test),
      ("joinedPreparationStartupTest", self.joined_preparation_startup_test),
      ("joinedSameExtensionTest", self.joined_same_extension_test),
      ("joinedReversedOrderTest", self.joined_reversed_order_test),
      ("joinedFailureTest", self.joined_failure_test),
      ("unpreparedClassicStartupTest", self.unprepared_classic_startup_test),
      ("unpreparedNoSignalClassicStartupTest", self.unprepared_no_signal_classic_startup_test),
    ]
  }
}

#[derive(Debug)]
struct Mismatch {
  frame: usize,
  action: String,
  model: Snapshot,
  runtime: Snapshot,
}

struct StartupReplay {
  system: Option<Box<ActorSystem>>,
  probe: StartupProbe,
}

impl StartupReplay {
  fn boot(library: &[u8], listed: &[u8]) -> Self {
    let probe = StartupProbe::default();
    let startup = probe.plan(library, listed);
    let result = ActorSystem::with_extensions("extension-startup-mbt", Arc::new(Boundary::default()), startup);
    let system = result.inspect_err(|error| assert_eq!(error, &StartupProbe::failure())).map(Box::new).ok();
    Self { system, probe }
  }

  fn observe(&self) -> Startup {
    let attempted = self.probe.attempts();
    if let Some(system) = &self.system {
      self.probe.assert_membership(system, &attempted);
      assert!(!system.is_terminated(), "successful startup returned a terminated system");
    }
    Startup { attempted, failure: self.system.is_none(), terminated: self.probe.terminated(), ..Startup::default() }
  }
}

struct CoordinatorReplay {
  target: ActorSystem,
  mode: Mode,
  registered: Result<Arc<CoordinatedShutdown>, ExtensionError>,
  observed: Reply,
  factories: usize,
}

impl CoordinatorReplay {
  fn register(owned: bool) -> Self {
    let mut target = ActorSystem::new("coordinator-mbt", Arc::new(Boundary::default()));
    let mut foreign = (!owned).then(|| ActorSystem::new("coordinator-mbt", Arc::new(Boundary::default())));
    let coordinator = CoordinatedShutdownId.create_extension(foreign.as_mut().unwrap_or(&mut target)).unwrap();
    let mut factories = 0;
    let registered = target.downgrade().register_extension_with(&CoordinatedShutdownId, |_| {
      factories += 1;
      Ok(coordinator)
    });
    let mode = if owned { Mode::LocalCoordinator } else { Mode::ForeignCoordinator };
    Self { target, mode, registered, observed: Reply::None, factories }
  }

  fn retry(&mut self) {
    let result = self
      .target
      .downgrade()
      .register_extension_with(&CoordinatedShutdownId, |_| panic!("the coordinator's registration result is retained"));
    match (&self.registered, &result) {
      | (Ok(first), Ok(later)) => assert!(Arc::ptr_eq(first, later)),
      | (Err(first), Err(later)) => assert_eq!(first, later),
      | _ => {},
    }
    self.observed = Self::reply(&result);
  }

  fn observe(&self) -> Snapshot {
    let entry = match Self::reply(&self.target.extension(&CoordinatedShutdownId)) {
      | Reply::Instance(token) => Entry::Ready(token),
      | Reply::InitError(token) => Entry::Failed(token),
      | Reply::Unregistered => Entry::Empty,
      | other => panic!("unexpected coordinator lookup {other:?}"),
    };
    let registry = Registry {
      entry,
      owner: Self::reply(&self.registered),
      observed: self.observed,
      factories: self.factories,
      ..Registry::default()
    };
    Snapshot { mode: self.mode, registry, ..Snapshot::default() }
  }

  fn reply(result: &Result<Arc<CoordinatedShutdown>, ExtensionError>) -> Reply {
    match result {
      | Ok(_) => Reply::Instance(1),
      | Err(error) if error.cause_name() == "ExtensionSystemMismatch" => Reply::InitError(3),
      | Err(error) if error.cause_name() == "ExtensionNotRegistered" => Reply::Unregistered,
      | Err(other) => panic!("unexpected coordinator error {other}"),
    }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct WasmState {
  collected: Vec<u8>,
  declared: bool,
  expected: Vec<u8>,
  result: String,
  evaluated: Vec<u8>,
}

impl Default for WasmState {
  fn default() -> Self {
    Self {
      collected: Vec::new(),
      declared: false,
      expected: Vec::new(),
      result: "pending".into(),
      evaluated: Vec::new(),
    }
  }
}

thread_local! {
  static EVALUATED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn observed_id(entry: u8) -> LinkedId {
  EVALUATED.with_borrow_mut(|ids| ids.push(entry));
  LinkedId
}

static FIRST: LibraryExtension =
  LibraryExtension::registered_by_library(|system| system.register_extension(&observed_id(1)).map(|_| ()));
static SECOND: LibraryExtension =
  LibraryExtension::registered_by_library(|system| system.register_extension(&observed_id(2)).map(|_| ()));
static BOTH: [&LibraryExtension; 2] = [&FIRST, &SECOND];
static DUPLICATE: [&LibraryExtension; 2] = [&FIRST, &FIRST];

struct WasmReplay {
  manifest: WasmManifest,
  state: WasmState,
}

impl WasmReplay {
  fn entry_number(entry: &LibraryExtension) -> u8 {
    if ptr::eq(entry, &FIRST) {
      1
    } else {
      assert!(ptr::eq(entry, &SECOND));
      2
    }
  }

  fn apply(&mut self, name: &str, args: &str) {
    match name {
      | "collect" => self.manifest.collect(BOTH[args.parse::<usize>().expect("entry") - 1]),
      | "expectEntries" => self.manifest.expect_entries(match args {
        | "[1, 2]" => &BOTH,
        | "[1, 1]" => &DUPLICATE,
        | "[]" => &[],
        | _ => panic!("unknown manifest {args}"),
      }),
      | "validateWasm" => {
        let mut system = ActorSystem::new("wasm-manifest", Arc::new(Boundary::default()));
        EVALUATED.with_borrow_mut(Vec::clear);
        let loaded = self.manifest.load_into(&mut system);
        self.state.evaluated = EVALUATED.take();
        drop(system.terminate());
        self.state.result = if loaded.is_ok() { "loaded" } else { "rejected" }.into();
      },
      | _ => panic!("unknown Wasm action {name}"),
    }
    self.state.collected = self.manifest.collected().iter().copied().map(Self::entry_number).collect();
    self.state.declared = self.manifest.expected().is_some();
    self.state.expected =
      self.manifest.expected().unwrap_or_default().iter().copied().map(Self::entry_number).collect();
  }
}

#[derive(Default)]
enum Replay {
  #[default]
  Fresh,
  Wasm(Box<WasmReplay>),
  Live(Box<LiveReplay>),
  Coordinator(Box<CoordinatorReplay>),
  Startup(StartupReplay),
  Preparation {
    mode: Mode,
    startup: Startup,
  },
  Linked {
    system: Box<ActorSystem>,
    attempts_before: usize,
  },
}

impl Replay {
  fn apply(&mut self, action: &str, exercise_timeout: bool) {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| {
      (name, args.strip_suffix(')').expect("closing parenthesis in trace action"))
    });
    match (name, args) {
      | ("init", "") => self.require_fresh(),
      | ("collect" | "expectEntries" | "validateWasm", args) => {
        if matches!(self, Self::Fresh) {
          *self = Self::Wasm(Box::new(WasmReplay {
            manifest: WasmManifest::new(),
            state: WasmState { result: "pending".into(), ..WasmState::default() },
          }));
        }
        let Self::Wasm(replay) = self else { panic!("expected a Wasm registry") };
        replay.apply(name, args);
      },
      | ("open", "") => {
        self.require_fresh();
        *self = Self::Live(Box::new(LiveReplay::new(exercise_timeout)));
      },
      | ("begin", creator) => self.live().begin(from_str(creator).expect("creator's execution context")),
      | ("queue", caller) => self.live().queue(from_str(caller).expect("contender's execution context")),
      | ("reenter", "") => self.live().reenter(),
      | ("complete", succeeds) => self.live().complete(from_str(succeeds).expect("factory outcome")),
      | ("unwind", "") => self.live().unwind(),
      | ("resolve", "") => self.live().resolve(),
      | ("expire", "") => self.live().expire(),
      | ("tickClassicDeadline", "") => self.live().tick_classic_deadline(),
      | ("call", request) => self.live().call(from_str(request).expect("direct request")),
      | ("registerCoordinator", owned) => {
        self.require_fresh();
        *self = Self::Coordinator(Box::new(CoordinatorReplay::register(from_str(owned).expect("coordinator owner"))));
      },
      | ("retryCoordinator", "") => match self {
        | Self::Coordinator(coordinator) => coordinator.retry(),
        | _ => panic!("coordinator registration required"),
      },
      | ("boot", columns) => {
        self.require_fresh();
        let (library, listed): (Vec<u8>, Vec<u8>) = from_str(&format!("[{columns}]")).expect("startup columns");
        *self = Self::Startup(StartupReplay::boot(&library, &listed));
      },
      | ("bootLinked", "") => {
        self.require_fresh();
        let attempts_before = LINKED_ATTEMPTS.load(Ordering::SeqCst);
        let system = Box::new(ActorSystem::new(LINKED_SYSTEM, Arc::new(Boundary::default())));
        *self = Self::Linked { system, attempts_before };
      },
      | ("bootPrepared", args) => {
        self.require_fresh();
        let (outcome, waitable): (Outcome, bool) = from_str(&format!("[{args}]")).expect("preparation and host");
        let (attempted, terminated, reported) = prepared_startup(outcome.preparation(), host(waitable));
        let reported = Outcome::observed(reported);
        let startup =
          Startup { attempted, failure: reported != Outcome::Ok, terminated, outcome, reported, ..Startup::default() };
        *self = Self::Preparation { mode: Mode::PreparedStartup, startup };
      },
      | ("bootJoined", args) => {
        self.require_fresh();
        let (waitable, typed, callers): (bool, Vec<u8>, Vec<u8>) =
          from_str(&format!("[{args}]")).expect("host and preparations of the joined system");
        let (attempted, terminated, reported) = joined_startup(host(waitable), &typed, &callers);
        let reported = Outcome::observed(reported);
        let selected = typed.into_iter().chain(callers).collect();
        let startup =
          Startup { attempted, failure: reported != Outcome::Ok, terminated, outcome: reported, reported, selected };
        *self = Self::Preparation { mode: Mode::JoinedStartup, startup };
      },
      | ("bootClassic", waitable) => {
        self.require_fresh();
        let (attempted, terminated) = classic_startup(host(from_str(waitable).expect("host of the classic system")));
        let startup = Startup { attempted, failure: false, terminated, ..Startup::default() };
        *self = Self::Preparation { mode: Mode::ClassicStartup, startup };
      },
      | ("observeStartup", "") => {
        assert!(
          matches!(self, Self::Startup(_) | Self::Linked { .. } | Self::Preparation { .. }),
          "startup result required"
        );
      },
      | _ => panic!("unknown extension registry action: {action}"),
    }
  }

  fn require_fresh(&self) {
    assert!(matches!(self, Self::Fresh), "system already started");
  }

  fn live(&mut self) -> &mut LiveReplay {
    match self {
      | Self::Live(live) => live,
      | _ => panic!("lazy registry action requires an open system"),
    }
  }

  fn observe(&mut self) -> Snapshot {
    match self {
      | Self::Fresh => Snapshot::default(),
      | Self::Wasm(replay) => Snapshot { mode: Mode::Wasm, wasm: replay.state.clone(), ..Snapshot::default() },
      | Self::Live(live) => Snapshot { mode: Mode::Live, registry: live.observe(), ..Snapshot::default() },
      | Self::Coordinator(coordinator) => coordinator.observe(),
      | Self::Startup(startup) => Snapshot { mode: Mode::Startup, startup: startup.observe(), ..Snapshot::default() },
      | Self::Preparation { mode, startup } => {
        Snapshot { mode: *mode, startup: startup.clone(), ..Snapshot::default() }
      },
      | Self::Linked { system, attempts_before } => {
        assert!(system.has_extension(&LinkedId), "linked registration should install the extension at startup");
        assert!(system.extension(&LinkedId).is_ok(), "linked extension should be installed");
        let attempts = LINKED_ATTEMPTS.load(Ordering::SeqCst) - *attempts_before;
        let startup = Startup {
          attempted: repeat_n(1, attempts).collect(),
          terminated: system.is_terminated(),
          ..Startup::default()
        };
        Snapshot { mode: Mode::Startup, startup, ..Snapshot::default() }
      },
    }
  }
}

fn replay(steps: Vec<Step>) -> Result<(), Box<Mismatch>> {
  assert!(!steps.is_empty(), "empty trace");
  let exercise_timeout = steps.iter().any(|step| matches!(step.action.as_str(), "expire" | "tickClassicDeadline"));
  let mut replay = Replay::default();
  for (frame, step) in steps.into_iter().enumerate() {
    let (action, model) = step.into_parts();
    replay.apply(&action, exercise_timeout);
    let runtime = replay.observe();
    if runtime != model {
      return Err(Box::new(Mismatch { frame, action, model, runtime }));
    }
  }
  Ok(())
}

#[test]
fn extension_registry_replays_positive_runs() {
  let traces: Traces = from_str(include_str!("extension_registry_traces.json")).expect("positive traces");
  for (run, steps) in traces.runs() {
    if let Err(diff) = replay(steps) {
      panic!("{run} frame {} ({}): model {:?}, runtime {:?}", diff.frame, diff.action, diff.model, diff.runtime);
    }
  }
}

fn reject(steps: Vec<Step>, action: &str) -> Mismatch {
  let diff = replay(steps).expect_err("the mutant trace must disagree with the live system");
  assert_eq!(diff.action, action, "unexpected first mismatch: {diff:?}");
  *diff
}

fn single_run(fixture: &str, name: &str) -> Vec<Step> {
  let traces: Traces = from_str(fixture).expect("mutant traces");
  let mut runs = traces.runs().into_iter().filter(|(_, steps)| !steps.is_empty());
  let (run, steps) = runs.next().expect("mutant run");
  assert_eq!(run, name);
  assert!(runs.next().is_none(), "expected only the {name} run");
  steps
}

#[test]
fn extension_registry_rejects_negative_runs() {
  let steps = single_run(include_str!("extension_registry_expire_typed_waiter_traces.json"), "typedPastDeadlineTest");
  let diff = reject(steps, "tickClassicDeadline");
  assert_eq!(diff.model.registry.contender, Reply::TimedOut);
  assert_eq!(diff.runtime.registry.contender, Reply::None);

  reject_broken_preparation();
  reject_broken_wasm();

  let steps =
    single_run(include_str!("extension_registry_duplicate_factory_traces.json"), "concurrentRegistrationTest");
  let mut diff = reject(steps, "resolve");
  assert_eq!(diff.runtime.registry.factories, 1);
  diff.runtime.registry.factories = 2;
  assert_eq!(diff.model, diff.runtime, "duplicate factory must differ solely in creation count");

  let steps = single_run(include_str!("extension_registry_retry_failed_factory_traces.json"), "failedRegistrationTest");
  let mut diff = reject(steps, "call(\"register\")");
  assert_eq!(diff.runtime.registry.factories, 1);
  assert_eq!(diff.runtime.registry.observed, Reply::InitError(1));
  diff.runtime.registry.factories = 2;
  diff.runtime.registry.observed = Reply::InitError(2);
  assert_eq!(diff.model, diff.runtime, "retry mutant must differ in creation count and error identity");

  let steps = single_run(include_str!("extension_registry_duplicate_startup_traces.json"), "duplicateStartupTest");
  let mut diff = reject(steps, "boot([1, 1, 3], [1, 4])");
  assert_eq!(diff.runtime.startup.attempted, [1, 3, 4]);
  diff.runtime.startup.attempted = vec![1, 1, 3, 1, 4];
  assert_eq!(diff.model, diff.runtime, "duplicate startup must differ solely in attempts");

  let traces: Traces = from_str(include_str!("extension_registry_skip_startup_termination_traces.json"))
    .expect("missing startup termination traces");
  let runs = traces.runs();
  assert_eq!(runs.iter().filter(|(_, steps)| !steps.is_empty()).count(), 2);
  for (run, steps) in runs.into_iter().filter(|(_, steps)| !steps.is_empty()) {
    let action = match run {
      | "listedStartupFailureTest" => "boot([1, 1, 3], [1, 2, 4])",
      | "libraryStartupFailureTest" => "boot([1, 2, 3], [1, 4])",
      | _ => panic!("unexpected startup failure run {run}"),
    };
    reject_skipped_termination(steps, action);
  }
  reject_broken_waiters();
  reject_broken_reentry();
  reject_foreign_coordinator();
}

fn reject_broken_preparation() {
  let steps =
    single_run(include_str!("extension_registry_prepare_only_without_signal_traces.json"), "preparedStartupTest");
  let mut diff = reject(steps, "bootPrepared(\"ok\", true)");
  assert_eq!(diff.runtime.startup.attempted, [2, 6, 1, 5, 3, 4]);
  diff.runtime.startup.attempted = vec![2, 5, 3, 4];
  assert_eq!(diff.model, diff.runtime, "a waitable host must still prepare");

  let steps =
    single_run(include_str!("extension_registry_prepare_after_logger_traces.json"), "preparedNoSignalStartupTest");
  let mut diff = reject(steps, "bootPrepared(\"ok\", false)");
  diff.runtime.startup.attempted = vec![2, 5, 6, 1, 3, 4];
  assert_eq!(diff.model, diff.runtime, "preparation must precede the configured loggers");

  for (fixture, model) in [
    (include_str!("extension_registry_replace_callers_preparation_traces.json"), vec![2, 6, 1, 5, 3]),
    (include_str!("extension_registry_repeat_joined_preparation_traces.json"), vec![2, 6, 1, 7, 6, 7, 5, 3]),
  ] {
    let mut diff = reject(single_run(fixture, "joinedPreparationStartupTest"), "bootJoined(false, [6], [7, 6, 7])");
    assert_eq!(diff.runtime.startup.attempted, [2, 6, 1, 7, 5, 3]);
    diff.runtime.startup.attempted = model;
    assert_eq!(diff.model, diff.runtime, "joined preparations keep the caller's and run each extension once");
  }

  let traces: Traces =
    from_str(include_str!("extension_registry_keep_later_preparation_traces.json")).expect("later preparation traces");
  let runs: Vec<_> = traces.runs().into_iter().filter(|(_, steps)| !steps.is_empty()).collect();
  assert_eq!(runs.len(), 2);
  for (run, steps) in runs {
    let (action, runtime, model) = match run {
      | "joinedSameExtensionTest" => ("bootJoined(true, [6], [7, 8])", [2, 6, 1, 7, 5, 3], [2, 7, 8, 1, 5, 3]),
      | "joinedReversedOrderTest" => ("bootJoined(false, [7], [8, 6])", [2, 7, 8, 1, 5, 3], [2, 7, 6, 1, 5, 3]),
      | _ => panic!("unexpected later preparation run {run}"),
    };
    let mut diff = reject(steps, action);
    assert_eq!(diff.runtime.startup.attempted, runtime);
    diff.runtime.startup.attempted = model.to_vec();
    assert_eq!(diff.model, diff.runtime, "each extension keeps its first preparation in its first position");
  }

  let traces: Traces =
    from_str(include_str!("extension_registry_change_startup_on_observation_traces.json")).expect("observation traces");
  let runs: Vec<_> = traces.runs().into_iter().filter(|(_, steps)| !steps.is_empty()).collect();
  assert_eq!(runs.len(), 3);
  for (run, steps) in runs {
    let mut diff = reject(steps, "observeStartup");
    assert!(!diff.runtime.startup.terminated, "{run} still runs after it is observed");
    diff.runtime.startup.terminated = true;
    assert_eq!(diff.model, diff.runtime, "observing a finished startup must not change its result");
  }

  let steps = single_run(
    include_str!("extension_registry_prepare_classic_system_traces.json"),
    "unpreparedNoSignalClassicStartupTest",
  );
  let mut diff = reject(steps, "bootClassic(false)");
  assert_eq!(diff.runtime.startup.attempted, [2, 5, 3]);
  diff.runtime.startup.attempted = vec![2, 1, 5, 3];
  assert_eq!(diff.model, diff.runtime, "a classic system must not prepare the typed extension");

  let steps = single_run(
    include_str!("extension_registry_report_preparation_panic_as_error_traces.json"),
    "panickedPreparationTest",
  );
  let mut diff = reject(steps, "bootPrepared(\"panic\", true)");
  assert_eq!(diff.runtime.startup.reported, Outcome::Panic);
  diff.runtime.startup.reported = Outcome::Error;
  assert_eq!(diff.model, diff.runtime, "a panicking preparation must not reach its creator as an error");

  let steps = single_run(include_str!("extension_registry_report_unwind_as_error_traces.json"), "typedUnwindTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.owner, Reply::Unwound);
  diff.runtime.registry.owner = Reply::InitError(0);
  assert_eq!(diff.model, diff.runtime, "the unwinding typed creator must not receive an error");
}

fn reject_skipped_termination(steps: Vec<Step>, action: &str) {
  let mut diff = reject(steps, action);
  assert!(diff.runtime.startup.terminated);
  diff.runtime.startup.terminated = false;
  assert_eq!(diff.model, diff.runtime, "startup termination must differ solely in termination status");
}

fn reject_broken_waiters() {
  reject_waiter(
    include_str!("extension_registry_reject_anonymous_waiter_traces.json"),
    "anonymousRegistrationTest",
    "queue(\"anonymous\")",
  );
  reject_waiter(
    include_str!("extension_registry_ignore_context_id_traces.json"),
    "concurrentRegistrationTest",
    "queue(\"other\")",
  );
  reject_waiter(
    include_str!("extension_registry_reject_classic_waiter_traces.json"),
    "weakAgainstClassicTest",
    "queue(\"other\")",
  );
  reject_waiter(
    include_str!("extension_registry_reject_concurrent_lookup_waiter_traces.json"),
    "classicConcurrentLookupTest",
    "queue(\"lookup\")",
  );

  let steps =
    single_run(include_str!("extension_registry_keep_unwound_reservation_traces.json"), "unwoundRegistrationTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(0));
  diff.runtime.registry.entry = Entry::Creating(Creator::Anonymous);
  assert_eq!(diff.model, diff.runtime, "the unwound reservation survived its owner");

  let steps =
    single_run(include_str!("extension_registry_keep_classic_unwound_reservation_traces.json"), "classicUnwindTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(0));
  diff.runtime.registry.entry = Entry::Creating(Creator::Classic);
  assert_eq!(diff.model, diff.runtime, "the panicking classic creation left its reservation");

  let steps =
    single_run(include_str!("extension_registry_skip_classic_unwind_notification_traces.json"), "classicUnwindTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.queued, Wait::Notified);
  diff.runtime.registry.queued = Wait::Waiting;
  assert_eq!(diff.model, diff.runtime, "the waiter on classic creation missed the unwind notification");

  let steps =
    single_run(include_str!("extension_registry_skip_unwind_notification_traces.json"), "unwoundRegistrationTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.queued, Wait::Notified);
  diff.runtime.registry.queued = Wait::Waiting;
  assert_eq!(diff.model, diff.runtime, "the waiter missed the unwind notification");
}

fn reject_waiter(fixture: &str, run: &str, action: &str) {
  let mut diff = reject(single_run(fixture, run), action);
  assert_eq!(diff.runtime.registry.queued, Wait::Waiting);
  assert_eq!(diff.runtime.registry.contender, Reply::None);
  diff.runtime.registry.queued = Wait::None;
  diff.runtime.registry.contender = Reply::InProgress;
  assert_eq!(diff.model, diff.runtime, "the model refused the waiter");
}

fn reject_broken_reentry() {
  let steps = single_run(
    include_str!("extension_registry_skip_reentry_notification_traces.json"),
    "reentryFailureWakesWaiterTest",
  );
  let mut diff = reject(steps, "reenter");
  assert_eq!(diff.runtime.registry.queued, Wait::Notified);
  assert_eq!(diff.runtime.registry.owner, Reply::None);
  diff.runtime.registry.queued = Wait::Waiting;
  assert_eq!(diff.model, diff.runtime, "re-entry must notify the waiter before the factory returns");

  let steps = single_run(
    include_str!("extension_registry_overwrite_reentry_failure_traces.json"),
    "reentryFailureWakesWaiterTest",
  );
  let mut diff = reject(steps, "complete(true)");
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(2));
  assert_eq!(diff.runtime.registry.owner, Reply::InitError(2));
  diff.runtime.registry.entry = Entry::Ready(1);
  assert_eq!(diff.model, diff.runtime, "the factory result must preserve the published re-entry failure");
}

fn reject_foreign_coordinator() {
  let steps = single_run(
    include_str!("extension_registry_accept_foreign_coordinator_traces.json"),
    "foreignCoordinatorRegistrationTest",
  );
  let mut diff = reject(steps, "registerCoordinator(false)");
  assert_eq!(diff.runtime.registry.owner, Reply::InitError(3));
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(3));
  diff.runtime.registry.owner = Reply::Instance(1);
  diff.runtime.registry.entry = Entry::Ready(1);
  assert_eq!(diff.model, diff.runtime, "a foreign coordinator must not be published as success");
}

fn reject_broken_wasm() {
  let repeated = single_run(include_str!("extension_registry_wasm_collect_twice_traces.json"), "wasmRepeatedTest");
  let mut diff = reject(repeated, "collect(2)");
  assert_eq!(diff.frame, 3);
  assert_eq!(diff.runtime.wasm.collected, [2, 1]);
  diff.runtime.wasm.collected.push(2);
  assert_eq!(diff.model, diff.runtime);

  let early = single_run(include_str!("extension_registry_wasm_early_id_traces.json"), "wasmLostTest");
  let mut diff = reject(early, "validateWasm");
  assert_eq!(diff.frame, 3);
  assert_eq!(diff.runtime.wasm.result, "rejected");
  assert!(diff.runtime.wasm.evaluated.is_empty());
  diff.runtime.wasm.evaluated.push(1);
  assert_eq!(diff.model, diff.runtime);
}
