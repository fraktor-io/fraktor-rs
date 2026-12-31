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

//! A typed actor whose failures may panic as they are dropped, in a system whose logging filter may
//! panic when a failure is logged (#3944). The test drives the system on its own thread.

use std::mem;
use std::panic::panic_any;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Error, LogEvent, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, FailureCause};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::classic::ClassicActorRefOps;
use fraktor_actor_typed_kernel::adapter::typed::TypedActorContextOps;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_actor_typed_kernel::stash::StashBuffer;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;
use serde::{Deserialize, Serialize};

use crate::failed_restarts::{FailedRestarts, FAILURES};
use crate::typed_failure_log_drop_mbt_test::Site;

const LOGGER_PANIC: &str = "the logger panics (expected)";
const LOGGED_BY_ITSELF: &str = "logged by the behavior itself";

/// The logger that the system has.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Logger {
  /// Prints the event where it is published, and only borrows it.
  StandardOut,
  /// The one of the default settings: an actor that lets go of the event once it has printed it,
  /// when the supervisor is long done with the failure.
  DefaultActor,
  /// The strategy of the supervisor has logging disabled. What is logged all the same goes to the
  /// standard output.
  Disabled,
}

impl Logger {
  pub(crate) const ALL: [Self; 3] = [Self::StandardOut, Self::DefaultActor, Self::Disabled];

  /// Returns whether the failure at `site` reaches the logger. The strategy has no say in a failure
  /// at `PreRestart` (`Supervision.scala:348-351`), nor in one that the behavior logs.
  pub(crate) const fn hears(self, site: Site) -> bool {
    !matches!(self, Self::Disabled) || matches!(site, Site::PreRestart | Site::PreRestartOfStart | Site::LogsItself)
  }

  fn setup(self) -> LoggersSetup {
    match self {
      | Self::StandardOut | Self::Disabled => {
        LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()])
      },
      | Self::DefaultActor => LoggersSetup::defaults(),
    }
  }
}

/// What the drop of a failure does.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Drops {
  Quiet,
  Panics,
  /// The failure is an error with a cause, which has a cause as well. The drop of each panics.
  EachCausePanics,
  /// The failure is the one of a Classic actor whose restart has failed twice. The drop of each
  /// failure in it panics.
  EachRestartPanics,
}

impl Drops {
  /// What the drop of an error of a typed behavior does.
  pub(crate) const OF_ERRORS: [Self; 3] = [Self::Quiet, Self::Panics, Self::EachCausePanics];

  /// Returns what the drop of a failure at `site` may do. A typed behavior fails with an error, but
  /// it may log any failure that it was told of.
  pub(crate) fn at(site: Site) -> Vec<Self> {
    let of_restarts = (site == Site::LogsItself).then_some(Self::EachRestartPanics);
    Self::OF_ERRORS.into_iter().chain(of_restarts).collect()
  }
}

/// What goes wrong beside the failure itself.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Faults {
  pub(crate) logger_panics: bool,
  pub(crate) drops: Drops,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(crate) enum Life {
  #[default]
  NotStarted,
  Running,
  Stopped,
}

/// What the actor, the log and the drops have shown.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Observed {
  pub(crate) life: Life,
  pub(crate) starts: u32,
  /// The values of the failures, one for each failure and each cause.
  pub(crate) raised: u32,
  pub(crate) dropped: u32,
  /// The failures that reached the log where the walk wants them logged.
  pub(crate) logged: u32,
  /// The errors that tell of the panic of the logger.
  pub(crate) logger_failures: u32,
  pub(crate) others_run: bool,
}

#[derive(Default)]
struct Journal {
  starts: u32,
  raised: u32,
  dropped: u32,
  logged: u32,
  logger_failures: u32,
  is_stopped: bool,
  /// The next failure that is logged is the one of the site.
  awaits_log: bool,
  /// The filter panics at the next question.
  is_armed: bool,
  answers: u32,
  answers_of_others: u32,
}

#[derive(Clone, Default)]
struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  /// Says whether the logger hears of the next failure. The filter is asked for it then, and panics
  /// if `faults` say so.
  fn expect_failure(&self, faults: Faults, is_heard: bool) {
    self.with(|journal| {
      journal.awaits_log = is_heard;
      journal.is_armed = is_heard && faults.logger_panics;
    });
  }

  /// Makes one value of a failure.
  fn value(&self, faults: Faults) -> Failure {
    self.with(|journal| journal.raised += 1);
    Failure { notes: self.clone(), is_brittle: faults.drops != Drops::Quiet }
  }

  /// Lets a Classic actor fail with a value for each failure, which count when they are taken.
  fn failed_restarts(&self, last: Directive) -> FailedRestarts {
    let notes = self.clone();
    let raise = move || ActorError::from_panic_payload(Box::new(Failure { notes: notes.clone(), is_brittle: true }));
    FailedRestarts::new(raise, last)
  }

  /// Hands over the failure of the last one of `restarts`.
  fn take(&self, restarts: &FailedRestarts) -> FailureCause {
    self.with(|journal| journal.raised += FAILURES);
    restarts.take()
  }

  /// Makes a failure of all its values.
  fn error(&self, faults: Faults) -> ActorError {
    let value = || ActorError::from_panic_payload(Box::new(self.value(faults)));
    match faults.drops {
      | Drops::Quiet | Drops::Panics => value(),
      | Drops::EachCausePanics => value().with_cause(value().with_cause(value())),
      | Drops::EachRestartPanics => panic!("a failed restart is no error of a behavior"),
    }
  }

  /// Makes a failure that is logged and that nobody has raised, or takes the one of `restarts`.
  fn logged_failure(&self, faults: Faults, restarts: Option<&FailedRestarts>) -> FailureCause {
    restarts.map_or_else(|| FailureCause::from(self.error(faults)), |restarts| self.take(restarts))
  }

  fn note_error(&self, text: &str) {
    let tells_of_failure =
      text.starts_with("Supervisor ") || text == "failure during PreRestart" || text == LOGGED_BY_ITSELF;
    self.with(|journal| {
      if tells_of_failure {
        journal.logged += u32::from(mem::take(&mut journal.awaits_log));
      } else {
        journal.logger_failures += u32::from(text.contains(LOGGER_PANIC));
      }
    });
  }
}

/// One value of the failure of a behavior.
struct Failure {
  notes: Notes,
  is_brittle: bool,
}

impl Drop for Failure {
  fn drop(&mut self) {
    self.notes.with(|journal| journal.dropped += 1);
    assert!(!self.is_brittle, "the drop of the failure panics (expected)");
  }
}

impl LoggingFilter for Notes {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    let is_armed = self.with(|journal| mem::take(&mut journal.is_armed));
    assert!(!is_armed, "{LOGGER_PANIC}");
    true
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }
}

#[derive(Clone, Copy)]
enum Order {
  Fail,
  /// Lets a message adapter of the actor fail.
  FailToAdapt,
  Ping,
}

/// The actor that fails.
#[derive(Clone)]
struct Failing {
  site: Site,
  logger: Logger,
  faults: Faults,
  notes: Notes,
  /// Where a failure comes from that the behavior logs and has not raised itself.
  restarts: Option<FailedRestarts>,
}

impl Failing {
  fn behavior(self) -> Behavior<Order> {
    let (site, logger) = (self.site, self.logger);
    let behavior = Behaviors::with_stash(1, move |stash| {
      let failing = self.clone();
      Behaviors::try_setup(move |ctx| failing.start(ctx, &stash))
    });
    site.supervise(behavior, logger != Logger::Disabled)
  }

  /// Fails as `faults` say: an error with causes is returned, and a single value is a panic.
  fn fail<R>(&self, at_site: bool) -> Result<R, ActorError> {
    self.notes.expect_failure(self.faults, at_site && self.logger.hears(self.site));
    match self.faults.drops {
      | Drops::Quiet | Drops::Panics => panic_any(self.notes.value(self.faults)),
      | Drops::EachCausePanics | Drops::EachRestartPanics => Err(self.notes.error(self.faults)),
    }
  }

  fn start(
    &self,
    ctx: &mut dyn ActorContext<Order>,
    stash: &StashBuffer<Order>,
  ) -> Result<Behavior<Order>, ActorError> {
    let start = self.notes.with(|journal| {
      journal.starts += 1;
      journal.starts
    });
    match (self.site, start) {
      | (Site::FirstStart, 1) | (Site::LaterStart, 2) => self.fail(true),
      | (Site::PreRestartOfStart, 2) => {
        stash.stash(Order::Fail);
        stash.try_unstash_all(ctx, self.running(true))
      },
      | _ => Ok(self.running(self.site == Site::PreRestart && start == 1)),
    }
  }

  fn running(&self, fails_at_pre_restart: bool) -> Behavior<Order> {
    let (failing, signalled) = (self.clone(), self.clone());
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Order>, order| {
        match order {
          | Order::Fail if failing.site == Site::LogsItself => {
            failing.notes.expect_failure(failing.faults, true);
            let failure = failing.notes.logged_failure(failing.faults, failing.restarts.as_ref());
            ctx.log().error_with_cause(LOGGED_BY_ITSELF, failure);
          },
          | Order::Fail => return failing.fail(failing.site.is_at_message()),
          | Order::FailToAdapt => {
            let adapting = failing.clone();
            let adapter = ctx.message_adapter(move |()| match adapting.fail(true) {
              | Ok(order) => order,
              | Err(error) => panic_any(error),
            });
            adapter.tell(());
          },
          | Order::Ping => failing.notes.with(|journal| journal.answers += 1),
        }
        Ok(Behaviors::same())
      },
      move |_, signal| {
        if fails_at_pre_restart && matches!(signal, Signal::PreRestart) {
          return signalled.fail(true);
        }
        // An adaption failure that is not handled here goes to the supervisor.
        let is_handled = signalled.site == Site::LogsItself;
        Ok(if is_handled { Behaviors::same() } else { Behaviors::unhandled() })
      },
    )
  }
}

/// Where the failure comes from that reaches an actor while it waits for its restart.
#[derive(Clone, Copy, Debug)]
pub(crate) enum WhileWaiting {
  ChildFails,
  MessageAdapterFails,
}

/// What the parent of the failing actor is told.
#[derive(Clone)]
enum ToParent {
  Spawn { failing: Box<Failing>, is_watched: bool },
  Ping,
}

/// Spawns the failing actor into `child`, watches it if told so, and answers a ping itself.
fn parent(notes: Notes, child: Arc<Mutex<Option<ActorRef<Order>>>>) -> Behavior<ToParent> {
  let ends = notes.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<ToParent>, message| {
      match message {
        | ToParent::Spawn { failing, is_watched } => {
          let failing = ctx.spawn(failing.behavior(), "failing");
          if is_watched {
            ctx.watch(&failing);
          }
          child.lock().expect("no panic holds the child").replace(failing);
        },
        | ToParent::Ping => notes.with(|journal| journal.answers_of_others += 1),
      }
      Behaviors::same()
    },
    move |_, signal| {
      if matches!(signal, Signal::Terminated(_) | Signal::ChildFailed(_)) {
        ends.with(|journal| journal.is_stopped = true);
      }
      Behaviors::same()
    },
  )
}

/// A system of its own for one failing actor.
pub(crate) struct Scene {
  kit: ActorTestKit,
  logger: Logger,
  parent: ActorRef<ToParent>,
  child: Arc<Mutex<Option<ActorRef<Order>>>>,
  notes: Notes,
}

impl Scene {
  pub(crate) fn new(logger: Logger) -> Self {
    let notes = Notes::default();
    let filter = notes.clone();
    let setup = ActorSystemSetup::empty()
      .with_setup(LoggingFilterSetup::new(move |_stream| Arc::new(filter.clone())))
      .with_setup(logger.setup());
    let kit = ActorTestKit::with_setup("FailureLog", setup);
    let classic = kit.system().classic();
    let seen = notes.clone();
    let listener = classic.downgrade().function_ref("errors", move |_, message| {
      if let Some(text) = message.downcast_ref::<Error>().and_then(|error| error.message()) {
        seen.note_error(text);
      }
    });
    assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let child = Arc::default();
    let parent = kit.spawn(parent(notes.clone(), Arc::clone(&child)));
    Self { kit, logger, parent, child, notes }
  }

  /// Lets every actor handle what waits for it.
  fn run(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  /// Spawns an actor that its parent watches.
  pub(crate) fn spawn(&self, site: Site, faults: Faults) {
    self.spawn_as(site, faults, true);
  }

  /// Spawns an actor of whose failure its parent is not told.
  pub(crate) fn spawn_unwatched(&self, site: Site, faults: Faults) {
    self.spawn_as(site, faults, false);
  }

  /// Spawns an actor below the system, which stops itself instead of handing its failure on.
  pub(crate) fn spawn_below_the_system(&self, site: Site, faults: Faults) {
    let failing = self.failing(site, faults);
    let failing = self.kit.system().system_actor_of(failing.behavior(), "failing").expect("the system runs");
    self.child.lock().expect("no panic holds the child").replace(failing);
    self.run();
  }

  /// Spawns an actor below the system, whose first `setup` fails and which stops then.
  pub(crate) fn spawn_that_never_starts(&self, faults: Faults) {
    let failing = self.failing(Site::Stops, faults);
    let setup = Behaviors::try_setup(move |_: &mut dyn ActorContext<Order>| failing.fail(true));
    let behavior = Site::Stops.supervise(setup, self.logger != Logger::Disabled);
    self.kit.system().system_actor_of(behavior, "failing").expect("the system runs");
    self.run();
  }

  fn spawn_as(&self, site: Site, faults: Faults, is_watched: bool) {
    self.parent.tell(ToParent::Spawn { failing: Box::new(self.failing(site, faults)), is_watched });
    self.run();
  }

  fn failing(&self, site: Site, faults: Faults) -> Failing {
    Failing { site, logger: self.logger, faults, notes: self.notes.clone(), restarts: self.restarts(faults) }
  }

  /// Runs a Classic actor whose restarts fail, if `faults` want its failure. Nobody but the test
  /// holds that failure then.
  fn restarts(&self, faults: Faults) -> Option<FailedRestarts> {
    let restarts = (faults.drops == Drops::EachRestartPanics).then(|| self.notes.failed_restarts(Directive::Stop))?;
    let system = self.kit.system().classic().downgrade();
    let parent = system.system_actor_of(restarts.props(), "restarts").expect("the system runs");
    self.run();
    // The cell of the parent keeps the failure of its child until its next message.
    parent.tell(Message::new(()), parent.no_sender());
    self.run();
    Some(restarts)
  }

  /// Spawns a typed actor that watches a Classic child, which escalates the failure of an actor whose
  /// restarts have failed. The typed actor keeps nothing of the failure behind `ChildFailed`.
  pub(crate) fn watch_failed_restarts(&self) {
    let restarts = self.notes.failed_restarts(Directive::Escalate);
    let (child, notes) = (restarts.props(), self.notes.clone());
    self.kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let child = ctx.actor_of(child.clone()).expect("the kernel starts a Classic child");
      ctx.watch::<()>(&child.to_typed());
      let (restarts, notes) = (restarts.clone(), notes.clone());
      Behaviors::receive_with_signal(
        |_, ()| Behaviors::same(),
        move |_, signal| {
          // The kernel is done with the failure now, so the actor holds it alone behind this drop.
          if matches!(signal, Signal::ChildFailed(_)) {
            drop(notes.take(&restarts));
          }
          Behaviors::same()
        },
      )
    }));
    self.run();
  }

  /// Lets a failure reach an actor whose supervisor waits before it restarts the actor, and stops
  /// the actor then. The supervisor keeps the signal of the failure until the end.
  pub(crate) fn fail_while_waiting(&self, failure: WhileWaiting, faults: Faults) {
    let (failing, adapters) = (self.failing(Site::Stops, faults), Arc::new(Mutex::new(None)));
    let (child, adapter) = (Arc::clone(&self.child), Arc::clone(&adapters));
    let waiting = Behaviors::setup(move |ctx: &mut dyn ActorContext<Order>| {
      let spawned = ctx.spawn(failing.clone().behavior(), "failing");
      ctx.watch(&spawned);
      child.lock().expect("no panic holds the child").replace(spawned);
      let adapting = failing.clone();
      let adapts = move |()| adapting.fail(false).unwrap_or_else(|error: ActorError| panic_any(error));
      adapter.lock().expect("no panic holds the adapter").replace(ctx.message_adapter(adapts));
      Behaviors::receive(|_, _| panic!("the actor fails, and waits for its restart (expected)"))
    });
    let long = Duration::from_secs(3600);
    let strategy = SupervisorStrategy::restart_with_backoff(long, long, 0.0).with_stop_children(false);
    let waiting = self.kit.spawn(Behaviors::supervise(waiting).on_failure_any(strategy));
    self.run();
    waiting.tell(Order::Fail);
    self.run();
    match failure {
      | WhileWaiting::ChildFails => self.fail(),
      | WhileWaiting::MessageAdapterFails => {
        let adapter: Option<ActorRef<()>> = adapters.lock().expect("no panic holds the adapter").take();
        adapter.expect("the actor has started").tell(());
        self.run();
      },
    }
    let kept = self.notes.with(|journal| journal.raised - journal.dropped);
    assert_ne!(kept, 0, "{failure:?}: the supervisor keeps the failure");
    self.kit.stop(&waiting);
    self.run();
  }

  /// Runs a supervised behavior in a [`BehaviorTestKit`], which keeps what the supervisor logs, and
  /// lets go of the log then.
  pub(crate) fn log_to_a_behavior_test_kit(&self, faults: Faults) {
    let mut kit = BehaviorTestKit::new(self.failing(Site::Resumes, faults).behavior());
    kit.run(Order::Fail);
    kit.run(Order::Fail);
    assert_eq!(kit.log_entries().len(), if self.logger.hears(Site::Resumes) { 2 } else { 0 });
    kit.clear_log();
  }

  /// Sends the message that makes the behavior fail.
  pub(crate) fn fail(&self) {
    self.tell(Order::Fail);
  }

  /// Sends the message that makes a message adapter of the behavior fail.
  pub(crate) fn fail_to_adapt(&self) {
    self.tell(Order::FailToAdapt);
  }

  fn tell(&self, order: Order) {
    if let Some(child) = &*self.child.lock().expect("no panic holds the child") {
      child.tell(order);
    }
    self.run();
  }

  /// Returns what has been seen, and asks the actor and its parent whether they still answer.
  pub(crate) fn observe(&self) -> Observed {
    self.notes.with(|journal| (journal.answers, journal.answers_of_others) = (0, 0));
    self.tell(Order::Ping);
    self.parent.tell(ToParent::Ping);
    self.run();
    self.notes.with(|journal| Observed {
      life: match (journal.is_stopped, journal.answers) {
        | (true, 0) => Life::Stopped,
        | (false, 1) => Life::Running,
        | (false, 0) => Life::NotStarted,
        | (is_stopped, answers) => panic!("stopped: {is_stopped}, answers: {answers}"),
      },
      starts: journal.starts,
      raised: journal.raised,
      dropped: journal.dropped,
      logged: journal.logged,
      logger_failures: journal.logger_failures,
      others_run: journal.answers_of_others == 1,
    })
  }

  /// Logs a failure through the logger of the system instead of the one of an actor.
  pub(crate) fn log_at_the_system(&self, faults: Faults) {
    let failure = self.notes.logged_failure(faults, self.restarts(faults).as_ref());
    self.notes.expect_failure(faults, true);
    self.kit.system().log().log(LogLevel::Error, LOGGED_BY_ITSELF, Some(failure), None);
  }
}
