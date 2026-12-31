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

use fraktor_actor_kernel::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Error, LogEvent, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_actor_typed_kernel::stash::StashBuffer;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::{Deserialize, Serialize};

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
}

impl Logger {
  pub(crate) const ALL: [Self; 2] = [Self::StandardOut, Self::DefaultActor];

  fn setup(self) -> LoggersSetup {
    match self {
      | Self::StandardOut => LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]),
      | Self::DefaultActor => LoggersSetup::defaults(),
    }
  }
}

/// What goes wrong beside the failure itself.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Faults {
  pub(crate) logger_panics: bool,
  pub(crate) drop_panics: bool,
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

  /// Makes the value of a failure. When the failure is logged `at_site`, the filter is asked for
  /// it next, and panics if `faults` say so.
  fn failure(&self, faults: Faults, at_site: bool) -> Failure {
    self.with(|journal| {
      journal.raised += 1;
      journal.awaits_log = at_site;
      journal.is_armed = at_site && faults.logger_panics;
    });
    Failure { notes: self.clone(), is_brittle: faults.drop_panics }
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

/// The value that a failing behavior panics with.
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
  Ping,
}

/// The actor that fails.
#[derive(Clone)]
struct Failing {
  site: Site,
  faults: Faults,
  notes: Notes,
}

impl Failing {
  fn behavior(self) -> Behavior<Order> {
    let site = self.site;
    site.supervise(Behaviors::with_stash(1, move |stash| {
      let failing = self.clone();
      Behaviors::setup(move |ctx| failing.start(ctx, &stash))
    }))
  }

  fn start(&self, ctx: &mut dyn ActorContext<Order>, stash: &StashBuffer<Order>) -> Behavior<Order> {
    let start = self.notes.with(|journal| {
      journal.starts += 1;
      journal.starts
    });
    match (self.site, start) {
      | (Site::FirstStart, 1) | (Site::LaterStart, 2) => panic_any(self.notes.failure(self.faults, true)),
      | (Site::PreRestartOfStart, 2) => {
        stash.stash(Order::Fail);
        stash.unstash_all(ctx, self.running(true))
      },
      | _ => self.running(self.site == Site::PreRestart && start == 1),
    }
  }

  fn running(&self, fails_at_pre_restart: bool) -> Behavior<Order> {
    let (failing, signalled) = (self.clone(), self.clone());
    Behaviors::receive_with_signal(
      move |ctx: &mut dyn ActorContext<Order>, order| {
        match order {
          | Order::Fail if failing.site == Site::LogsItself => {
            let failure = ActorError::from_panic_payload(Box::new(failing.notes.failure(failing.faults, true)));
            ctx.log().error_with_cause(LOGGED_BY_ITSELF, FailureCause::from(failure));
          },
          | Order::Fail => panic_any(failing.notes.failure(failing.faults, failing.site.is_at_message())),
          | Order::Ping => failing.notes.with(|journal| journal.answers += 1),
        }
        Behaviors::same()
      },
      move |_, signal| {
        if fails_at_pre_restart && matches!(signal, Signal::PreRestart) {
          panic_any(signalled.notes.failure(signalled.faults, true));
        }
        Behaviors::same()
      },
    )
  }
}

/// What the parent of the failing actor is told.
#[derive(Clone, Copy)]
enum ToParent {
  Spawn(Site, Faults),
  Ping,
}

/// Spawns the failing actor into `child`, watches it, and answers a ping itself.
fn parent(notes: Notes, child: Arc<Mutex<Option<ActorRef<Order>>>>) -> Behavior<ToParent> {
  let ends = notes.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<ToParent>, message| {
      match message {
        | ToParent::Spawn(site, faults) => {
          let failing = ctx.spawn(Failing { site, faults, notes: notes.clone() }.behavior(), "failing");
          ctx.watch(&failing);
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
    Self { kit, parent, child, notes }
  }

  /// Lets every actor handle what waits for it.
  fn run(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  pub(crate) fn spawn(&self, site: Site, faults: Faults) {
    self.parent.tell(ToParent::Spawn(site, faults));
    self.run();
  }

  /// Sends the message that makes the behavior fail.
  pub(crate) fn fail(&self) {
    self.tell(Order::Fail);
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
    let failure = ActorError::from_panic_payload(Box::new(self.notes.failure(faults, true)));
    self.kit.system().log().log(LogLevel::Error, LOGGED_BY_ITSELF, Some(FailureCause::from(failure)), None);
  }
}
