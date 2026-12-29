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

//! What a panic is called after it has gone through a supervisor of another
//! failure type (#2580).
//!
//! `AbstractSupervisor` catches only the class it handles, so any other
//! `Throwable` leaves it unchanged (Pekko v2.0.0 `Supervision.scala:148-151`,
//! `:166-170`). The parent then logs the exception's own `getMessage`, and its
//! `ChildFailed` carries the same exception (`ActorAdapter.scala:94-100`,
//! `:236-261`, `:272-277`).

use std::{
  any::{type_name, Any},
  error::Error as StdError,
  fmt, mem,
  panic::panic_any,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::{FailureCause, FailureDescriptions},
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// A type the setup of the system lists.
#[derive(Debug)]
struct Listed;

impl fmt::Display for Listed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("listed")
  }
}

/// A type no setup lists.
#[derive(Debug)]
struct Unlisted;

/// The type the supervisors handle, which no actor here fails with.
#[derive(Debug)]
struct Handled;

#[derive(Clone, Copy, Debug)]
enum Hook {
  Start,
  Message,
  Signal,
  Unstash,
}

const HOOKS: [Hook; 4] = [Hook::Start, Hook::Message, Hook::Signal, Hook::Unstash];

#[derive(Clone, Copy, Debug)]
enum Supervisor {
  Resume,
  Restart,
  Stop,
  Nested,
}

const SUPERVISORS: [Supervisor; 4] = [Supervisor::Resume, Supervisor::Restart, Supervisor::Stop, Supervisor::Nested];

/// The text and the name of the type of a failure.
type Description = (Option<String>, Option<String>);

/// What the parent's `ChildFailed` carries: the text, the name of the type if
/// it has one, and the type of the value, which `case _: T` would match.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Failed {
  text: Option<String>,
  named: Option<String>,
  is: Option<&'static str>,
}

impl Failed {
  fn of(cause: &FailureCause) -> Self {
    let types = [
      (cause.is::<Listed>(), type_name::<Listed>()),
      (cause.is::<Unlisted>(), type_name::<Unlisted>()),
      (cause.is::<Box<dyn StdError + Send + Sync>>(), type_name::<Box<dyn StdError + Send + Sync>>()),
      (cause.is::<&'static str>(), type_name::<&'static str>()),
    ];
    Self {
      text: cause.message().map(str::to_owned),
      named: cause.cause_type().map(str::to_owned),
      is: types.into_iter().find_map(|(is, name)| is.then_some(name)),
    }
  }
}

/// What the system logs and what the parent gets.
#[derive(Debug, Default, PartialEq, Eq)]
struct Reported {
  logged: Vec<Description>,
  child_failed: Vec<Failed>,
}

fn failing(hook: Hook, raise: fn()) -> Behavior<()> {
  match hook {
    | Hook::Start => Behaviors::setup(move |_ctx| {
      raise();
      Behaviors::empty()
    }),
    | Hook::Message => Behaviors::receive_message(move |()| {
      raise();
      Behaviors::same()
    }),
    | Hook::Signal => Behaviors::setup(move |ctx| {
      let child = ctx.spawn_anonymous(Behaviors::receive_message(|()| Behaviors::stopped()));
      ctx.watch(&child);
      Behaviors::receive_with_signal(
        move |_ctx, ()| {
          child.tell(());
          Behaviors::same()
        },
        move |_ctx, signal| {
          if matches!(signal, Signal::Terminated(_)) {
            raise();
          }
          Behaviors::same()
        },
      )
    }),
    | Hook::Unstash => Behaviors::with_stash(1, move |stash| {
      Behaviors::receive(move |ctx, ()| {
        stash.stash(());
        stash.unstash_all(
          ctx,
          Behaviors::receive_message(move |()| {
            raise();
            Behaviors::same()
          }),
        )
      })
    }),
  }
}

fn supervised(behavior: Behavior<()>, supervisor: Supervisor) -> Behavior<()> {
  let supervise = Behaviors::supervise(behavior);
  match supervisor {
    | Supervisor::Resume => supervise.on_failure::<Handled>(SupervisorStrategy::resume()),
    | Supervisor::Restart => supervise.on_failure::<Handled>(SupervisorStrategy::restart()),
    | Supervisor::Stop => supervise.on_failure::<Handled>(SupervisorStrategy::stop()),
    | Supervisor::Nested => {
      supervised(supervise.on_failure::<Handled>(SupervisorStrategy::resume()), Supervisor::Restart)
    },
  }
}

/// Fails a child of a watching parent in `hook`, and returns how the failure
/// is reported.
fn report(hook: Hook, supervisor: Option<Supervisor>, raise: fn()) -> Reported {
  let setup = ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<Listed>());
  let kit = ActorTestKit::with_setup("UnmatchedPanicDescription", setup);
  let reported = Arc::new(Mutex::new(Reported::default()));
  let classic = kit.system().classic();
  let record = Arc::clone(&reported);
  let listener = classic.downgrade().function_ref("errors", move |_: Option<&ClassicActorRef>, event: Message| {
    if let Some(error) = event.downcast_ref::<Error>() {
      let logged = (error.message().map(str::to_owned), error.cause_name().map(str::to_owned));
      record.lock().expect("record").logged.push(logged);
    }
  });
  assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
  let record = Arc::clone(&reported);
  let parent = kit.spawn(Behaviors::setup(move |_ctx| {
    let record = Arc::clone(&record);
    Behaviors::receive_with_signal(
      move |ctx, ()| {
        let behavior = failing(hook, raise);
        let child = ctx.spawn_anonymous(match supervisor {
          | Some(supervisor) => supervised(behavior, supervisor),
          | None => behavior,
        });
        ctx.watch(&child);
        child.tell(());
        Behaviors::same()
      },
      move |_ctx, signal| {
        if let Signal::ChildFailed(failed) = signal {
          record.lock().expect("record").child_failed.push(Failed::of(failed.cause()));
        }
        Behaviors::same()
      },
    )
  }));
  parent.tell(());
  classic.downgrade().run_until_idle();
  let reported = mem::take(&mut *reported.lock().expect("record"));
  assert_eq!(reported.logged.len(), 1, "{hook:?} under {supervisor:?}: {reported:?}");
  assert_eq!(reported.child_failed.len(), 1, "{hook:?} under {supervisor:?}: {reported:?}");
  reported
}

/// Every combination of hook and supervisor whose report differs from the one
/// without a supervisor.
fn changed_by_a_supervisor(raise: fn()) -> Vec<String> {
  let mut changed = Vec::new();
  for hook in HOOKS {
    let plain = report(hook, None, raise);
    for supervisor in SUPERVISORS {
      let through = report(hook, Some(supervisor), raise);
      if through != plain {
        changed.push(format!("{hook:?} under {supervisor:?}: {through:?} instead of {plain:?}"));
      }
    }
  }
  changed
}

#[test]
fn a_listed_panic_keeps_its_text_and_type_through_a_supervisor_of_another_type() {
  let own = (Some(String::from("listed")), Some(type_name::<Listed>().to_owned()));
  let reported = report(Hook::Message, Some(Supervisor::Restart), || panic_any(Listed));
  let failed = Failed { text: Some(String::from("listed")), named: None, is: Some(type_name::<Listed>()) };
  assert_eq!(reported, Reported { logged: vec![own], child_failed: vec![failed] });
  assert_eq!(changed_by_a_supervisor(|| panic_any(Listed)), Vec::<String>::new());
}

#[test]
fn an_unlisted_panic_has_no_text_through_a_supervisor_of_another_type() {
  let erased = (None, Some(type_name::<Box<dyn Any + Send>>().to_owned()));
  let reported = report(Hook::Message, Some(Supervisor::Restart), || panic_any(Unlisted));
  let failed = Failed { is: Some(type_name::<Unlisted>()), ..Failed::default() };
  assert_eq!(reported, Reported { logged: vec![erased], child_failed: vec![failed] });
  assert_eq!(changed_by_a_supervisor(|| panic_any(Unlisted)), Vec::<String>::new());
}

#[test]
fn a_boxed_error_keeps_its_text_through_a_supervisor_of_another_type() {
  let raise = || panic_any(Box::<dyn StdError + Send + Sync>::from("boxed error"));
  assert_eq!(changed_by_a_supervisor(raise), Vec::<String>::new());
}

// A plain text was never lost: `on_failure` reads it when it catches the panic.
#[test]
fn a_text_panic_keeps_its_text_through_a_supervisor_of_another_type() {
  assert_eq!(changed_by_a_supervisor(|| panic_any("text")), Vec::<String>::new());
}
