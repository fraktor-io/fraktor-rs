// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Marshal condition 4 proof (#2196 / #2191): proves that under a `no_std`
//! execution host with `catcher = None` (`NoopExecutionHost` / `LocalBoundary`):
//! 1. Typed `Behaviors::supervise(...).on_failure::<E>` works across all 4
//!    strategies (`resume`, `stop`, `restart`, `restart_with_backoff`),
//!    type-mismatch escalation, and `DeathPactException` recovery.
//! 2. Classic `Actor` works across all 5 lifecycle hooks (`pre_start`,
//!    `receive`, `pre_restart`, `post_restart`, `post_stop_with_context`)
//!    when returning `Err(ActorError)`.

extern crate alloc;

use alloc::{format, string::String, sync::Arc, vec::Vec};
use core::{
  error::Error,
  fmt,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy as ClassicStrategy},
    Actor, ActorContext as ClassicContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_typed::{
  actor_ref::ActorRef as TypedActorRef,
  actor_system::ActorSystem as TypedActorSystem,
  behavior::{Behaviors, DeathPactException, Signal, SupervisorStrategy},
  context::ActorContext as TypedContext,
};
use no_std_reentry_verify::LocalBoundary;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
#[derive(Debug)]
struct DomainErr(&'static str);

impl fmt::Display for DomainErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for DomainErr {}

#[derive(Debug)]
struct OtherErr;

impl fmt::Display for OtherErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("OtherErr")
  }
}

impl Error for OtherErr {}

#[test]
fn no_std_typed_on_failure_all_four_strategies_and_death_pact_work_without_catcher() {
  // 1. Resume
  {
    let starts = Arc::new(AtomicUsize::new(0));
    let replies = Arc::new(spin::Mutex::new(Vec::<String>::new()));
    let starts_c = Arc::clone(&starts);
    let replies_c = Arc::clone(&replies);

    let guardian = Behaviors::supervise(Behaviors::setup(move |_ctx| {
      let gen = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
      let replies_m = Arc::clone(&replies_c);
      Behaviors::try_receive(move |_c, msg: &'static str| match msg {
        | "fail" => Err(ActorError::from(DomainErr("resume-boom"))),
        | "ping" => {
          replies_m.lock().push(format!("ok-{gen}"));
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::same()),
      })
    }))
    .on_failure::<DomainErr>(SupervisorStrategy::resume());

    let mut typed = TypedActorSystem::new(guardian, "no-std-typed-resume", Arc::new(LocalBoundary));
    typed.tell("fail");
    typed.tell("ping");
    typed.run_until_idle();
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(*replies.lock(), alloc::vec!["ok-1".to_string()]);
  }

  // 2. Restart (with PreRestart + with_limit)
  {
    let starts = Arc::new(AtomicUsize::new(0));
    let pre_restarts = Arc::new(AtomicUsize::new(0));
    let replies = Arc::new(spin::Mutex::new(Vec::<String>::new()));
    let starts_c = Arc::clone(&starts);
    let pre_c = Arc::clone(&pre_restarts);
    let replies_c = Arc::clone(&replies);

    let guardian = Behaviors::supervise(Behaviors::setup(move |_ctx| {
      let gen = starts_c.fetch_add(1, Ordering::SeqCst) + 1;
      let pre_s = Arc::clone(&pre_c);
      let replies_m = Arc::clone(&replies_c);
      Behaviors::try_receive_with_signal(
        move |_c, msg: &'static str| match msg {
          | "fail" => Err(ActorError::from(DomainErr("restart-boom"))),
          | "ping" => {
            replies_m.lock().push(format!("gen-{gen}"));
            Ok(Behaviors::same())
          },
          | _ => Ok(Behaviors::same()),
        },
        move |_c, sig| {
          if matches!(sig, Signal::PreRestart) {
            pre_s.fetch_add(1, Ordering::SeqCst);
          }
          Ok(Behaviors::same())
        },
      )
    }))
    .on_failure::<DomainErr>(SupervisorStrategy::restart().with_limit(2, Duration::from_secs(60)));

    let mut typed = TypedActorSystem::new(guardian, "no-std-typed-restart", Arc::new(LocalBoundary));
    typed.tell("fail");
    typed.tell("ping");
    typed.run_until_idle();
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    assert_eq!(pre_restarts.load(Ordering::SeqCst), 1);
    assert_eq!(*replies.lock(), alloc::vec!["gen-2".to_string()]);
  }

  // 3. Stop + ChildFailed delivery to parent + type mismatch escalation
  {
    let child_failed_seen = Arc::new(AtomicBool::new(false));
    let mismatch_failed_seen = Arc::new(AtomicBool::new(false));
    let cf_c = Arc::clone(&child_failed_seen);
    let mf_c = Arc::clone(&mismatch_failed_seen);

    let guardian = Behaviors::setup(move |ctx: &mut dyn TypedContext<&'static str>| {
      let stop_child = ctx.spawn(
        Behaviors::supervise(Behaviors::try_receive(|_c, _m: ()| Err(ActorError::from(DomainErr("stop-boom")))))
          .on_failure::<DomainErr>(SupervisorStrategy::stop()),
        "stop-child",
      );
      let mismatch_child = ctx.spawn(
        Behaviors::supervise(Behaviors::try_receive(|_c, _m: ()| Err(ActorError::from(OtherErr))))
          .on_failure::<DomainErr>(SupervisorStrategy::resume()),
        "mismatch-child",
      );
      ctx.watch(&stop_child)?;
      ctx.watch(&mismatch_child)?;
      stop_child.tell(());
      mismatch_child.tell(());

      let cf_sig = Arc::clone(&cf_c);
      let mf_sig = Arc::clone(&mf_c);
      Behaviors::receive_signal(move |_c, sig| {
        if let Signal::ChildFailed(cf) = sig {
          if cf.cause().is::<DomainErr>() {
            cf_sig.store(true, Ordering::SeqCst);
          }
          if cf.cause().is::<OtherErr>() {
            mf_sig.store(true, Ordering::SeqCst);
          }
        }
        Behaviors::same()
      })
    });

    let mut typed = TypedActorSystem::new(guardian, "no-std-typed-stop", Arc::new(LocalBoundary));
    typed.run_until_idle();
    assert!(child_failed_seen.load(Ordering::SeqCst), "Stop must deliver ChildFailed(DomainErr)");
    assert!(mismatch_failed_seen.load(Ordering::SeqCst), "Mismatch must escalate ChildFailed(OtherErr)");
  }

  // 4. RestartWithBackoff + DeathPactException recovery with controllable monotonic clock
  {
    struct ManualClockBoundary {
      now_ms: Arc<AtomicUsize>,
    }

    impl ShardBoundary for ManualClockBoundary {
      fn post(&self, _envelope: Envelope) {}
      fn poll(&self) -> Option<Envelope> {
        None
      }
      fn poll_within(&self, _max: Duration) -> Option<Envelope> {
        None
      }
      fn has_pending(&self) -> bool {
        false
      }
      fn close(&self) {}
      fn monotonic_time(&self) -> Option<Duration> {
        Some(Duration::from_millis(self.now_ms.load(Ordering::SeqCst) as u64))
      }
    }

    let now_ms = Arc::new(AtomicUsize::new(0));
    let boundary = Arc::new(ManualClockBoundary { now_ms: Arc::clone(&now_ms) });
    let backoff_restarts = Arc::new(AtomicUsize::new(0));
    let br_c = Arc::clone(&backoff_restarts);

    let guardian = Behaviors::supervise(Behaviors::setup(move |ctx: &mut dyn TypedContext<&'static str>| {
      let gen = br_c.fetch_add(1, Ordering::SeqCst) + 1;
      if gen == 1 {
        let doomed: TypedActorRef<()> = ctx.spawn(Behaviors::receive(|_c, _m: ()| Behaviors::stopped()), "doomed");
        ctx.watch(&doomed)?;
        doomed.tell(());
      }
      Behaviors::receive(|_c, _m: &'static str| Behaviors::same())
    }))
    .on_failure::<DeathPactException>(
      SupervisorStrategy::restart_with_backoff(Duration::from_millis(20), Duration::from_millis(40), 0.0)
        .with_max_restarts(2),
    );

    let mut typed = TypedActorSystem::new(guardian, "no-std-typed-backoff-deathpact", boundary);
    typed.run_until_idle();
    // After child termination triggers DeathPactException, backoff timer is pending: still gen 1.
    assert_eq!(backoff_restarts.load(Ordering::SeqCst), 1);

    // Advance the controllable monotonic clock past min_backoff (20ms) and drive due tasks.
    for tick in 1..=6 {
      now_ms.store(tick * 10, Ordering::SeqCst);
      typed.run_until_idle();
    }
    assert_eq!(backoff_restarts.load(Ordering::SeqCst), 2);
  }
}

#[test]
fn no_std_classic_all_five_hooks_err_actor_error_converge_without_catcher() {
  struct FiveHookActor {
    fail_stage: Arc<AtomicUsize>,
    events: Arc<spin::Mutex<Vec<&'static str>>>,
  }

  impl Actor for FiveHookActor {
    fn pre_start(&mut self, _ctx: &mut ClassicContext<'_>) -> Result<(), ActorError> {
      self.events.lock().push("pre_start");
      if self.fail_stage.load(Ordering::SeqCst) == 1 {
        return Err(ActorError::from(DomainErr("pre_start_err")));
      }
      Ok(())
    }

    fn receive(&mut self, _ctx: &mut ClassicContext<'_>, _msg: Message) -> Result<(), ActorError> {
      self.events.lock().push("receive");
      Err(ActorError::from(DomainErr("receive_err")))
    }

    fn pre_restart(
      &mut self,
      _ctx: &mut ClassicContext<'_>,
      _reason: &FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.events.lock().push("pre_restart");
      Err(ActorError::from(DomainErr("pre_restart_err")))
    }

    fn post_restart(&mut self, _ctx: &mut ClassicContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.events.lock().push("post_restart");
      if self.fail_stage.load(Ordering::SeqCst) == 2 {
        return Err(ActorError::from(DomainErr("post_restart_err")));
      }
      Ok(())
    }

    fn post_stop_with_context(&mut self, _ctx: &mut ClassicContext<'_>) -> Result<(), ActorError> {
      self.events.lock().push("post_stop");
      Err(ActorError::from(DomainErr("post_stop_err")))
    }
  }

  struct RestartParent {
    fail_stage: Arc<AtomicUsize>,
    events: Arc<spin::Mutex<Vec<&'static str>>>,
    child: Option<ActorRef>,
  }

  impl Actor for RestartParent {
    fn pre_start(&mut self, ctx: &mut ClassicContext<'_>) -> Result<(), ActorError> {
      let fs = Arc::clone(&self.fail_stage);
      let ev = Arc::clone(&self.events);
      let child = ctx.actor_of(
        Props::new(move || FiveHookActor { fail_stage: Arc::clone(&fs), events: Arc::clone(&ev) }),
        "five-hooks",
      )?;
      self.child = Some(child);
      Ok(())
    }

    fn receive(&mut self, ctx: &mut ClassicContext<'_>, msg: Message) -> Result<(), ActorError> {
      if let Some(cmd) = msg.downcast_ref::<&'static str>() {
        if let Some(child) = &self.child {
          if *cmd == "trigger" {
            child.tell(Message::new(()), ctx.self_ref());
          } else if *cmd == "stop" {
            ctx.stop(child);
          }
        }
      }
      Ok(())
    }

    fn supervisor_strategy(&self) -> ClassicStrategy {
      ClassicStrategy::one_for_one(2).with_decider(|_, _| Directive::Restart)
    }
  }

  // Case A: receive -> pre_restart(Err) -> post_restart(Ok) -> stop -> post_stop(Err)
  let mut system = no_std_reentry_verify::system("no-std-classic-5-hooks");
  let events = Arc::new(spin::Mutex::new(Vec::<&'static str>::new()));
  let fail_stage = Arc::new(AtomicUsize::new(0));
  let ev_c = Arc::clone(&events);
  let fs_c = Arc::clone(&fail_stage);

  let parent = system.actor_of(Props::new(move || RestartParent {
    fail_stage: Arc::clone(&fs_c),
    events: Arc::clone(&ev_c),
    child: None,
  }));
  system.run_until_idle();
  parent.tell(Message::new("trigger"), system.dead_letters());
  system.run_until_idle();
  fail_stage.store(2, Ordering::SeqCst);
  parent.tell(Message::new("trigger"), system.dead_letters());
  system.run_until_idle();
  parent.tell(Message::new("stop"), system.dead_letters());
  system.run_until_idle();

  let recorded = events.lock().clone();
  assert!(recorded.contains(&"pre_start"), "missing pre_start: {recorded:?}");
  assert!(recorded.contains(&"receive"), "missing receive: {recorded:?}");
  assert!(recorded.contains(&"pre_restart"), "missing pre_restart: {recorded:?}");
  assert!(recorded.contains(&"post_restart"), "missing post_restart: {recorded:?}");
  assert!(recorded.contains(&"post_stop"), "missing post_stop: {recorded:?}");

  // Case B: pre_start(Err) supervised without catcher
  let events2 = Arc::new(spin::Mutex::new(Vec::<&'static str>::new()));
  let ev2 = Arc::clone(&events2);
  let fs2 = Arc::new(AtomicUsize::new(1));
  let _init_fail =
    system.actor_of(Props::new(move || FiveHookActor { fail_stage: Arc::clone(&fs2), events: Arc::clone(&ev2) }));
  system.run_until_idle();
  assert!(events2.lock().contains(&"pre_start"));
}
