// SPDX-License-Identifier: Apache-2.0

//! A caller that waits for the end of a system while other threads make the
//! changes it waits for (#2480).
//!
//! The caller registers its signal and then looks for a change. Another
//! thread makes the change and then looks for a sleeper. One of them must see
//! what the other did, or the caller sleeps on a signal that nobody raises.
//! No lock that both take guards the changes here, so only the one order of
//! all `SeqCst` accesses and fences gives that. A drive of the end, and the
//! context whose work it finds and leaves the end to, meet in the same way.
//!
//! The count of the live work, the flags beside it and the place where the
//! callers sleep are the kernel's own, and loom sees their atomics
//! ([`WATCHED`]) and their lock. The caller's loop is the one of
//! `EndWait::run` for a system with nothing to drive.

use core::time::Duration;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::WakeSignal;
use loom::thread;

use crate::atomics::{AtomicBool, AtomicUsize, Ordering};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::executor::{NoOpBoundary, SettleAttention};
use crate::kernel::sync::Arc;
use crate::loom_lock_factory::LoomLockFactory;
use crate::loom_wait_signal::LoomWaitSignal;

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["mailbox/reservation_tracker.rs", "executor/settle_attention.rs", "src/end_waits.rs"];

/// The last piece of work ends on another thread.
pub fn the_last_work_ends() {
  let system = System::with_work(1);
  let worker = {
    let system = system.clone();
    thread::spawn(move || system.reservations.release())
  };

  system.wait_until(|| system.reservations.live() == 0);

  worker.join().expect("the worker");
}

/// Another thread posts at the boundary, and then looks for a sleeper as
/// `BoundaryGate::post` does. The boundary counts its envelopes with the
/// weakest order there is, because the platform makes it.
pub fn a_post_reaches_the_boundary() {
  let system = System::with_work(0);
  let posted = Arc::new(AtomicUsize::new(0));
  assert_eq!(posted.load(Ordering::Relaxed), 0);
  let sender = {
    let (system, posted) = (system.clone(), Arc::clone(&posted));
    thread::spawn(move || {
      posted.fetch_add(1, Ordering::Relaxed);
      if system.attention.has_sleepers_after_a_post() {
        system.reservations.wake();
      }
    })
  };

  system.wait_until(|| posted.load(Ordering::Relaxed) > 0);

  sender.join().expect("the sender");
}

/// A call into the system lets go of the boundary it has polled, while the
/// last piece of work ends on a third thread. The caller waits for both. The
/// call wakes nobody while it finds work, as `WakeWaiters` does, so the caller
/// that the last piece wakes must find what the call did.
pub fn a_call_ends_beside_the_last_work() {
  let system = System::with_work(1);
  let polls = Arc::new(AtomicBool::new(true));
  assert!(polls.load(Ordering::Relaxed));
  let call = {
    let (system, polls) = (system.clone(), Arc::clone(&polls));
    thread::spawn(move || {
      polls.store(false, Ordering::SeqCst);
      if system.attention.has_sleepers() && system.reservations.live() == 0 {
        system.reservations.wake();
      }
    })
  };
  let worker = {
    let system = system.clone();
    thread::spawn(move || system.reservations.release())
  };

  system.wait_until(|| !polls.load(Ordering::Acquire) && system.reservations.live() == 0);

  call.join().expect("the call");
  worker.join().expect("the worker");
}

/// One thread closes the system and arms the completion of its end, while the
/// last piece of work ends on a third thread. Whoever comes last publishes the
/// completion, and the caller waits for that.
pub fn the_end_completes_beside_the_last_work() {
  let system = System::with_work(1);
  let completion = TerminationFuture::new();
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "loom")));
  let end = Terminated::new(next_actor_ref(root, Arc::new(NoOpBoundary)), true, true);
  let closer = {
    let (system, completion) = (system.clone(), completion.clone());
    thread::spawn(move || system.reservations.arm_completion(Some((completion, Ok(end)))))
  };
  let worker = {
    let system = system.clone();
    thread::spawn(move || system.reservations.release())
  };

  system.wait_until(|| completion.is_completed());

  closer.join().expect("the closer");
  worker.join().expect("the worker");
  assert!(!system.reservations.try_acquire(), "no work comes after the end");
}

/// One thread closes a system whose `/` has failed, while the last piece of work
/// ends on a third thread. Nothing completes, and the caller waits for the close
/// (#2688).
pub fn the_end_closes_without_a_completion_beside_the_last_work() {
  let system = System::with_work(1);
  let closer = {
    let system = system.clone();
    thread::spawn(move || system.reservations.arm_completion(None))
  };
  let worker = {
    let system = system.clone();
    thread::spawn(move || system.reservations.release())
  };

  system.wait_until(|| system.reservations.is_closed());

  closer.join().expect("the closer");
  worker.join().expect("the worker");
  assert!(!system.reservations.try_acquire(), "no work comes after the end");
}

/// A run is over and gives its place in the count back. Then it settles, if
/// the attention asks for that.
pub fn a_run_ends_beside_a_drive() {
  a_place_is_given_back_beside_a_drive(|system| system.attention.needs_settle());
}

/// A sender that has lost the bit of a mailbox gives its place in the count
/// back, and then looks for an end that is left alone.
pub fn a_sender_gives_its_place_back_beside_a_drive() {
  a_place_is_given_back_beside_a_drive(|system| system.reservations.end_is_left_alone());
}

/// A context gives its place in the count back, and then looks with `finds`
/// for the end. A drive of the end begins meanwhile, and leaves the end to
/// whoever it finds in the count.
fn a_place_is_given_back_beside_a_drive(finds: fn(&System) -> bool) {
  let system = System::with_work(1);
  let context = {
    let system = system.clone();
    thread::spawn(move || {
      system.reservations.release();
      finds(&system)
    })
  };

  system.attention.raise_end();
  let leaves = system.reservations.live() > 0;

  let found = context.join().expect("the context");
  assert!(!leaves || found, "the drive leaves the end to a context that does not find it");
}

/// What the threads of a model share of a system.
#[derive(Clone)]
struct System {
  reservations: Arc<ReservationTracker>,
  attention: Arc<SettleAttention>,
}

impl System {
  /// A system with `pieces` pieces of live work.
  fn with_work(pieces: usize) -> Self {
    let attention = Arc::new(SettleAttention::new());
    let reservations = Arc::new(ReservationTracker::new(&LoomLockFactory, Arc::clone(&attention)));
    for _ in 0..pieces {
      assert!(reservations.try_acquire(), "the end is not complete yet");
    }
    assert_eq!(reservations.live(), pieces);
    assert!(!attention.has_sleepers());
    assert!(!attention.needs_settle(), "nobody has asked for the end");
    Self { reservations, attention }
  }

  /// The caller: it registers its signal and looks, and sleeps until `is_over`
  /// holds.
  fn wait_until(&self, is_over: impl Fn() -> bool) {
    let signal: Arc<dyn WakeSignal> = Arc::new(LoomWaitSignal::default());
    loop {
      self.reservations.register(&signal);
      if is_over() {
        break;
      }
      signal.wait(Duration::MAX);
    }
    self.reservations.forget(&signal);
    assert!(!self.attention.has_sleepers(), "the caller has taken its signal back");
  }
}
