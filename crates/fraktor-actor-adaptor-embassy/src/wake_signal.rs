// SPDX-License-Identifier: Apache-2.0

//! Work wake signal driven by [`EmbassyHost`](crate::EmbassyHost) timers.

use alloc::{collections::BTreeMap, vec::Vec};
use core::{
  cell::RefCell,
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use critical_section::Mutex;
use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use portable_atomic::{AtomicU32, AtomicUsize, Ordering};

use crate::EmbassyHost;

static NEXT_TIMER_TOKEN: AtomicU32 = AtomicU32::new(1);
static NEXT_WAITER_ID: AtomicUsize = AtomicUsize::new(1);

fn allocate_waiter_id() -> usize {
  NEXT_WAITER_ID.fetch_add(1, Ordering::Relaxed)
}

fn allocate_timer_token(token_to_waiter: &BTreeMap<u32, usize>) -> u32 {
  loop {
    let token = NEXT_TIMER_TOKEN.fetch_add(1, Ordering::Relaxed);
    if !token_to_waiter.contains_key(&token) {
      return token;
    }
  }
}

struct Waiter {
  waker: Option<Waker>,
  timer_token: Option<u32>,
  timer_fired: bool,
}

#[derive(Default)]
struct State {
  raised: bool,
  waiters: BTreeMap<usize, Waiter>,
  token_to_waiter: BTreeMap<u32, usize>,
}

/// Asynchronous work signal backed by [`EmbassyHost`] timer callbacks.
///
/// Pending waits hold only their timer token while the board/Embassy host
/// owns the underlying timer future or hardware alarm. Synchronization uses a
/// critical section so interrupt handlers can safely invoke
/// [`on_timer`](Self::on_timer) or [`notify`](WakeSignal::notify) without
/// spinning on a lock held by a preempted task.
pub struct EmbassyWakeSignal {
  host: Arc<dyn EmbassyHost>,
  state: Mutex<RefCell<State>>,
}

impl EmbassyWakeSignal {
  /// Creates a wake signal that arms and cancels timers through `host`.
  pub fn new(host: Arc<dyn EmbassyHost>) -> Self {
    Self { host, state: Mutex::new(RefCell::new(State::default())) }
  }

  /// Notifies the signal that the host timer identified by `token` has fired.
  ///
  /// Returns `true` when an active wait owned `token`, or `false` if `token`
  /// was already cancelled, fired, or unknown.
  pub fn on_timer(&self, token: u32) -> bool {
    let (matched, waker) = critical_section::with(|cs| {
      let mut state = self.state.borrow_ref_mut(cs);
      let Some(&waiter_id) = state.token_to_waiter.get(&token) else {
        return (false, None);
      };
      let Some(waiter) = state.waiters.get_mut(&waiter_id) else {
        return (false, None);
      };
      if waiter.timer_fired {
        return (false, None);
      }
      waiter.timer_fired = true;
      (true, waiter.waker.take())
    });
    if let Some(waker) = waker {
      waker.wake();
    }
    matched
  }
}

impl WakeSignal for EmbassyWakeSignal {
  fn notify(&self) {
    let (single, extra) = critical_section::with(|cs| {
      let mut state = self.state.borrow_ref_mut(cs);
      state.raised = true;
      let mut single = None;
      let mut extra = Vec::new();
      for waiter in state.waiters.values_mut() {
        if let Some(waker) = waiter.waker.take() {
          if single.is_none() {
            single = Some(waker);
          } else {
            extra.push(waker);
          }
        }
      }
      (single, extra)
    });
    if let Some(waker) = single {
      waker.wake();
    }
    for waker in extra {
      waker.wake();
    }
  }

  /// Lowers the signal and returns immediately: the cooperative Embassy
  /// executor must not block in synchronous waits; async callers use
  /// [`AsyncWakeSignal::wait_async`].
  fn wait(&self, _max: Duration) -> bool {
    critical_section::with(|cs| mem::take(&mut self.state.borrow_ref_mut(cs).raised))
  }
}

impl AsyncWakeSignal for EmbassyWakeSignal {
  fn wait_async(&self, limit: Option<Duration>) -> impl Future<Output = ()> + Send {
    Wait { signal: self, limit, waiter_id: None, token: None }
  }
}

struct Wait<'a> {
  signal: &'a EmbassyWakeSignal,
  limit: Option<Duration>,
  waiter_id: Option<usize>,
  token: Option<u32>,
}

enum PollDecision {
  Ready { old_waker: Option<Waker>, clear_token: Option<u32> },
  Pending { old_waker: Option<Waker>, arm: Option<(u32, Duration)> },
}

impl State {
  fn remove_waiter(&mut self, waiter_id: Option<usize>, token: Option<u32>) -> (Option<Waker>, Option<u32>) {
    let removed = waiter_id.and_then(|id| self.waiters.remove(&id));
    let resolved_token = token.or_else(|| removed.as_ref().and_then(|waiter| waiter.timer_token));
    if let Some(resolved_token) = resolved_token {
      self.token_to_waiter.remove(&resolved_token);
    }
    let clear_token = match (resolved_token, removed.as_ref()) {
      | (Some(resolved_token), Some(waiter)) if !waiter.timer_fired => Some(resolved_token),
      | _ => None,
    };
    (removed.and_then(|waiter| waiter.waker), clear_token)
  }

  fn poll_waiter(
    &mut self,
    waiter_id: Option<usize>,
    existing_token: Option<u32>,
    limit: Option<Duration>,
    new_waker: Waker,
  ) -> (Option<usize>, PollDecision) {
    if mem::take(&mut self.raised) {
      let (old_waker, clear_token) = self.remove_waiter(waiter_id, existing_token);
      return (None, PollDecision::Ready { old_waker, clear_token });
    }
    if waiter_id.is_some_and(|id| self.waiters.get(&id).is_some_and(|waiter| waiter.timer_fired)) {
      let (old_waker, _) = self.remove_waiter(waiter_id, existing_token);
      return (None, PollDecision::Ready { old_waker, clear_token: None });
    }
    let id = waiter_id.unwrap_or_else(allocate_waiter_id);
    let arm = match (existing_token, limit) {
      | (None, Some(duration)) => {
        let token = allocate_timer_token(&self.token_to_waiter);
        self.token_to_waiter.insert(token, id);
        Some((token, duration))
      },
      | _ => None,
    };
    let token = existing_token.or_else(|| arm.map(|(token, _)| token));
    let old_waker = self.upsert_waker(id, token, new_waker);
    (Some(id), PollDecision::Pending { old_waker, arm })
  }

  fn upsert_waker(&mut self, id: usize, token: Option<u32>, new_waker: Waker) -> Option<Waker> {
    if let Some(waiter) = self.waiters.get_mut(&id) {
      waiter.timer_token = token;
      return waiter.waker.replace(new_waker);
    }
    self.waiters.insert(id, Waiter { waker: Some(new_waker), timer_token: token, timer_fired: false });
    None
  }
}

impl Future for Wait<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    let new_waker = context.waker().clone();
    let (next_waiter_id, decision) = critical_section::with(|cs| {
      self.signal.state.borrow_ref_mut(cs).poll_waiter(self.waiter_id, self.token, self.limit, new_waker)
    });

    match decision {
      | PollDecision::Ready { old_waker, clear_token } => {
        self.waiter_id = None;
        self.token = None;
        drop(old_waker);
        if let Some(token) = clear_token {
          self.signal.host.clear_timer(token);
        }
        Poll::Ready(())
      },
      | PollDecision::Pending { old_waker, arm } => {
        self.waiter_id = next_waiter_id;
        drop(old_waker);
        if let Some((token, duration)) = arm {
          self.token = Some(token);
          self.signal.host.set_timer(token, duration);
        }
        Poll::Pending
      },
    }
  }
}

impl Drop for Wait<'_> {
  fn drop(&mut self) {
    let (waker, clear_token) =
      critical_section::with(|cs| self.signal.state.borrow_ref_mut(cs).remove_waiter(self.waiter_id, self.token));
    drop(waker);
    if let Some(token) = clear_token {
      self.signal.host.clear_timer(token);
    }
  }
}
