// SPDX-License-Identifier: Apache-2.0

//! Work wake signal driven by [`EmbassyHost`](crate::EmbassyHost) timers.

use alloc::collections::BTreeMap;
use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use spin::Mutex;

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};

use crate::EmbassyHost;

#[derive(Default)]
struct State {
  raised: bool,
  waker: Option<Waker>,
  next_token: u32,
  timers: BTreeMap<u32, bool>,
}

/// Asynchronous work signal backed by [`EmbassyHost`] timer callbacks.
///
/// Pending waits hold only their timer token while the board/Embassy host
/// owns the underlying timer future or hardware alarm.
pub struct EmbassyWakeSignal {
  host: Arc<dyn EmbassyHost>,
  state: Mutex<State>,
}

impl EmbassyWakeSignal {
  /// Creates a wake signal that arms and cancels timers through `host`.
  pub fn new(host: Arc<dyn EmbassyHost>) -> Self {
    Self { host, state: Mutex::new(State::default()) }
  }

  /// Notifies the signal that the host timer identified by `token` has fired.
  ///
  /// Returns `true` when an active wait owned `token`, or `false` if `token`
  /// was already cancelled, fired, or unknown.
  pub fn on_timer(&self, token: u32) -> bool {
    let waker = {
      let mut state = self.state.lock();
      match state.timers.get_mut(&token) {
        | Some(fired) if !*fired => *fired = true,
        | _ => return false,
      }
      state.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
    true
  }
}

impl WakeSignal for EmbassyWakeSignal {
  fn notify(&self) {
    let waker = {
      let mut state = self.state.lock();
      state.raised = true;
      state.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn wait(&self, _max: Duration) -> bool {
    mem::take(&mut self.state.lock().raised)
  }
}

impl AsyncWakeSignal for EmbassyWakeSignal {
  fn wait_async(&self, limit: Option<Duration>) -> impl Future<Output = ()> + Send {
    Wait { signal: self, limit, token: None }
  }
}

struct Wait<'a> {
  signal: &'a EmbassyWakeSignal,
  limit: Option<Duration>,
  token: Option<u32>,
}

impl Future for Wait<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    let arm = {
      let mut state = self.signal.state.lock();
      if mem::take(&mut state.raised) {
        return Poll::Ready(());
      }
      if self.token.is_some_and(|token| state.timers.get(&token) == Some(&true)) {
        return Poll::Ready(());
      }
      state.waker = Some(context.waker().clone());
      match (self.token, self.limit) {
        | (None, Some(limit)) => {
          let token = state.next_token;
          state.next_token = token.wrapping_add(1);
          state.timers.insert(token, false);
          Some((token, limit))
        },
        | _ => None,
      }
    };
    if let Some((token, limit)) = arm {
      self.token = Some(token);
      self.signal.host.set_timer(token, limit);
    }
    Poll::Pending
  }
}

impl Drop for Wait<'_> {
  fn drop(&mut self) {
    let (waker, fired) = {
      let mut state = self.signal.state.lock();
      let fired = self.token.and_then(|token| state.timers.remove(&token));
      (state.waker.take(), fired)
    };
    drop(waker);
    if let (Some(token), Some(false)) = (self.token, fired) {
      self.signal.host.clear_timer(token);
    }
  }
}
