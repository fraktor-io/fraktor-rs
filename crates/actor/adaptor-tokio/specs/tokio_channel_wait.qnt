// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-pair: tokio_channel.qnt
// One empty read, one post before blocking, and the result just before
// the deadline. A read at the deadline can still return the posted value.
// It cannot turn a missed notification into an on-time completion.
module tokio_channel_wait {
  type Mode = Fixed | LosePostDuringPollWithin
  type Waiter = ChIdle | ChReadEmpty | ChParked
  type State = {
    mode: Mode,
    waiter: Waiter,
    armed: bool,
    notified: bool,
    pending: bool,
    lastPolled: int,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      waiter: ChIdle,
      armed: false,
      notified: false,
      pending: false,
      lastPolled: 0,
    }

  action init = initWith(Fixed)

  action beginPollWithin = all {
    s.waiter == ChIdle,
    s.lastPolled == 0,
    s' = { ...s, waiter: ChReadEmpty, armed: s.mode == Fixed },
  }

  // Only a waiter armed before the empty read sees this notification.
  action post = all {
    s.waiter == ChReadEmpty,
    not(s.pending),
    s' = { ...s, pending: true, notified: s.armed },
  }

  action parkPollWithin = all {
    s.waiter == ChReadEmpty,
    s.pending,
    if (s.notified) {
      s' = { ...s, waiter: ChIdle, pending: false, lastPolled: 1, armed: false, notified: false }
    } else {
      s' = { ...s, waiter: ChParked, armed: true }
    }
  }

  action step = any {
    beginPollWithin,
    post,
    parkPollWithin,
    all { s.waiter != ChReadEmpty, s' = s },
  }

  val noLostPost = not(s.waiter == ChParked and s.pending)
  val invariant = noLostPost and (s.lastPolled == 1 implies not(s.pending))

  run pollWithinReceivesPostBetweenArmAndParkTest =
    init
      .then(beginPollWithin)
      .then(post)
      .then(parkPollWithin)
      .expect(s.waiter == ChIdle and s.lastPolled == 1 and not(s.pending) and invariant)
}
