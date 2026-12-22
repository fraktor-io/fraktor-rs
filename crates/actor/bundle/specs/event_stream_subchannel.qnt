// spec-kind: interface
// Pekko v2.0.0: event/EventStream.scala (null subscriber/unsubscriber guards),
// event/EventBus.scala (SubchannelClassification), util/SubclassifiedIndex.scala
// (multiple-inheritance subchannel index), and
// actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala
// (lines 124-135, 221-263, 281-301).
//
// GAP-ES-008: `EventStream.subscribe(null, channel)`,
// `EventStream.unsubscribe(null, channel)`, and `EventStream.unsubscribe(null)`
// reject a null subscriber (mapped to `Option::None` in Rust) with
// `IllegalArgumentException("subscriber is null")` without mutating
// subscriptions.
//
// GAP-ES-009: Multiple-inheritance subchannel hierarchy (`CCATBT` extends `CC`,
// `AT`, and `BT`):
// - `unsubscribe(subscriber, CC)` removes `subscriber` from `CC` and its
//   `CC -> CCATBT` branch, while keeping `subscriber` on `CCATBT` if it is
//   still subscribed through another supertype (`AT` or `BT`).
// - `unsubscribe(subscriber, CCATBT)` removes `subscriber` from `CCATBT` across
//   every branch (including inherited subscriptions from `CC`), while keeping
//   `subscriber` subscribed to `CC`.
// - `unsubscribe(subscriber)` removes `subscriber` from every channel and
//   subchannel branch.
module event_stream_subchannel {
  type Channel = At | Bt | Cc | CcAtBt
  type Subscriber = A1 | A2 | A3 | A4
  type SubscriberArg = Present({ who: Subscriber }) | NullSubscriber
  type Outcome = Ok | Changed({ value: bool }) | RejectedNullSubscriber

  type Action =
    | Init
    | Subscribe({ who: SubscriberArg, channel: Channel })
    | Unsubscribe({ who: SubscriberArg, channel: Channel })
    | UnsubscribeAll({ who: SubscriberArg })
    | Publish({ channel: Channel })
    | BugAcceptNullSubscribe({ channel: Channel })
    | BugAcceptNullUnsubscribe({ channel: Channel })
    | BugAcceptNullUnsubscribeAll
    | BugUnsubscribeKeepsSubclass({ who: Subscriber, channel: Channel })
    | BugUnsubscribeKeepsTarget({ who: Subscriber, channel: Channel })
    | BugUnsubscribeRemovesOtherBranch({ who: Subscriber, channel: Channel })
    | BugUnsubscribeSubclassRemovesSuper({ who: Subscriber })
    | BugUnsubscribeAllKeepsSubclass({ who: Subscriber })
    | BugPublishDeliversStale({ channel: Channel, extra: Subscriber })

  type SubState = {
    at: bool,
    bt: bool,
    cc: bool,
    atSub: bool,
    btSub: bool,
    ccSub: bool,
    directSub: bool,
  }

  type Subscriptions = {
    a1: SubState,
    a2: SubState,
    a3: SubState,
    a4: SubState,
  }

  type Observation = {
    outcome: Outcome,
    delivered: Set[Subscriber],
    mutated: bool,
  }

  var subs: Subscriptions
  var prevSubs: Subscriptions
  var observed: Observation
  var lastAction: Action

  pure val channels = Set(At, Bt, Cc, CcAtBt)
  // Subscribers do not interact in EventStream, so two concrete subscribers plus
  // NullSubscriber exhaust every single- and multi-subscriber interaction in `step`
  // while the named runs exercise all four probes (A1..A4) from EventStreamSpec.
  pure val stepSubscriberArgs = Set(
    Present({ who: A1 }),
    Present({ who: A2 }),
    NullSubscriber,
  )

  pure val emptySub: SubState = {
    at: false,
    bt: false,
    cc: false,
    atSub: false,
    btSub: false,
    ccSub: false,
    directSub: false,
  }

  pure val emptySubs: Subscriptions = {
    a1: emptySub,
    a2: emptySub,
    a3: emptySub,
    a4: emptySub,
  }

  pure def getSub(s: Subscriptions, who: Subscriber): SubState = match who {
    | A1 => s.a1
    | A2 => s.a2
    | A3 => s.a3
    | A4 => s.a4
  }

  pure def putSub(s: Subscriptions, who: Subscriber, st: SubState): Subscriptions = match who {
    | A1 => { ...s, a1: st }
    | A2 => { ...s, a2: st }
    | A3 => { ...s, a3: st }
    | A4 => { ...s, a4: st }
  }

  pure def effectiveCcAtBtSub(st: SubState): bool =
    st.atSub or st.btSub or st.ccSub or st.directSub

  pure def effectiveFor(st: SubState, ch: Channel): bool = match ch {
    | At => st.at
    | Bt => st.bt
    | Cc => st.cc
    | CcAtBt => effectiveCcAtBtSub(st)
  }

  pure def effectiveSet(s: Subscriptions, ch: Channel): Set[Subscriber] =
    (if (effectiveFor(s.a1, ch)) Set(A1) else Set())
      .union(if (effectiveFor(s.a2, ch)) Set(A2) else Set())
      .union(if (effectiveFor(s.a3, ch)) Set(A3) else Set())
      .union(if (effectiveFor(s.a4, ch)) Set(A4) else Set())

  pure def applySubscribeSub(st: SubState, ch: Channel): (SubState, bool) = match ch {
    | At => ({ ...st, at: true, atSub: true }, not(st.at) or not(st.atSub))
    | Bt => ({ ...st, bt: true, btSub: true }, not(st.bt) or not(st.btSub))
    | Cc => ({ ...st, cc: true, ccSub: true }, not(st.cc) or not(st.ccSub))
    | CcAtBt =>
      if (effectiveCcAtBtSub(st)) (st, false)
      else ({ ...st, directSub: true }, true)
  }

  pure def applyUnsubscribeSub(st: SubState, ch: Channel): (SubState, bool) = match ch {
    | At =>
      ({ ...st, at: false, atSub: false, directSub: false }, st.at or st.atSub or st.directSub)
    | Bt =>
      ({ ...st, bt: false, btSub: false, directSub: false }, st.bt or st.btSub or st.directSub)
    | Cc =>
      ({ ...st, cc: false, ccSub: false, directSub: false }, st.cc or st.ccSub or st.directSub)
    | CcAtBt =>
      ({ ...st, atSub: false, btSub: false, ccSub: false, directSub: false }, effectiveCcAtBtSub(st))
  }

  pure def subBounded(st: SubState): bool =
    (not(st.atSub) or st.at) and (not(st.btSub) or st.bt) and (not(st.ccSub) or st.cc)

  pure def subCleared(st: SubState): bool =
    not(st.at) and not(st.bt) and not(st.cc) and not(effectiveCcAtBtSub(st))

  pure def targetCleared(st: SubState, ch: Channel): bool = match ch {
    | At => not(st.at) and not(st.atSub)
    | Bt => not(st.bt) and not(st.btSub)
    | Cc => not(st.cc) and not(st.ccSub)
    | CcAtBt => not(effectiveCcAtBtSub(st))
  }

  pure def otherBranchesPreserved(cur: SubState, prev: SubState, ch: Channel): bool = match ch {
    | At => cur.bt == prev.bt and cur.btSub == prev.btSub and cur.cc == prev.cc and cur.ccSub == prev.ccSub
    | Bt => cur.at == prev.at and cur.atSub == prev.atSub and cur.cc == prev.cc and cur.ccSub == prev.ccSub
    | Cc => cur.at == prev.at and cur.atSub == prev.atSub and cur.bt == prev.bt and cur.btSub == prev.btSub
    | CcAtBt => true
  }

  pure def allOtherBranchesPreserved(cur: Subscriptions, prev: Subscriptions, ch: Channel): bool =
    otherBranchesPreserved(cur.a1, prev.a1, ch)
      and otherBranchesPreserved(cur.a2, prev.a2, ch)
      and otherBranchesPreserved(cur.a3, prev.a3, ch)
      and otherBranchesPreserved(cur.a4, prev.a4, ch)

  pure def superPreserved(cur: SubState, prev: SubState): bool =
    cur.at == prev.at and cur.bt == prev.bt and cur.cc == prev.cc

  pure def allSuperPreserved(cur: Subscriptions, prev: Subscriptions): bool =
    superPreserved(cur.a1, prev.a1)
      and superPreserved(cur.a2, prev.a2)
      and superPreserved(cur.a3, prev.a3)
      and superPreserved(cur.a4, prev.a4)

  action record(nextSubs: Subscriptions, obs: Observation, label: Action): bool = all {
    prevSubs' = subs,
    subs' = nextSubs,
    observed' = obs,
    lastAction' = label,
  }

  action init = all {
    subs' = emptySubs,
    prevSubs' = emptySubs,
    observed' = { outcome: Ok, delivered: Set(), mutated: false },
    lastAction' = Init,
  }

  action subscribe(arg: SubscriberArg, ch: Channel): bool = match arg {
    | NullSubscriber =>
      record(subs, { outcome: RejectedNullSubscriber, delivered: Set(), mutated: false },
        Subscribe({ who: NullSubscriber, channel: ch }))
    | Present(p) =>
      val res = applySubscribeSub(getSub(subs, p.who), ch)
      record(putSub(subs, p.who, res._1),
        { outcome: Changed({ value: res._2 }), delivered: Set(), mutated: res._2 },
        Subscribe({ who: arg, channel: ch }))
  }

  action unsubscribe(arg: SubscriberArg, ch: Channel): bool = match arg {
    | NullSubscriber =>
      record(subs, { outcome: RejectedNullSubscriber, delivered: Set(), mutated: false },
        Unsubscribe({ who: NullSubscriber, channel: ch }))
    | Present(p) =>
      val res = applyUnsubscribeSub(getSub(subs, p.who), ch)
      record(putSub(subs, p.who, res._1),
        { outcome: Changed({ value: res._2 }), delivered: Set(), mutated: res._2 },
        Unsubscribe({ who: arg, channel: ch }))
  }

  action unsubscribeAll(arg: SubscriberArg): bool = match arg {
    | NullSubscriber =>
      record(subs, { outcome: RejectedNullSubscriber, delivered: Set(), mutated: false },
        UnsubscribeAll({ who: NullSubscriber }))
    | Present(p) =>
      val cur = getSub(subs, p.who)
      val nextSubs = putSub(subs, p.who, emptySub)
      record(nextSubs, { outcome: Ok, delivered: Set(), mutated: cur != emptySub },
        UnsubscribeAll({ who: arg }))
  }

  action publish(ch: Channel): bool =
    record(subs, { outcome: Ok, delivered: effectiveSet(subs, ch), mutated: false }, Publish({ channel: ch }))

  // Negative control (GAP-ES-008): subscribe(null, ch) returns false instead of rejecting.
  action bugAcceptNullSubscribe(ch: Channel): bool =
    record(subs, { outcome: Changed({ value: false }), delivered: Set(), mutated: false },
      BugAcceptNullSubscribe({ channel: ch }))

  // Negative control (GAP-ES-008): unsubscribe(null, ch) returns false instead of rejecting.
  action bugAcceptNullUnsubscribe(ch: Channel): bool =
    record(subs, { outcome: Changed({ value: false }), delivered: Set(), mutated: false },
      BugAcceptNullUnsubscribe({ channel: ch }))

  // Negative control (GAP-ES-008): unsubscribe(null) succeeds as a no-op instead of rejecting.
  action bugAcceptNullUnsubscribeAll: bool =
    record(subs, { outcome: Ok, delivered: Set(), mutated: false }, BugAcceptNullUnsubscribeAll)

  // Negative control (GAP-ES-009): unsubscribe(who, ch) drops supertype but leaves inherited CcAtBt.
  action bugUnsubscribeKeepsSubclass(who: Subscriber, ch: Channel): bool = {
    val cur = getSub(subs, who)
    val broken = match ch {
      | At => { ...cur, at: false }
      | Bt => { ...cur, bt: false }
      | Cc => { ...cur, cc: false }
      | CcAtBt => cur
    }
    record(putSub(subs, who, broken), { outcome: Changed({ value: true }), delivered: Set(), mutated: true },
      BugUnsubscribeKeepsSubclass({ who: who, channel: ch }))
  }

  // Negative control (GAP-ES-009): unsubscribe(who, ch) returns true without clearing target ch.
  action bugUnsubscribeKeepsTarget(who: Subscriber, ch: Channel): bool =
    record(subs, { outcome: Changed({ value: true }), delivered: Set(), mutated: false },
      BugUnsubscribeKeepsTarget({ who: who, channel: ch }))

  // Negative control (GAP-ES-009): unsubscribe(who, Cc) also removes who from Bt's CcAtBt branch.
  action bugUnsubscribeRemovesOtherBranch(who: Subscriber, ch: Channel): bool = {
    val res = applyUnsubscribeSub(getSub(subs, who), ch)
    val broken = { ...res._1, atSub: false, btSub: false, ccSub: false }
    record(putSub(subs, who, broken), { outcome: Changed({ value: true }), delivered: Set(), mutated: true },
      BugUnsubscribeRemovesOtherBranch({ who: who, channel: ch }))
  }

  // Negative control (GAP-ES-009): unsubscribe(who, CcAtBt) also removes who from supertype Cc.
  action bugUnsubscribeSubclassRemovesSuper(who: Subscriber): bool = {
    val res = applyUnsubscribeSub(getSub(subs, who), CcAtBt)
    val broken = { ...res._1, cc: false }
    record(putSub(subs, who, broken), { outcome: Changed({ value: true }), delivered: Set(), mutated: true },
      BugUnsubscribeSubclassRemovesSuper({ who: who }))
  }

  // Negative control (GAP-ES-009): unsubscribeAll(who) removes supertypes but leaves inherited CcAtBt.
  action bugUnsubscribeAllKeepsSubclass(who: Subscriber): bool = {
    val cur = getSub(subs, who)
    val broken = { ...cur, at: false, bt: false, cc: false }
    record(putSub(subs, who, broken), { outcome: Ok, delivered: Set(), mutated: true },
      BugUnsubscribeAllKeepsSubclass({ who: who }))
  }

  // Negative control (GAP-ES-009): publish delivers to an extra subscriber not in effective(ch).
  action bugPublishDeliversStale(ch: Channel, extra: Subscriber): bool =
    record(subs, { outcome: Ok, delivered: effectiveSet(subs, ch).union(Set(extra)), mutated: false },
      BugPublishDeliversStale({ channel: ch, extra: extra }))

  action step = any {
    { nondet arg = stepSubscriberArgs.oneOf() nondet ch = channels.oneOf() subscribe(arg, ch) },
    { nondet arg = stepSubscriberArgs.oneOf() nondet ch = channels.oneOf() unsubscribe(arg, ch) },
    { nondet arg = stepSubscriberArgs.oneOf() unsubscribeAll(arg) },
    { nondet ch = channels.oneOf() publish(ch) },
  }

  val nullArgumentsAreRejected = match lastAction {
    | Subscribe(s) =>
      if (s.who == NullSubscriber)
        observed.outcome == RejectedNullSubscriber and not(observed.mutated) and subs == prevSubs
      else observed.outcome != RejectedNullSubscriber
    | Unsubscribe(u) =>
      if (u.who == NullSubscriber)
        observed.outcome == RejectedNullSubscriber and not(observed.mutated) and subs == prevSubs
      else observed.outcome != RejectedNullSubscriber
    | UnsubscribeAll(u) =>
      if (u.who == NullSubscriber)
        observed.outcome == RejectedNullSubscriber and not(observed.mutated) and subs == prevSubs
      else observed.outcome != RejectedNullSubscriber
    | BugAcceptNullSubscribe(_) => observed.outcome == RejectedNullSubscriber
    | BugAcceptNullUnsubscribe(_) => observed.outcome == RejectedNullSubscriber
    | BugAcceptNullUnsubscribeAll => observed.outcome == RejectedNullSubscriber
    | _ => observed.outcome != RejectedNullSubscriber
  }

  val inheritedSubclassBoundedBySuper =
    subBounded(subs.a1) and subBounded(subs.a2) and subBounded(subs.a3) and subBounded(subs.a4)

  val targetChannelClearedOnUnsubscribe = match lastAction {
    | Unsubscribe(u) => match u.who {
        | NullSubscriber => true
        | Present(p) => targetCleared(getSub(subs, p.who), u.channel)
      }
    | BugUnsubscribeKeepsTarget(b) => targetCleared(getSub(subs, b.who), b.channel)
    | _ => true
  }

  val unrelatedBranchesPreservedOnUnsubscribe = match lastAction {
    | Unsubscribe(u) => match u.who {
        | NullSubscriber => true
        | Present(_) => allOtherBranchesPreserved(subs, prevSubs, u.channel)
      }
    | BugUnsubscribeRemovesOtherBranch(b) => allOtherBranchesPreserved(subs, prevSubs, b.channel)
    | _ => true
  }

  val superclassPreservedOnSubclassUnsubscribe = match lastAction {
    | Unsubscribe(u) => match u.who {
        | NullSubscriber => true
        | Present(p) => match u.channel {
            | CcAtBt => allSuperPreserved(subs, prevSubs) and not(effectiveCcAtBtSub(getSub(subs, p.who)))
            | _ => true
          }
      }
    | BugUnsubscribeSubclassRemovesSuper(b) =>
      allSuperPreserved(subs, prevSubs) and not(effectiveCcAtBtSub(getSub(subs, b.who)))
    | _ => true
  }

  val unsubscribeAllClearsSubscriber = match lastAction {
    | UnsubscribeAll(u) => match u.who {
        | NullSubscriber => true
        | Present(p) => subCleared(getSub(subs, p.who))
      }
    | BugUnsubscribeAllKeepsSubclass(b) => subCleared(getSub(subs, b.who))
    | _ => true
  }

  val publishDeliversExactEffectiveSubscribers = match lastAction {
    | Publish(p) =>
      (observed.delivered.contains(A1) == effectiveFor(subs.a1, p.channel))
        and (observed.delivered.contains(A2) == effectiveFor(subs.a2, p.channel))
        and (observed.delivered.contains(A3) == effectiveFor(subs.a3, p.channel))
        and (observed.delivered.contains(A4) == effectiveFor(subs.a4, p.channel))
        and observed.outcome == Ok and not(observed.mutated)
    | BugPublishDeliversStale(b) =>
      (observed.delivered.contains(A1) == effectiveFor(subs.a1, b.channel))
        and (observed.delivered.contains(A2) == effectiveFor(subs.a2, b.channel))
        and (observed.delivered.contains(A3) == effectiveFor(subs.a3, b.channel))
        and (observed.delivered.contains(A4) == effectiveFor(subs.a4, b.channel))
    | _ => observed.delivered == Set()
  }

  val invariant =
    nullArgumentsAreRejected
      and inheritedSubclassBoundedBySuper
      and targetChannelClearedOnUnsubscribe
      and unrelatedBranchesPreservedOnUnsubscribe
      and superclassPreservedOnSubclassUnsubscribe
      and unsubscribeAllClearsSubscriber
      and publishDeliversExactEffectiveSubscribers

  // GAP-ES-008: EventStreamSpec.scala:124-128 ("not allow null as subscriber").
  run rejectNullSubscriberTest =
    init
      .then(subscribe(Present({ who: A1 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(NullSubscriber, Cc))
      .expect(observed.outcome == RejectedNullSubscriber and not(observed.mutated) and invariant)
      .then(publish(Cc))
      .expect(observed.delivered == Set(A1) and invariant)

  // GAP-ES-008: EventStreamSpec.scala:130-135 ("not allow null as unsubscriber").
  run rejectNullUnsubscriberTest =
    init
      .then(subscribe(Present({ who: A1 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(NullSubscriber, Cc))
      .expect(observed.outcome == RejectedNullSubscriber and not(observed.mutated) and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1) and invariant)
      .then(unsubscribeAll(NullSubscriber))
      .expect(observed.outcome == RejectedNullSubscriber and not(observed.mutated) and invariant)
      .then(publish(Cc))
      .expect(observed.delivered == Set(A1) and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1) and invariant)

  // GAP-ES-009: EventStreamSpec.scala:221-241 ("update on unsubscribe").
  run subchannelUpdateOnUnsubscribeTest =
    init
      .then(subscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A2 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A3 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A4 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A3 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(publish(Cc))
      .expect(observed.delivered == Set() and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1, A2, A4) and invariant)
      .then(unsubscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A2 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A4 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)

  // GAP-ES-009: EventStreamSpec.scala:243-263 ("update on unsubscribe all").
  run subchannelUpdateOnUnsubscribeAllTest =
    init
      .then(subscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A2 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A3 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A4 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribeAll(Present({ who: A3 })))
      .expect(observed.outcome == Ok and invariant)
      .then(publish(Cc))
      .expect(observed.delivered == Set() and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1, A2, A4) and invariant)
      .then(unsubscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A2 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A4 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)

  // GAP-ES-009: EventStreamSpec.scala:281-301 ("unsubscribe classes used with trait").
  run subchannelUnsubscribeClassesWithTraitTest =
    init
      .then(subscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A2 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A2 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A3 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A2 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A3 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(publish(Cc))
      .expect(observed.delivered == Set(A3) and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1, A2) and invariant)
      .then(unsubscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A2 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A3 }), Cc))
      .expect(observed.outcome == Changed({ value: true }) and invariant)

  // GAP-ES-009: Unsubscribing an unsubscribed sibling supertype neither reports
  // a change nor resurrects a previously unsubscribed subclass, and re-subscribing
  // a supertype restores its own subclass branch independently of other branches.
  run subchannelMultiParentBranchIsolationTest =
    init
      .then(subscribe(Present({ who: A1 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A1 }), Cc))
      .expect(observed.outcome == Changed({ value: false }) and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1) and invariant)
      .then(unsubscribe(Present({ who: A1 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A1 }), Cc))
      .expect(observed.outcome == Changed({ value: false }) and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set() and invariant)
      .then(subscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A1 }), CcAtBt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A1 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(subscribe(Present({ who: A1 }), At))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(unsubscribe(Present({ who: A1 }), Bt))
      .expect(observed.outcome == Changed({ value: true }) and invariant)
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A1) and invariant)

  // Negative controls: one per leaf invariant.
  run bugAcceptNullSubscribeBreaksInvariantTest =
    init
      .then(bugAcceptNullSubscribe(Cc))
      .expect(not(nullArgumentsAreRejected) and not(invariant))

  run bugAcceptNullUnsubscribeBreaksInvariantTest =
    init
      .then(bugAcceptNullUnsubscribe(Cc))
      .expect(not(nullArgumentsAreRejected) and not(invariant))

  run bugAcceptNullUnsubscribeAllBreaksInvariantTest =
    init
      .then(bugAcceptNullUnsubscribeAll)
      .expect(not(nullArgumentsAreRejected) and not(invariant))

  run bugUnsubscribeKeepsSubclassBreaksInvariantTest =
    init
      .then(subscribe(Present({ who: A3 }), Cc))
      .then(bugUnsubscribeKeepsSubclass(A3, Cc))
      .expect(not(inheritedSubclassBoundedBySuper) and not(invariant))
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A3))

  run bugUnsubscribeKeepsTargetBreaksInvariantTest =
    init
      .then(subscribe(Present({ who: A1 }), At))
      .then(subscribe(Present({ who: A1 }), Bt))
      .then(bugUnsubscribeKeepsTarget(A1, At))
      .expect(not(targetChannelClearedOnUnsubscribe) and not(invariant))
      .then(publish(At))
      .expect(observed.delivered == Set(A1))

  run bugUnsubscribeRemovesOtherBranchBreaksInvariantTest =
    init
      .then(subscribe(Present({ who: A2 }), Bt))
      .then(subscribe(Present({ who: A2 }), Cc))
      .then(bugUnsubscribeRemovesOtherBranch(A2, Cc))
      .expect(not(unrelatedBranchesPreservedOnUnsubscribe) and not(invariant))
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set())

  run bugUnsubscribeSubclassRemovesSuperBreaksInvariantTest =
    init
      .then(subscribe(Present({ who: A3 }), Cc))
      .then(bugUnsubscribeSubclassRemovesSuper(A3))
      .expect(not(superclassPreservedOnSubclassUnsubscribe) and not(invariant))
      .then(publish(Cc))
      .expect(observed.delivered == Set())

  run bugUnsubscribeAllKeepsSubclassBreaksInvariantTest =
    init
      .then(subscribe(Present({ who: A3 }), Cc))
      .then(bugUnsubscribeAllKeepsSubclass(A3))
      .expect(not(unsubscribeAllClearsSubscriber) and not(inheritedSubclassBoundedBySuper) and not(invariant))
      .then(publish(CcAtBt))
      .expect(observed.delivered == Set(A3))

  run bugPublishDeliversStaleBreaksInvariantTest =
    init
      .then(subscribe(Present({ who: A1 }), At))
      .then(bugPublishDeliversStale(At, A3))
      .expect(not(publishDeliversExactEffectiveSubscribers) and not(invariant))
}
