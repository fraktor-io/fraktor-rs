// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a started pool head leaves its parent on one thread while another one ends the system
// by force (#3144).
//
// An actor without a parent is in `orphaned_stopping`, where the end finds it. The end
// closes the routes, takes that table, and then walks the tree from the guardians. A head
// that is recorded after the table is taken, and taken out of its parent before the walk
// comes there, is at neither place. So the head looks at the routes once it has let go of
// its parent. The routes close before the table is taken: whoever is recorded too late
// sees them closed.
//
// | spec | Rust |
// |---|---|
// | `endClosesRoutes` | `SharedTables::cleanup_tables_and_boundary`, `routes_closed` |
// | `endTakesRecords` | `SharedTables::close_tables_and_boundary`, `orphaned_stopping` |
// | `endWalksTree` | `SharedTables::drain_tree_for_stop_all`, with `ActorNode::claim_inactive` |
// | `endClosesFound` | `SharedTables::close_actor_mailboxes_for_stop_all` |
// | `headIsRecorded`, `headIsDetached`, `headLooks` | the steps of `SharedTables::leave_started_router_head` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the head may look
// after the walk has claimed it and before its mailbox closes. The claim decides who closes
// it, so it is closed once. No code of an actor runs in these steps.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
// spec: no counterpart.
// Differences: Pekko has no end by force (#102), and no table of the actors without a parent.
module started_head_leaves_impl {
  import started_head_leaves_rules as contract from "../boundary/started_head_leaves_boundary"

  // fraktor-added: how far the thread of the end is.
  type End = Running | RoutesClosed | RecordsTaken | TreeWalked | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
  type Leave = Started | Recorded | Detached | Left

  // fraktor-added: who has claimed the head, and closes it.
  type Closer = Nobody | TheEnd | TheHead

  // fraktor-added: `isTaken` says that the end holds the record of the head.
  type State = {
    end: End,
    leave: Leave,
    isRecorded: bool,
    isInParent: bool,
    isTaken: bool,
    closer: Closer,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  pure val initial: State = {
    end: Running,
    leave: Started,
    isRecorded: false,
    isInParent: true,
    isTaken: false,
    closer: Nobody,
    seen: contract::initial,
  }

  // fraktor-added: the head at the end of its creation. A head that nobody has claimed closes itself.
  pure def looked(s: State): State =
    if (s.end == Running) { ...s, leave: Left, seen: contract::leaves(s.seen) }
    else if (s.closer == Nobody)
      { ...s, leave: Left, isRecorded: false, closer: TheHead, seen: contract::closes(contract::leaves(s.seen)) }
    else { ...s, leave: Left, isRecorded: false, seen: contract::leaves(s.seen) }

  // fraktor-added: the end has walked the tree and what it took from the table.
  pure def walked(s: State): State = {
    val finds = s.closer == Nobody and (s.isTaken or s.isInParent)
    { ...s, end: TreeWalked, isInParent: false, closer: if (finds) TheEnd else s.closer }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  action init: bool = state' = initial

  // fraktor-added: `routes_closed`.
  action endClosesRoutes: bool = all {
    state.end == Running,
    state' = { ...state, end: RoutesClosed, seen: contract::ends(state.seen) },
  }

  // fraktor-added: takes `orphaned_stopping`.
  action endTakesRecords: bool = all {
    state.end == RoutesClosed,
    state' = { ...state, end: RecordsTaken, isTaken: state.isRecorded, isRecorded: false },
  }

  // fraktor-added: walks the tree and claims whom it finds.
  action endWalksTree: bool = all {
    state.end == RecordsTaken,
    state' = walked(state),
  }

  // fraktor-added: closes the mailboxes of those whom it has claimed.
  action endClosesFound: bool = all {
    state.end == TreeWalked,
    state' = {
      ...state,
      end: Ended,
      seen: contract::hasEnded(if (state.closer == TheEnd) contract::closes(state.seen) else state.seen),
    },
  }

  // fraktor-added: puts the head in `orphaned_stopping`.
  action headIsRecorded: bool = all {
    state.leave == Started,
    state' = { ...state, leave: Recorded, isRecorded: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
  action headIsDetached: bool = all {
    state.leave == Recorded,
    state' = { ...state, leave: Detached, isInParent: false },
  }

  // fraktor-added: looks whether the routes are closed.
  action headLooks: bool = all {
    state.leave == Detached,
    state' = looked(state),
  }

  // fraktor-added: both calls are over.
  action rest: bool = all {
    state.end == Ended,
    state.leave == Left,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    endClosesRoutes,
    endTakesRecords,
    endWalksTree,
    endClosesFound,
    headIsRecorded,
    headIsDetached,
    headLooks,
    rest,
  }

  // fraktor-added: negative control, the head leaves without a look, although nobody will find it.
  action mutantHeadLooksNowhere: bool = all {
    state.leave == Detached,
    state.end != Running,
    state.end != RoutesClosed,
    state.closer == Nobody,
    not(state.isTaken),
    state' = { ...state, leave: Left, seen: contract::leaves(state.seen) },
  }

  // fraktor-added: the walks of `mutantHeadLooksNowhere`.
  action mutantStepHeadLooksNowhere: bool = any { step, mutantHeadLooksNowhere }

  // fraktor-added: once the end has taken the table, a head that it will not find has still to look.
  val aLostHeadLooks: bool =
    (Set(RecordsTaken, TreeWalked, Ended).contains(state.end) and state.closer == Nobody
      and not(state.isTaken) and not(state.isInParent)) implies state.leave == Detached

  // fraktor-added: the promises, and what they rest on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    aLostHeadLooks,
    state.closer == TheHead implies (state.leave == Left and state.seen.head == contract::Closed),
    state.closer == Nobody implies state.seen.head == contract::Open,
  }

  // fraktor-added: the race of #3144. The end looks for the head at both places in vain.
  run aHeadThatTheEndMissesClosesItselfTest = init
    .then(endClosesRoutes).then(endTakesRecords).then(headIsRecorded).then(headIsDetached).then(endWalksTree)
    .expect(state.closer == Nobody and state.seen.head == contract::Open and invariant)
    .then(headLooks).expect(state.closer == TheHead and state.seen.routee == contract::Closed and invariant)
    .then(endClosesFound).expect(state.seen.system == contract::Ended and invariant)

  // fraktor-added: the end claims the head first, and closes it after the head has looked.
  run aHeadThatTheEndClaimsIsLeftToItTest = init
    .then(headIsRecorded).then(headIsDetached).then(endClosesRoutes).then(endTakesRecords).then(endWalksTree)
    .then(headLooks).expect(state.closer == TheEnd and state.seen.head == contract::Open and invariant)
    .then(endClosesFound).expect(state.seen.head == contract::Closed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run aHeadGoesOnWhileTheSystemRunsTest = init
    .then(headIsRecorded).then(headIsDetached).then(headLooks)
    .expect(state.isRecorded and state.seen.head == contract::Open and state.seen.routee == contract::Open and invariant)

  // fraktor-added: the negative control breaks the promise that nobody stays behind.
  run mutantHeadLooksNowhereTest = init
    .then(endClosesRoutes).then(endTakesRecords).then(headIsRecorded).then(headIsDetached).then(endWalksTree)
    .then(mutantHeadLooksNowhere).then(endClosesFound)
    .expect(not(contract::nobodyStaysBehind(state.seen)) and not(invariant))
}
