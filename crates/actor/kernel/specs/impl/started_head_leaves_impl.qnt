// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How an actor leaves its parent on one thread while another one ends the system by force
// (#3144, #3148).
//
// An actor without a parent is in `orphaned_stopping`, where the end finds it. The end
// closes the routes, takes that table, and then walks the tree from the guardians. An actor
// that is recorded after the table is taken, and that the walk does not find in the tree, is
// at neither place. So the call that takes it out looks at the routes once the actor is
// recorded and out of its parent. The routes close before the table is taken: whoever is
// recorded too late sees them closed.
//
// There are three ways out of a parent. A started head is recorded first and then taken out.
// The others are taken out first: a parent that has ended, or a refused head, gives its
// children away and then records them. Where the end has walked the tree before that,
// nothing is left to record, and the call is over.
//
// | spec | Rust |
// |---|---|
// | `endClosesRoutes` | `SharedTables::cleanup_tables_and_boundary`, `routes_closed` |
// | `endTakesRecords` | `SharedTables::close_tables_and_boundary`, `orphaned_stopping` |
// | `endWalksTree` | `SharedTables::drain_tree_for_stop_all`, with `ActorNode::claim_inactive` |
// | `endClosesFound` | `SharedTables::close_actor_mailboxes_for_stop_all` |
// | `leaverIsRecorded`, `leaverIsDetached`, `leaverLooks` of a `StartedHead` | the steps of `SharedTables::leave_started_router_head` |
// | the same of a `RefusedHead` | `SharedTables::abort_rejected_router_head`, with `release_leftover_children` below `leave_children_of_refused_head` |
// | the same of an `EndedParent` | `SharedTables::finalize_actor_node`, with `release_leftover_children` below `teardown_leftover_children` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the call may look
// after the walk has claimed the actor and before its mailbox closes. The claim decides who closes
// it, so it is closed once. No code of an actor runs in these steps.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:132-146
// spec: no counterpart.
// Differences: Pekko has no end by force (#102), and no table of the actors without a parent.
module started_head_leaves_impl {
  import started_head_leaves_rules as contract from "../boundary/started_head_leaves_boundary"

  // fraktor-added: how far the thread of the end is.
  type End = Running | RoutesClosed | RecordsTaken | TreeWalked | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
  type Leave = InPlace | Recorded | Detached | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  type Way = StartedHead | RefusedHead | EndedParent

  // fraktor-added: who has claimed the actor that leaves, and closes it.
  type Closer = Nobody | TheEnd | TheLeaver

  // fraktor-added: `isInParent` says that the walk of the tree comes to the actor, and `isTaken` that the end holds its record.
  type State = {
    way: Way,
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
  pure def initial(way: Way): State = {
    way: way,
    end: Running,
    leave: InPlace,
    isRecorded: false,
    isInParent: true,
    isTaken: false,
    closer: Nobody,
    seen: contract::initial,
  }

  // fraktor-added: only a started head is recorded before it is taken out.
  pure def recordedAfter(way: Way): Leave = if (way == StartedHead) InPlace else Detached

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
  pure def detachedAfter(way: Way): Leave = if (way == StartedHead) Recorded else InPlace

  // fraktor-added: the call looks when both are done.
  pure def looksAfter(way: Way): Leave = if (way == StartedHead) Detached else Recorded

  // fraktor-added: a parent that the end has walked has nobody left to record, and the call is over.
  pure def recorded(s: State): State =
    if (s.way != StartedHead and s.closer == TheEnd) { ...s, leave: Left, seen: contract::leaves(s.seen) }
    else { ...s, leave: Recorded, isRecorded: true }

  // fraktor-added: the end of the call. An actor that nobody has claimed is closed here.
  pure def looked(s: State): State =
    if (s.end == Running) { ...s, leave: Left, seen: contract::leaves(s.seen) }
    else if (s.closer == Nobody)
      { ...s, leave: Left, isRecorded: false, closer: TheLeaver, seen: contract::closes(contract::leaves(s.seen)) }
    else { ...s, leave: Left, isRecorded: false, seen: contract::leaves(s.seen) }

  // fraktor-added: the end has walked the tree and what it took from the table.
  pure def walked(s: State): State = {
    val finds = s.closer == Nobody and (s.isTaken or s.isInParent)
    { ...s, end: TreeWalked, isInParent: false, closer: if (finds) TheEnd else s.closer }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  action begins(way: Way): bool = state' = initial(way)

  // fraktor-added: every way out of a parent.
  action init: bool = {
    nondet way = oneOf(Set(StartedHead, RefusedHead, EndedParent))
    begins(way)
  }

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

  // fraktor-added: puts the actor in `orphaned_stopping`.
  action leaverIsRecorded: bool = all {
    state.leave == recordedAfter(state.way),
    state' = recorded(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:752-762
  action leaverIsDetached: bool = all {
    state.leave == detachedAfter(state.way),
    state' = { ...state, leave: Detached, isInParent: false },
  }

  // fraktor-added: looks whether the routes are closed.
  action leaverLooks: bool = all {
    state.leave == looksAfter(state.way),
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
    leaverIsRecorded,
    leaverIsDetached,
    leaverLooks,
    rest,
  }

  // fraktor-added: the broken rule of the negative controls. A call ends without a look, although nobody will find the actor.
  action mutantLooksNowhere(way: Way): bool = all {
    state.way == way,
    state.leave == looksAfter(way),
    state.end != Running,
    state.end != RoutesClosed,
    state.closer == Nobody,
    not(state.isTaken),
    state' = { ...state, leave: Left, seen: contract::leaves(state.seen) },
  }

  // fraktor-added: negative control, `leave_started_router_head` does not look.
  action mutantStartedHeadLooksNowhere: bool = all { mutantLooksNowhere(StartedHead) }

  // fraktor-added: negative control, `leave_children_of_refused_head` does not look.
  action mutantRefusedHeadLooksNowhere: bool = all { mutantLooksNowhere(RefusedHead) }

  // fraktor-added: negative control, `teardown_leftover_children` does not look.
  action mutantEndedParentLooksNowhere: bool = all { mutantLooksNowhere(EndedParent) }

  // fraktor-added: the walks of `mutantStartedHeadLooksNowhere`.
  action mutantStepStartedHeadLooksNowhere: bool = any { step, mutantStartedHeadLooksNowhere }

  // fraktor-added: the walks of `mutantRefusedHeadLooksNowhere`.
  action mutantStepRefusedHeadLooksNowhere: bool = any { step, mutantRefusedHeadLooksNowhere }

  // fraktor-added: the walks of `mutantEndedParentLooksNowhere`.
  action mutantStepEndedParentLooksNowhere: bool = any { step, mutantEndedParentLooksNowhere }

  // fraktor-added: once the end has taken the table, the call of an actor that it will not find is not over.
  val aLostActorIsLookedAfter: bool =
    (Set(RecordsTaken, TreeWalked, Ended).contains(state.end) and state.closer == Nobody
      and not(state.isTaken) and not(state.isInParent)) implies Set(Recorded, Detached).contains(state.leave)

  // fraktor-added: the promises, and what they rest on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    aLostActorIsLookedAfter,
    state.closer == TheLeaver implies (state.leave == Left and state.seen.leaver == contract::Closed),
    state.closer == Nobody implies state.seen.leaver == contract::Open,
  }

  // fraktor-added: the race of #3144. The end looks for the head at both places in vain.
  run aHeadThatTheEndMissesIsClosedTest = begins(StartedHead)
    .then(endClosesRoutes).then(endTakesRecords).then(leaverIsRecorded).then(leaverIsDetached).then(endWalksTree)
    .expect(state.closer == Nobody and state.seen.leaver == contract::Open and invariant)
    .then(leaverLooks).expect(state.closer == TheLeaver and state.seen.below == contract::Closed and invariant)
    .then(endClosesFound).expect(state.seen.system == contract::Ended and invariant)

  // fraktor-added: the same race for the routee of a refused head.
  run aRouteeThatTheEndMissesIsClosedTest = begins(RefusedHead)
    .then(endClosesRoutes).then(endTakesRecords).then(leaverIsDetached).then(endWalksTree).then(leaverIsRecorded)
    .expect(state.closer == Nobody and state.seen.leaver == contract::Open and invariant)
    .then(leaverLooks).expect(state.closer == TheLeaver and state.seen.below == contract::Closed and invariant)
    .then(endClosesFound).expect(state.seen.system == contract::Ended and invariant)

  // fraktor-added: the race of #3148, for a child that its ended parent leaves over.
  run aLeftoverChildThatTheEndMissesIsClosedTest = begins(EndedParent)
    .then(endClosesRoutes).then(endTakesRecords).then(leaverIsDetached).then(endWalksTree).then(leaverIsRecorded)
    .expect(state.closer == Nobody and state.seen.leaver == contract::Open and invariant)
    .then(leaverLooks).expect(state.closer == TheLeaver and state.seen.below == contract::Closed and invariant)
    .then(endClosesFound).expect(state.seen.system == contract::Ended and invariant)

  // fraktor-added: the end claims the head first, and closes it after the call has looked.
  run aHeadThatTheEndClaimsIsLeftToItTest = begins(StartedHead)
    .then(leaverIsRecorded).then(leaverIsDetached).then(endClosesRoutes).then(endTakesRecords).then(endWalksTree)
    .then(leaverLooks).expect(state.closer == TheEnd and state.seen.leaver == contract::Open and invariant)
    .then(endClosesFound).expect(state.seen.leaver == contract::Closed and invariant)

  // fraktor-added: the end has walked the tree first, so the parent has nobody to give away.
  run aParentThatTheEndHasWalkedRecordsNobodyTest = begins(EndedParent)
    .then(endClosesRoutes).then(endTakesRecords).then(endWalksTree).then(leaverIsDetached).then(leaverIsRecorded)
    .expect(state.leave == Left and not(state.isRecorded) and state.closer == TheEnd and invariant)
    .then(endClosesFound).expect(state.seen.below == contract::Closed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run aHeadGoesOnWhileTheSystemRunsTest = begins(StartedHead)
    .then(leaverIsRecorded).then(leaverIsDetached).then(leaverLooks)
    .expect(state.isRecorded and state.seen.leaver == contract::Open and state.seen.below == contract::Open and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  run aRouteeGoesOnWhileTheSystemRunsTest = begins(RefusedHead)
    .then(leaverIsDetached).then(leaverIsRecorded).then(leaverLooks)
    .expect(state.isRecorded and state.seen.leaver == contract::Open and state.seen.below == contract::Open and invariant)

  // fraktor-added: the negative control of a started head breaks the promise that nobody stays behind.
  run mutantStartedHeadLooksNowhereTest = begins(StartedHead)
    .then(endClosesRoutes).then(endTakesRecords).then(leaverIsRecorded).then(leaverIsDetached).then(endWalksTree)
    .then(mutantStartedHeadLooksNowhere).then(endClosesFound)
    .expect(not(contract::nobodyStaysBehind(state.seen)) and not(invariant))

  // fraktor-added: the negative control of a refused head breaks the same promise.
  run mutantRefusedHeadLooksNowhereTest = begins(RefusedHead)
    .then(endClosesRoutes).then(endTakesRecords).then(leaverIsDetached).then(leaverIsRecorded).then(endWalksTree)
    .then(mutantRefusedHeadLooksNowhere).then(endClosesFound)
    .expect(not(contract::nobodyStaysBehind(state.seen)) and not(invariant))

  // fraktor-added: the negative control of an ended parent breaks the same promise.
  run mutantEndedParentLooksNowhereTest = begins(EndedParent)
    .then(endClosesRoutes).then(endTakesRecords).then(leaverIsDetached).then(leaverIsRecorded).then(endWalksTree)
    .then(mutantEndedParentLooksNowhere).then(endClosesFound)
    .expect(not(contract::nobodyStaysBehind(state.seen)) and not(invariant))
}
