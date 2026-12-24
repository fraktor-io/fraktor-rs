// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: ActorRefProvider.scala:691-708,739-762, Mailboxes.scala:157-200,314-321,
// routing/RoutedActorCell.scala:114-128,203-215 and routing/RouterConfig.scala:212.
module router_mailbox_selection {
  import mailbox_queue_selection as selection from "./interface/mailbox_selection_contract"

  type Input = {
    name: str,
    pool: bool,
    mailbox: str,
    headNeedsControl: bool,
    routeeDispatcherNeedsControl: bool,
    routeeActorNeedsControl: bool,
    instances: int,
    // A deployment at the routees' paths names a dispatcher that is not configured.
    routeeDeployment: bool,
    // A deployment at the routees' paths names a mailbox whose queue factory throws.
    routeeQueueThrows: bool,
    // After the creation, the pool grows by one routee.
    grow: bool,
  }

  type MailboxObservation = {
    mailboxCapacity: int,
    stashCapacity: int,
    delivered: List[str],
  }

  type Mode = Fixed | DropHeadMailbox | SkipHeadCheck | SkipRouteeDispatcherCheck | SkipRouteeActorCheck
    | DropRefusedRoutee | IgnoreGrowthRefusal | UnwindRefusedRouteeQueue

  pure def request(name: str): Input = {
    name: name, pool: true, mailbox: "", headNeedsControl: false,
    routeeDispatcherNeedsControl: false, routeeActorNeedsControl: false,
    instances: 1, routeeDeployment: false, routeeQueueThrows: false, grow: false,
  }

  pure val headDefault = { mailboxCapacity: 3, stashCapacity: 5, delivered: selection::fifo }
  pure val routeeDefault = { mailboxCapacity: 4, stashCapacity: 7, delivered: selection::priority }
  pure val sharedControl = { mailboxCapacity: 2, stashCapacity: 19, delivered: selection::boundedPriority }
  pure val sharedBounded = { ...sharedControl, delivered: selection::boundedFifo }

  // Each case gives the expected mailboxes in creation order. An empty list is a refusal.
  pure val cases = [
    ({ ...request("pool-shared-control"), mailbox: "bounded-control",
       routeeDispatcherNeedsControl: true, routeeActorNeedsControl: true }, [sharedControl, sharedControl]),
    ({ ...request("pool-shared-bounded"), mailbox: "bounded" }, [sharedBounded, sharedBounded]),
    (request("pool-without-mailbox"), [headDefault, routeeDefault]),
    ({ ...request("pool-stash-falls-back"), mailbox: "control-fallback" },
      [{ ...sharedControl, stashCapacity: 5 }, { ...sharedControl, stashCapacity: 7 }]),
    ({ ...request("pool-explicit-default-mailbox"), mailbox: "default", headNeedsControl: true },
      [{ ...sharedControl, stashCapacity: 5 }, { ...sharedControl, stashCapacity: 7 }]),
    ({ ...request("pool-head-dispatcher-rejects"), mailbox: "bounded", headNeedsControl: true }, []),
    ({ ...request("pool-routee-dispatcher-rejects"), mailbox: "bounded", routeeDispatcherNeedsControl: true }, []),
    ({ ...request("pool-routee-actor-rejects"), mailbox: "bounded", routeeActorNeedsControl: true }, []),
    ({ ...request("group-head-shared"), pool: false, mailbox: "bounded-control" }, [sharedControl]),
    ({ ...request("group-head-rejects"), pool: false, mailbox: "bounded", headNeedsControl: true }, []),
    ({ ...request("pool-routee-deployment-rejects"), routeeDeployment: true }, []),
    ({ ...request("pool-grows"), instances: 0, grow: true }, [headDefault]),
    ({ ...request("pool-grows-into-rejected-deployment"), instances: 0, routeeDeployment: true, grow: true },
      [headDefault]),
    ({ ...request("pool-routee-queue-throws"), routeeQueueThrows: true }, []),
    ({ ...request("pool-grows-into-throwing-queue"), instances: 0, routeeQueueThrows: true, grow: true },
      [headDefault]),
  ]

  // What growing the pool by one routee leaves: "" when it does not grow.
  pure def expectedGrowth(r: Input): str =
    if (not(r.grow)) "" else if (r.routeeDeployment or r.routeeQueueThrows) "head-failed" else "added"


  pure def mailboxKind(mailbox: str): str =
    if (Set("control-fallback", "default").contains(mailbox)) "bounded-control" else mailbox

  pure def observeMailbox(queue: str, mailbox: str, dispatcherCapacity: int, dispatcherStash: int): MailboxObservation = {
    val capacity = if (mailbox == "") dispatcherCapacity else 2
    val stash = if (Set("bounded", "bounded-control").contains(mailbox)) 19 else dispatcherStash
    val delivered = selection::delivery(queue, capacity)
    { mailboxCapacity: capacity, stashCapacity: stash, delivered: delivered }
  }

  pure def createRouter(r: Input, mode: Mode): List[MailboxObservation] = {
    val headMailbox = if (mode == DropHeadMailbox) "" else r.mailbox
    val headQueue = selection::chooseQueue({
      ...selection::request(r.name),
      mailbox: mailboxKind(headMailbox),
      dispatcher: "named",
      dispatcherKind: if (r.headNeedsControl) "bounded-control" else "bounded",
      dispatcherNeed: if (r.headNeedsControl) "bounded-control" else "",
    }, if (mode == SkipHeadCheck) selection::SkipExplicitDispatcherCheck else selection::Fixed).kind
    val routeeQueue = selection::chooseQueue({
      ...selection::request(r.name),
      mailbox: mailboxKind(r.mailbox),
      dispatcher: "named",
      dispatcherKind: "bounded-control",
      dispatcherNeed: if (r.routeeDispatcherNeedsControl) "bounded-control" else "",
      actorNeed: if (r.routeeActorNeedsControl and mode != SkipRouteeActorCheck) "control" else "",
    }, if (mode == SkipRouteeDispatcherCheck) selection::SkipExplicitDispatcherCheck else selection::Fixed).kind
    val headObservation = observeMailbox(headQueue, headMailbox, 3, 5)
    if (headQueue == "missing") []
    else if (not(r.pool)) [headObservation]
    else if (routeeQueue == "missing") []
    else if (r.instances == 0) [headObservation]
    // A refused routee leaves no pool: a child pool is refused before the
    // head is registered, and a top-level one fails the user guardian when it
    // starts the head (#1205).
    else if (r.routeeDeployment) (if (mode == DropRefusedRoutee) [headObservation] else [])
    // A routee whose queue factory throws is refused the same way; before #1186
    // the thrown value unwound out of the creation and left the head registered.
    else if (r.routeeQueueThrows) (if (mode == UnwindRefusedRouteeQueue) [headObservation] else [])
    else [headObservation, observeMailbox(routeeQueue, r.mailbox, 4, 7)]
  }

  // A routee the head adds while it runs is refused in the head, which fails.
  pure def growRouter(r: Input, mode: Mode): str =
    if (not(r.grow)) ""
    else if (r.routeeQueueThrows) "head-failed"
    else if (not(r.routeeDeployment)) "added"
    else if (mode == IgnoreGrowthRefusal) "unchanged"
    else "head-failed"

  var cursor: int
  var input: Input
  var observed: List[MailboxObservation]
  var growth: str

  action init = all { cursor' = 0, input' = request(""), observed' = [], growth' = "" }

  action create(mode: Mode): bool = all {
    cursor < cases.length(),
    cursor' = cursor + 1,
    input' = cases.nth(cursor)._1,
    observed' = createRouter(cases.nth(cursor)._1, mode),
    growth' = growRouter(cases.nth(cursor)._1, mode),
  }

  action step = create(Fixed)
  action withoutHeadMailbox = create(DropHeadMailbox)
  action withoutHeadCheck = create(SkipHeadCheck)
  action withoutRouteeDispatcherCheck = create(SkipRouteeDispatcherCheck)
  action withoutRouteeActorCheck = create(SkipRouteeActorCheck)
  action withRefusedRouteeDropped = create(DropRefusedRoutee)
  action withGrowthRefusalIgnored = create(IgnoreGrowthRefusal)
  action withRefusedRouteeQueueUnwound = create(UnwindRefusedRouteeQueue)

  val complete = cursor == cases.length()
  val invariant =
    if (cursor == 0) true
    else observed == cases.nth(cursor - 1)._2 and growth == expectedGrowth(cases.nth(cursor - 1)._1)

  run selectsRouterMailboxesTest = init.then(cases.length().reps(_ => step.expect(invariant))).expect(complete)

  // #1186: a routee refused by its deployment or by its queue factory refuses
  // the whole pool, and one the head adds while it runs fails the head.
  val refusedRouteeLeavesNoPool =
    if (not(input.routeeDeployment or input.routeeQueueThrows)) true
    else if (input.grow) growth == "head-failed"
    else observed == []

  run refusedRouteeLeavesNoPoolTest =
    init.then(cases.length().reps(_ => step.expect(invariant and refusedRouteeLeavesNoPool))).expect(complete)

  // --- Negative control tests (each mutant violates invariant with exact divergent state) ---

  run bugDropHeadMailboxTest =
    init
      .then(withoutHeadMailbox)
      .expect(
        input.name == "pool-shared-control"
          and observed == [headDefault, sharedControl]
          and growth == ""
          and not(invariant)
      )

  run bugSkipHeadCheckTest =
    init
      .then(5.reps(_ => step.expect(invariant)))
      .then(withoutHeadCheck)
      .expect(
        input.name == "pool-head-dispatcher-rejects"
          and observed == [sharedBounded, sharedBounded]
          and growth == ""
          and not(invariant)
      )

  run bugSkipRouteeDispatcherCheckTest =
    init
      .then(6.reps(_ => step.expect(invariant)))
      .then(withoutRouteeDispatcherCheck)
      .expect(
        input.name == "pool-routee-dispatcher-rejects"
          and observed == [sharedBounded, sharedBounded]
          and growth == ""
          and not(invariant)
      )

  run bugSkipRouteeActorCheckTest =
    init
      .then(7.reps(_ => step.expect(invariant)))
      .then(withoutRouteeActorCheck)
      .expect(
        input.name == "pool-routee-actor-rejects"
          and observed == [sharedBounded, sharedBounded]
          and growth == ""
          and not(invariant)
      )

  run bugDropRefusedRouteeTest =
    init
      .then(10.reps(_ => step.expect(invariant)))
      .then(withRefusedRouteeDropped)
      .expect(
        input.name == "pool-routee-deployment-rejects"
          and observed == [headDefault]
          and growth == ""
          and not(invariant)
          and not(refusedRouteeLeavesNoPool)
      )

  run bugIgnoreGrowthRefusalTest =
    init
      .then(12.reps(_ => step.expect(invariant)))
      .then(withGrowthRefusalIgnored)
      .expect(
        input.name == "pool-grows-into-rejected-deployment"
          and observed == [headDefault]
          and growth == "unchanged"
          and not(invariant)
          and not(refusedRouteeLeavesNoPool)
      )

  run bugUnwindRefusedRouteeQueueTest =
    init
      .then(13.reps(_ => step.expect(invariant)))
      .then(withRefusedRouteeQueueUnwound)
      .expect(
        input.name == "pool-routee-queue-throws"
          and observed == [headDefault]
          and growth == ""
          and not(invariant)
          and not(refusedRouteeLeavesNoPool)
      )
}
