// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: Dispatchers.scala:225-232, Mailboxes.scala:157-212,227-237,272-278 and reference.conf:703-731.
// The control-aware traits inherit multiple consumer semantics (Mailbox.scala:538,897,918-923).
module mailbox_queue_selection {
  // A zero in the input means the configuration leaves that capacity unset.
  type Capacities = { mailbox: int, stash: int }
  type Request = {
    name: str,
    mailbox: str,
    dispatcher: str,
    balancing: bool,
    overflowAttempts: int,
    dispatcherKind: str,
    defaultDispatcherKind: str,
    defaultKind: str,
    mailboxCaps: Capacities,
    dispatcherCaps: Capacities,
    defaultCaps: Capacities,
    actorNeed: str,
    dispatcherNeed: str,
    defaultDispatcherNeed: str,
    actorBinding: str,
    dispatcherBinding: str,
  }
  type Queue = { kind: str, capacity: int }
  type Mode =
    | Fixed | NoFallback | SkipExplicitDispatcherCheck | RejectBalancingControl
    | IgnoreDefaultKind | IgnoreEmptyDispatcherStash | SkipDefaultStash
    | PreferDefaultMailboxStash | SkipBuiltinLookup | SkipBuiltinInheritance
    | SkipDefaultDispatcherRequirement | SkipNamedDispatcherFallback

  pure val unset = { mailbox: 0, stash: 0 }
  pure val defaultBoundedCapacity = 1000

  pure def request(name: str): Request = {
    name: name, mailbox: "", dispatcher: "omitted", balancing: false, overflowAttempts: defaultBoundedCapacity + 2,
    dispatcherKind: "", defaultDispatcherKind: "",
    defaultKind: "unbounded", mailboxCaps: unset, dispatcherCaps: unset, defaultCaps: { ...unset, mailbox: 2 },
    actorNeed: "", dispatcherNeed: "", defaultDispatcherNeed: "", actorBinding: "", dispatcherBinding: "",
  }

  pure val fifo = ["first", "control", "last"]
  pure val boundedFifo = ["first", "control"]
  pure val priority = ["control", "first", "last"]
  pure val boundedPriority = ["control", "first"]
  pure val rejected = ["rejected"]
  pure val controlRequirements = Set("control", "unbounded-control", "bounded-control")
  pure val boundedKinds = Set("bounded", "bounded-deque", "bounded-control")
  pure val builtinMailboxes = boundedKinds.union(Set("unbounded", "unbounded-deque", "control", "logger"))
  pure val missingQueue = { kind: "missing", capacity: 0 }

  pure def withCapacity(kind: str, capacity: int): Queue = {
    kind: kind,
    capacity: if (not(boundedKinds.contains(kind))) 0
      else if (capacity > 0) capacity else defaultBoundedCapacity,
  }

  pure def defaultQueue(r: Request, capacity: int): Queue =
    if (r.defaultKind != "") withCapacity(r.defaultKind, capacity)
    else if (capacity > 0) withCapacity("bounded", capacity)
    else withCapacity("unbounded", 0)

  pure def namedMailbox(r: Request, name: str, mode: Mode): Queue =
    if (name == "default") defaultQueue(r, r.defaultCaps.mailbox)
    else if (mode == SkipBuiltinLookup or not(builtinMailboxes.contains(name))) missingQueue
    else {
      val own = if (r.mailbox == name) r.mailboxCaps.mailbox else 0
      val inherited = if (mode == SkipBuiltinInheritance) 0 else r.defaultCaps.mailbox
      withCapacity(name, if (own > 0) own else inherited)
    }

  pure def boundMailbox(need: str, override: str): str =
    if (override != "") override
    else if (need == "deque") "unbounded-deque"
    else if (need == "unbounded-control") "control"
    else if (need == "multiple-consumer") "unbounded"
    else if (Set("bounded", "control", "bounded-control").contains(need)) need
    else "missing"

  pure def satisfies(queue: str, need: str): bool =
    need == "" or need == "multiple-consumer"
      or (need == "deque" and Set("unbounded-deque", "bounded-deque").contains(queue))
      or (need == "bounded" and boundedKinds.contains(queue))
      or (need == "control" and Set("control", "bounded-control").contains(queue))
      or (need == "unbounded-control" and queue == "control")
      or (need == "bounded-control" and queue == "bounded-control")

  pure def verified(queue: Queue, actor: str, dispatcher: str): Queue =
    if (not(satisfies(queue.kind, actor) and satisfies(queue.kind, dispatcher))) missingQueue
    else queue

  pure def chooseQueue(r: Request, mode: Mode): Queue = {
    val named = r.dispatcher == "named"
    val capacity = if (named and r.dispatcherCaps.mailbox > 0) r.dispatcherCaps.mailbox else r.defaultCaps.mailbox
    val hasDispatcherKind = r.dispatcherKind != ""
      or (mode != SkipNamedDispatcherFallback and r.defaultDispatcherKind != "")
    val chosen = if (r.mailbox != "") namedMailbox(r, r.mailbox, mode)
      else if (r.dispatcherKind != "") withCapacity(r.dispatcherKind, capacity)
      else defaultQueue(r, capacity)
    val rawDispatcherNeed = if (r.dispatcherNeed != "") r.dispatcherNeed
      else if (mode == SkipNamedDispatcherFallback) ""
      else r.defaultDispatcherNeed
    val skipDefaultRequirement = mode == SkipDefaultDispatcherRequirement
      and r.dispatcher == "omitted" and r.mailbox == "" and r.actorNeed == ""
    val dispatcher = if (skipDefaultRequirement) ""
      else if (r.balancing and rawDispatcherNeed == "") "multiple-consumer"
      else rawDispatcherNeed
    val canBalance = dispatcher == "multiple-consumer"
      or (mode != RejectBalancingControl and controlRequirements.contains(dispatcher))
    val actorMailbox = namedMailbox(r, boundMailbox(r.actorNeed, r.actorBinding), mode)
    val actorQueue = verified(actorMailbox, r.actorNeed, dispatcher)
    if (r.balancing and not(canBalance)) missingQueue
    else if (r.mailbox != "" or (named and hasDispatcherKind)) {
      val required = if (mode == SkipExplicitDispatcherCheck) "" else dispatcher
      verified(chosen, r.actorNeed, required)
    } else if (r.actorNeed != "" and (actorQueue.kind != "missing" or mode == NoFallback)) actorQueue
    else if (dispatcher != "") {
      val mailbox = namedMailbox(r, boundMailbox(dispatcher, r.dispatcherBinding), mode)
      verified(mailbox, r.actorNeed, dispatcher)
    } else if (r.actorNeed != "") missingQueue
    else if (mode == IgnoreDefaultKind and r.dispatcher == "omitted") withCapacity("unbounded", 0)
    else defaultQueue(r, capacity)
  }

  pure def delivery(queue: str, capacity: int): List[str] =
    if (queue == "missing") rejected
    else if (capacity == 1) ["first"]
    else if (queue == "bounded-control" and capacity == 2) boundedPriority
    else if (Set("control", "bounded-control").contains(queue)) priority
    else if (capacity == 2) boundedFifo
    else fifo
}

// Each step creates one actor, delivers a three-message burst, then measures
// the first dead letter in a fresh burst and first overflow when stashing one at a time.
module mailbox_selection {
  import mailbox_queue_selection.*

  type Observation = { delivered: List[str], firstDeadLetter: int, firstStashOverflow: int }

  pure def outcome(delivered: List[str], deadLetter: int, stashOverflow: int): Observation =
    { delivered: delivered, firstDeadLetter: deadLetter, firstStashOverflow: stashOverflow }

  pure def stashCapacity(r: Request, mode: Mode): int = {
    val dispatcher = if (r.dispatcher == "empty" and mode == IgnoreEmptyDispatcherStash) 0 else r.dispatcherCaps.stash
    val default = if (mode == SkipDefaultStash) 0 else r.defaultCaps.stash
    if (r.mailbox != "" and r.mailbox != "default" and r.mailboxCaps.stash > 0) r.mailboxCaps.stash
    else if (r.mailbox == "default" and mode == PreferDefaultMailboxStash and default > 0) default
    else if (dispatcher > 0) dispatcher
    else default
  }

  // Zero in the observation means no overflow during the probe.
  pure def firstOverflow(capacity: int, attempts: int): int =
    if (capacity == 0 or capacity >= attempts) 0 else capacity + 1

  pure def observe(r: Request, mode: Mode): Observation = {
    val queue = chooseQueue(r, mode)
    if (queue.kind == "missing") outcome(rejected, 0, 0)
    else outcome(
      delivery(queue.kind, queue.capacity),
      firstOverflow(queue.capacity, r.overflowAttempts),
      firstOverflow(stashCapacity(r, mode), r.overflowAttempts),
    )
  }

  pure val cases = [
    (request("default"), outcome(fifo, 0, 0)),
    ({ ...request("explicit-mailbox"), mailbox: "control", dispatcher: "named", dispatcherKind: "bounded" },
       outcome(priority, 0, 0)),
    ({ ...request("explicit-dispatcher"), dispatcher: "named", dispatcherKind: "bounded-control",
       actorNeed: "bounded" }, outcome(boundedPriority, 3, 0)),
    ({ ...request("builtin-bounded-deque-inherits-default"), mailbox: "bounded-deque", actorNeed: "deque",
       defaultCaps: { ...unset, mailbox: 4 } }, outcome(fifo, 5, 0)),
    ({ ...request("actor-binding"), actorNeed: "control" }, outcome(priority, 0, 0)),
    ({ ...request("both-needs"), actorNeed: "bounded", actorBinding: "bounded-control",
       dispatcherNeed: "control" }, outcome(boundedPriority, 3, 0)),
    ({ ...request("fallback-incompatible"), actorNeed: "deque", dispatcherNeed: "bounded",
       dispatcherBinding: "bounded-deque" }, outcome(boundedFifo, 3, 0)),
    ({ ...request("fallback-undefined"), actorNeed: "control", actorBinding: "missing",
       dispatcherNeed: "bounded", dispatcherBinding: "bounded-control" }, outcome(boundedPriority, 3, 0)),
    ({ ...request("default-dispatcher-requirement"), dispatcherKind: "unbounded", dispatcherNeed: "bounded" },
       outcome(boundedFifo, 3, 0)),
    ({ ...request("missing-binding"), actorNeed: "unknown" }, outcome(rejected, 0, 0)),
    ({ ...request("actor-mismatch"), mailbox: "unbounded", actorNeed: "deque" }, outcome(rejected, 0, 0)),
    ({ ...request("dispatcher-mismatch"), mailbox: "unbounded-deque", actorNeed: "deque",
       dispatcherNeed: "bounded" }, outcome(rejected, 0, 0)),
    ({ ...request("conflicting-requirements"), actorNeed: "deque", dispatcherNeed: "control" }, outcome(rejected, 0, 0)),
    ({ ...request("balancing-control"), dispatcher: "named", balancing: true, dispatcherNeed: "control" },
       outcome(priority, 0, 0)),
    ({ ...request("balancing-unbounded-control"), dispatcher: "named", balancing: true,
       dispatcherNeed: "unbounded-control" }, outcome(priority, 0, 0)),
    ({ ...request("balancing-bounded-control"), dispatcher: "named", balancing: true,
       dispatcherNeed: "bounded-control" }, outcome(boundedPriority, 3, 0)),
    ({ ...request("balancing-incompatible-need"), dispatcher: "named", balancing: true,
       dispatcherNeed: "bounded" }, outcome(rejected, 0, 0)),
    ({ ...request("omitted-dispatcher-configured-default"), defaultKind: "control", defaultCaps: unset },
       outcome(priority, 0, 0)),
    ({ ...request("empty-dispatcher-capacity"), dispatcher: "empty", defaultKind: "bounded-control",
       dispatcherCaps: { mailbox: 1, stash: 3 } }, outcome(boundedPriority, 3, 4)),
    ({ ...request("omitted-dispatcher-capacity"), defaultKind: "bounded-control",
       dispatcherCaps: { mailbox: 1, stash: 3 } }, outcome(boundedPriority, 3, 4)),
    ({ ...request("named-dispatcher-capacity"), dispatcher: "named", dispatcherKind: "bounded-control",
       dispatcherCaps: { mailbox: 1, stash: 3 } }, outcome(["first"], 2, 4)),
    ({ ...request("stash-falls-back-to-default"), mailbox: "unbounded-deque", actorNeed: "deque",
       defaultCaps: { ...unset, stash: 2 } }, outcome(fifo, 0, 3)),
    ({ ...request("stash-explicit-default-uses-dispatcher"), mailbox: "default",
       defaultCaps: { ...unset, stash: 1 }, dispatcherCaps: { ...unset, stash: 3 } }, outcome(fifo, 0, 4)),
    ({ ...request("stash-mailbox-wins"), mailbox: "bounded-control", mailboxCaps: { mailbox: 1, stash: 1 },
       defaultCaps: { mailbox: 2, stash: 2 }, dispatcherCaps: { mailbox: 3, stash: 3 } }, outcome(["first"], 2, 2)),
    ({ ...request("builtin-bounded-control-default-1000"), mailbox: "bounded-control", defaultKind: "", defaultCaps: unset },
       outcome(priority, 1001, 0)),
    ({ ...request("builtin-logger"), mailbox: "logger" }, outcome(fifo, 0, 0)),
    ({ ...request("named-dispatcher-inherits-default-requirement"), dispatcher: "named",
       defaultDispatcherNeed: "bounded" }, outcome(boundedFifo, 3, 0)),
    ({ ...request("named-dispatcher-inherits-default-requirement-conflict"), dispatcher: "named",
       defaultDispatcherNeed: "bounded", actorNeed: "deque" }, outcome(rejected, 0, 0)),
    ({ ...request("named-dispatcher-inherits-default-kind"), dispatcher: "named",
       defaultDispatcherKind: "control", actorNeed: "deque" }, outcome(rejected, 0, 0)),
    ({ ...request("named-dispatcher-own-requirement-overrides-default"), dispatcher: "named",
       defaultDispatcherNeed: "bounded", dispatcherNeed: "control" }, outcome(priority, 0, 0)),
    ({ ...request("named-dispatcher-default-kind-uses-default-mailbox"), dispatcher: "named",
       defaultDispatcherKind: "control" }, outcome(fifo, 0, 0)),
    ({ ...request("named-dispatcher-default-kind-rejects-control-need"), dispatcher: "named",
       defaultDispatcherKind: "control", actorNeed: "control" }, outcome(rejected, 0, 0)),
  ]

  var cursor: int
  var input: Request
  var observed: Observation

  action init = all { cursor' = 0, input' = request(""), observed' = outcome([], 0, 0) }

  action create(mode: Mode): bool = all {
    cursor < cases.length(),
    input' = cases.nth(cursor)._1,
    observed' = observe(cases.nth(cursor)._1, mode),
    cursor' = cursor + 1,
  }

  action step = create(Fixed)
  action withoutFallback = create(NoFallback)
  action withoutDefaultDispatcherRequirement = create(SkipDefaultDispatcherRequirement)
  action withoutDispatcherCheck = create(SkipExplicitDispatcherCheck)
  action withoutBalancingControl = create(RejectBalancingControl)
  action withoutDefaultKind = create(IgnoreDefaultKind)
  action withoutEmptyDispatcherStash = create(IgnoreEmptyDispatcherStash)
  action withoutDefaultStash = create(SkipDefaultStash)
  action withDefaultMailboxStashFirst = create(PreferDefaultMailboxStash)
  action withoutBuiltinLookup = create(SkipBuiltinLookup)
  action withoutBuiltinInheritance = create(SkipBuiltinInheritance)
  action withoutNamedDispatcherFallback = create(SkipNamedDispatcherFallback)

  val invariant = if (cursor == 0) true else observed == cases.nth(cursor - 1)._2
  val complete = cursor == cases.length()

  run selectsMailboxesTest = init.then(cases.length().reps(_ => step.expect(invariant))).expect(complete)

  run withoutFallbackBreaksInvariantTest =
    init.then(6.reps(_ => withoutFallback.expect(invariant)))
      .then(withoutFallback)
      .expect(not(invariant) and input.name == "fallback-incompatible" and observed == outcome(rejected, 0, 0))

  run withoutDefaultDispatcherRequirementBreaksInvariantTest =
    init.then(8.reps(_ => withoutDefaultDispatcherRequirement.expect(invariant)))
      .then(withoutDefaultDispatcherRequirement)
      .expect(
        not(invariant) and input.name == "default-dispatcher-requirement" and observed == outcome(fifo, 0, 0)
      )

  run withoutDispatcherCheckBreaksInvariantTest =
    init.then(11.reps(_ => withoutDispatcherCheck.expect(invariant)))
      .then(withoutDispatcherCheck)
      .expect(not(invariant) and input.name == "dispatcher-mismatch" and observed == outcome(fifo, 0, 0))

  run withoutBalancingControlBreaksInvariantTest =
    init.then(13.reps(_ => withoutBalancingControl.expect(invariant)))
      .then(withoutBalancingControl)
      .expect(not(invariant) and input.name == "balancing-control" and observed == outcome(rejected, 0, 0))

  run withoutDefaultKindBreaksInvariantTest =
    init.then(17.reps(_ => withoutDefaultKind.expect(invariant)))
      .then(withoutDefaultKind)
      .expect(not(invariant) and input.name == "omitted-dispatcher-configured-default" and observed == outcome(fifo, 0, 0))

  run withoutEmptyDispatcherStashBreaksInvariantTest =
    init.then(18.reps(_ => withoutEmptyDispatcherStash.expect(invariant)))
      .then(withoutEmptyDispatcherStash)
      .expect(not(invariant) and input.name == "empty-dispatcher-capacity" and observed == outcome(boundedPriority, 3, 0))

  run withoutDefaultStashBreaksInvariantTest =
    init.then(21.reps(_ => withoutDefaultStash.expect(invariant)))
      .then(withoutDefaultStash)
      .expect(not(invariant) and input.name == "stash-falls-back-to-default" and observed == outcome(fifo, 0, 0))

  run withDefaultMailboxStashFirstBreaksInvariantTest =
    init.then(22.reps(_ => withDefaultMailboxStashFirst.expect(invariant)))
      .then(withDefaultMailboxStashFirst)
      .expect(not(invariant) and input.name == "stash-explicit-default-uses-dispatcher" and observed == outcome(fifo, 0, 2))

  run withoutBuiltinLookupBreaksInvariantTest =
    init.then(1.reps(_ => withoutBuiltinLookup.expect(invariant)))
      .then(withoutBuiltinLookup)
      .expect(not(invariant) and input.name == "explicit-mailbox" and observed == outcome(rejected, 0, 0))

  run withoutBuiltinInheritanceBreaksInvariantTest =
    init.then(3.reps(_ => withoutBuiltinInheritance.expect(invariant)))
      .then(withoutBuiltinInheritance)
      .expect(not(invariant) and input.name == "builtin-bounded-deque-inherits-default" and observed == outcome(fifo, 1001, 0))

  run withoutNamedDispatcherFallbackBreaksInvariantTest =
    init.then(26.reps(_ => withoutNamedDispatcherFallback.expect(invariant)))
      .then(withoutNamedDispatcherFallback)
      .expect(
        not(invariant) and input.name == "named-dispatcher-inherits-default-requirement"
          and observed == outcome(fifo, 0, 0)
      )
}
