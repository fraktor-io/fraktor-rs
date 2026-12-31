// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-54,146-171
// - actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:196-199
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:130-134,136-149,172-179
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:60-66,322-350
// - actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:97-137,224-250,267-304
// - actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:73-124
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-347,581-595
// - actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:525-529,752-762
// - actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:541-544,730-733
// - actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:295-299,311-325
// - actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
//
// An executor fails the start of an actor in two ways. It refuses the first run
// (`RejectedExecutionException`), which the dispatcher tries twice and reports. Or
// it cannot be made, as a `thread-pool-executor` with a `fixed-pool-size` of 0: the
// dispatcher makes it at its first use (`Dispatcher.scala:52-54`) and catches only
// `RejectedExecutionException`, so it reports nothing (#3010).
//
// Only the start asks the executor for an attached actor. `point` replaces the
// `UnstartedCell` after `cell.start()` has returned (`RepointableActorRef.scala:129-131`),
// and until then a sender only leaves its message in that cell (`:267-304`). So a message
// that comes while the refusal is still being reported adds no report, and the parent gets
// the refusal (#3873).
//
// Once `cell.start()` has returned, `replaceWith` hands each message that waited to
// `cell.sendMessage` (`RepointableActorRef.scala:224-250`), which asks the executor for that
// message and catches its refusal alone (`dungeon/Dispatch.scala:172-179`). So a refused
// message is reported, does not fail the start, and does not keep the next one from asking.
//
// What an attached actor sends itself in its first run waits in the `UnstartedCell` as well
// (`RepointableActorRef.scala:195-197`, `:267-290`,
// actor-tests/src/test/scala/org/apache/pekko/dispatch/PriorityDispatcherSpec.scala:72-75).
// `replaceWith` empties `sysmsgQueue` ahead of it (`:224-250`), and a run handles the system
// messages first (`dispatch/Mailbox.scala:262-270`). So a `Terminate` that came before
// `cell.start()` returned ends the actor ahead of its own message (#3932). On a balancing
// dispatcher `replaceWith` puts that message on the queue of the team, and only then may a
// teammate take it (`dispatch/BalancingDispatcher.scala:106-109`).
//
// The first run of a balancing member can still be under way when `replaceWith` hands on
// what waited. `replaceWith` hands the system messages to the cell first and then puts the
// member's own message on the queue of the team. A run that takes the message has these
// system messages waiting. Pekko looks at them before or behind the message, as the threads
// happen to meet (`dispatch/Mailbox.scala:262-301`). The contract asks for the order in
// which `replaceWith` hands them on: the system message goes first. A member that it stops
// or suspends does not handle the message. The team has it, and a teammate that is idle is
// asked to run (`dispatch/BalancingDispatcher.scala:100-124`). A bounded queue that is full
// by then refuses it, and it is a dead letter (`dispatch/Mailbox.scala:581-592`).

module rejected_actor_start_contract {
  var systemAlive: bool
  var childRegistered: bool
  var routerNameFree: bool
  var parentRestarts: int
  var lastOutcome: str
  var lastErrorCount: int
  var attachedRouteeDelivered: int
  var refusedPoolRouteesAlive: bool
  var unregisteredSuperviseError: bool
  // The watchers of a refused attached child were told, or what waited in it went
  // to dead letters.
  var refusedChildReleased: bool
  // The head of a pool that was refused after it had started goes on.
  var startedHeadRunning: bool

  action init = all {
    systemAlive' = true,
    childRegistered' = false,
    routerNameFree' = true,
    parentRestarts' = 0,
    lastOutcome' = "init",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = 0,
    refusedPoolRouteesAlive' = false,
    unregisteredSuperviseError' = false,
    refusedChildReleased' = false,
    startedHeadRunning' = false,
  }

  // context.actor_of on a rejecting dispatcher: returns RejectedExecution,
  // keeps the child registered in the parent, and reports 1 dispatcher error.
  action spawnPlainRejected = all {
    systemAlive,
    not(childRegistered),
    systemAlive' = true,
    childRegistered' = true,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "plain_rejected_retained",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Unhandled rejection from context.actor_of fails the parent to its supervisor;
  // restarting the parent with the surviving child on the rejecting dispatcher
  // emits 1 attach rejection + 2 supervision system-message rejections (3 total).
  action spawnPlainUnhandled = all {
    systemAlive,
    parentRestarts < 2,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts + 1,
    lastOutcome' = "unhandled_parent_restarted",
    lastErrorCount' = 3,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Pool router whose router dispatcher rejects returns ConfigurationException
  // carrying RejectedExecutionException and frees the router name. The head uses
  // its dispatcher for the first time as it starts, after its routees
  // (RoutedActorCell.scala:114-130), so the dispatcher reports once.
  action spawnPoolRouterHeadRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_head_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Group router whose router dispatcher rejects returns ConfigurationException
  // carrying RejectedExecutionException and frees the router name.
  action spawnGroupRouterHeadRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "group_head_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Fixed pool router with accepting head dispatcher and rejecting routee
  // dispatcher starts no routee, returns ConfigurationException, and frees the name
  // (1 routee attach rejection; the refused routee gets nothing more).
  action spawnFixedPoolRouteeRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "fixed_pool_routee_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Resizable pool router whose initial_resize routee dispatcher rejects rolls
  // back, returns ConfigurationException, and frees the router name
  // (1 routee attach rejection; the refused routee gets nothing more).
  action spawnResizablePoolRouteeRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "resizable_pool_routee_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Parent suspended N = 1 time spawning a child on a rejecting dispatcher
  // reports 2N + 1 = 3 errors.
  action spawnWhileSuspended = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "suspended_parent_2n_plus_1",
    lastErrorCount' = 3,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // system.actor_of on a rejecting dispatcher fails the guardian and terminates
  // the actor system.
  action systemActorOfRejected = all {
    systemAlive,
    systemAlive' = false,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "system_actor_of_terminated",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Attached pool router whose head dispatcher rejects must not route held or
  // later messages to its routees (#2652, RepointableActorRef.scala:129-131,
  // 224-250).
  action attachedPoolHeadRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_pool_head_rejected_no_routee_delivery",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = 0,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // `cell.start()` of an attached pool throws, here because the resizer fails its initial
  // resize. `point` calls it outside its `try`, so the parent that handles `Supervise`
  // fails (RepointableActorRef.scala:112-135, ActorCell.scala:541-544, 730-733). The pool
  // stays an `UnstartedCell`: nothing starts it again, also when the parent restarts, and
  // no routee takes what the pool was sent before or after (#3039).
  action attachedPoolStartFails = all {
    systemAlive,
    parentRestarts < 2,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts + 1,
    lastOutcome' = "attached_pool_start_failed_never_started",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = 0,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Somebody sends an attached child a message and a system message while the dispatcher
  // reports that the executor refused its start. Both wait in the `UnstartedCell`, so there
  // is no second report (RepointableActorRef.scala:129-131, 267-304,
  // Dispatcher.scala:146-171, #3873).
  action attachedChildRefusedWhileSending = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_child_refused_while_sending",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The same for the head of an attached pool, whose routees get nothing either.
  action attachedPoolHeadRefusedWhileSending = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_pool_head_refused_while_sending",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = 0,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The executor takes the first run of an attached child, and three messages come before
  // `replaceWith` has the lock. It refuses the runs for the first two and takes the one for
  // the third, which finds all three (RepointableActorRef.scala:224-250,
  // dungeon/Dispatch.scala:136-149, 172-179, Dispatcher.scala:146-171, #3873).
  action attachedChildKeptMessagesRefused = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_child_handles_kept_messages",
    lastErrorCount' = 2,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // An attached child sends itself a message as it starts. Its first run ends, and somebody
  // stops it before the executor has returned to the start. `replaceWith` hands `Terminate` to
  // the cell first, so the child runs its `postStop` and its own message is a dead letter
  // (RepointableActorRef.scala:129-131, 224-250, 267-304, dispatch/Mailbox.scala:262-270,
  // #3932).
  action attachedChildStoppedAheadOfOwnMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_child_stopped_ahead_of_own_message",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The same on a balancing dispatcher, where a teammate is idle meanwhile. The message is
  // still in the `UnstartedCell` when the first run has ended, so no teammate is asked to run.
  // `replaceWith` then puts it on the queue of the team, and the teammate takes it
  // (RepointableActorRef.scala:195-197, 224-250, dispatch/BalancingDispatcher.scala:106-124,
  // #3932).
  action attachedTeamMemberLeavesOwnMessageToTeam = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_team_member_left_own_message_to_team",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The first run of a balancing member is under way when `replaceWith` hands `Terminate` to its
  // cell and then puts its own message on the queue of the team. The run has looked at the
  // system messages before that, and it takes the message. The member runs its `postStop` and
  // does not handle the message. The teammate, idle all the time, is asked to run and takes it
  // (RepointableActorRef.scala:224-250, dispatch/Mailbox.scala:262-347,
  // dispatch/BalancingDispatcher.scala:100-124, #3932).
  action attachedTeamMemberHandsBackOwnMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_team_member_handed_back_own_message",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The same with `Suspend`. The member lives on and may not handle a message, so the teammate
  // takes this one as well (dispatch/Mailbox.scala:262-301,
  // dispatch/BalancingDispatcher.scala:106-124, #3932).
  action suspendedTeamMemberHandsBackOwnMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "suspended_team_member_handed_back_own_message",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The same with `Terminate` and a bounded queue, which another message has filled by the time
  // the member's own message comes to it. The queue refuses the message, which is a dead letter.
  // The busy teammate takes the other one later, and nothing else (dispatch/Mailbox.scala:581-592,
  // dispatch/BalancingDispatcher.scala:106-109, #3932).
  action fullTeamQueueRefusesOwnMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "full_team_queue_refused_own_message",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The parent of a refused attached child ends. `Terminate` waits in the
  // `UnstartedCell` for ever: the parent does not wait for the child, no watcher
  // is told, and nothing goes to dead letters (dungeon/Children.scala:132-146,
  // RepointableActorRef.scala:129-131, 292-304, #2651).
  action refusedChildOutlivesParent = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "refused_child_outlived_parent",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = false,
    startedHeadRunning' = startedHeadRunning,
  }

  // context.actor_of on a dispatcher whose executor cannot be made throws to the
  // caller, and the child keeps its name (dungeon/Children.scala:348-349).
  action spawnPlainUnmakeable = all {
    systemAlive,
    not(childRegistered),
    systemAlive' = systemAlive,
    childRegistered' = true,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "plain_unmakeable_retained",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // What context.actor_of throws fails the parent, and the other actors go on
  // (ActorCell.scala:541-544).
  action spawnPlainUnmakeableUnhandled = all {
    systemAlive,
    parentRestarts < 2,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts + 1,
    lastOutcome' = "unmakeable_parent_restarted",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // A router carries the failure as the cause of a ConfigurationException and frees
  // its name, whichever part cannot start (ActorRefProvider.scala:752-762,
  // dungeon/Children.scala:322-337).
  action spawnPoolRouterHeadUnmakeable = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_head_unmakeable_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action spawnGroupRouterHeadUnmakeable = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "group_head_unmakeable_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action spawnFixedPoolRouteeUnmakeable = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "fixed_pool_routee_unmakeable_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action spawnResizablePoolRouteeUnmakeable = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "resizable_pool_routee_unmakeable_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // A pool fails partway through its start, after its first routee has started. Pekko
  // wraps the failure (ActorRefProvider.scala:756-761) and stops nothing, so that
  // routee goes on and takes messages (RoutedActorCell.scala:114-130, #3031). The
  // executor refuses the second of two routees.
  action spawnFixedPoolLaterRouteeRejected = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "fixed_pool_later_routee_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The executor refuses a routee that the resizer adds to the first one
  // (Resizer.scala:295-299, 316-318).
  action spawnResizablePoolLaterRouteeRejected = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "resizable_pool_later_routee_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The resizer itself fails (Resizer.scala:295-299, 311-315).
  action spawnPoolResizerFails = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_resizer_failed_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The resizer fails on a message that the pool held during its start. The head has
  // started by then, and `replaceWith` swaps its cell in although the message throws
  // (RepointableActorRef.scala:129-131, 224-250). The caller gets the wrapped failure and
  // the name is free (ActorRefProvider.scala:752-762, dungeon/Children.scala:330-338), and
  // nobody stops the head or its routees (#3056).
  action spawnPoolResizerFailsOnHeldMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_held_message_failed_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = true,
  }

  // system.actor_of returns the reference. The guardian fails as it starts the actor,
  // which ends the system (ActorCell.scala:730-733, ActorRefProvider.scala:525-529).
  action systemActorOfUnmakeable = all {
    systemAlive,
    systemAlive' = false,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "system_actor_of_unmakeable_terminated",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action stayTerminated = all {
    not(systemAlive),
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = lastOutcome,
    lastErrorCount' = lastErrorCount,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action step = any {
    spawnPlainRejected,
    spawnPlainUnhandled,
    spawnPoolRouterHeadRejected,
    spawnGroupRouterHeadRejected,
    spawnFixedPoolRouteeRejected,
    spawnResizablePoolRouteeRejected,
    spawnWhileSuspended,
    attachedPoolHeadRejected,
    attachedPoolStartFails,
    attachedChildRefusedWhileSending,
    attachedPoolHeadRefusedWhileSending,
    attachedChildKeptMessagesRefused,
    attachedChildStoppedAheadOfOwnMessage,
    attachedTeamMemberLeavesOwnMessageToTeam,
    attachedTeamMemberHandsBackOwnMessage,
    suspendedTeamMemberHandsBackOwnMessage,
    fullTeamQueueRefusesOwnMessage,
    refusedChildOutlivesParent,
    systemActorOfRejected,
    spawnPlainUnmakeable,
    spawnPlainUnmakeableUnhandled,
    spawnPoolRouterHeadUnmakeable,
    spawnGroupRouterHeadUnmakeable,
    spawnFixedPoolRouteeUnmakeable,
    spawnResizablePoolRouteeUnmakeable,
    systemActorOfUnmakeable,
    spawnFixedPoolLaterRouteeRejected,
    spawnResizablePoolLaterRouteeRejected,
    spawnPoolResizerFails,
    spawnPoolResizerFailsOnHeldMessage,
    stayTerminated,
  }

  // Negative-control mutant step actions.
  action mutantPlainFreesChild = all {
    systemAlive,
    not(childRegistered),
    systemAlive' = true,
    childRegistered' = false,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "plain_rejected_retained",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action mutantResizableLeaksRouterName = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = false,
    parentRestarts' = parentRestarts,
    lastOutcome' = "resizable_pool_routee_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action mutantSuspendedWrongErrorCount = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "suspended_parent_2n_plus_1",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action mutantSystemActorOfStaysAlive = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "system_actor_of_terminated",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action mutantAttachedPoolRoutesHeldMessages = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_pool_head_rejected_no_routee_delivery",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = 1,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #2651: refused pool stops routees and omits
  // unregistered-child Supervise Error at parent.
  action mutantRefusedPoolOmitsUnregisteredError = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_head_rejected_config_err",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = false,
    unregisteredSuperviseError' = false,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #2651: the end of the parent releases the child.
  action mutantRefusedChildReleased = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "refused_child_outlived_parent",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = true,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative controls for #3010. The failure of a child ends the system.
  action mutantUnmakeableEndsSystem = all {
    systemAlive,
    systemAlive' = false,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts + 1,
    lastOutcome' = "unmakeable_parent_restarted",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The failed router keeps its name.
  action mutantUnmakeableLeaksRouterName = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = false,
    parentRestarts' = parentRestarts,
    lastOutcome' = "group_head_unmakeable_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The early use of the dispatcher hides the failure, so the pool counts as made.
  action mutantUnmakeablePoolHeadCreated = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = false,
    parentRestarts' = parentRestarts,
    lastOutcome' = "router_created",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = false,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // The guardian takes no notice.
  action mutantSystemActorOfUnmakeableStaysAlive = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "system_actor_of_unmakeable_terminated",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3031: the refused pool stops the routee it has started.
  action mutantPartlyStartedPoolStopsRoutees = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_resizer_failed_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = false,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3039: the head fails instead of the parent, and its restart
  // starts the pool a second time, which then routes what it is sent.
  action mutantAttachedPoolStartsAgain = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_pool_start_failed_never_started",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = 1,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3056: the refusal closes the head that has started.
  action mutantHeldMessageFailureStopsHead = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_held_message_failed_config_err",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = true,
    unregisteredSuperviseError' = true,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = false,
  }

  // Negative controls for #3873: the actor counts as started before the executor has taken
  // its first run, so the sender asks the executor as well and is refused once more.
  action mutantSenderAsksForRefusedChild = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_child_refused_while_sending",
    lastErrorCount' = 2,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  action mutantSenderAsksForRefusedPoolHead = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_pool_head_refused_while_sending",
    lastErrorCount' = 2,
    attachedRouteeDelivered' = 0,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control: the start asks the executor once for all the messages that waited, so
  // the ones behind the refused one stay where they are.
  action mutantOneRunForKeptMessages = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_child_kept_messages_stall",
    lastErrorCount' = 1,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3932: the first run takes the child's own message before the start
  // has returned, ahead of the `Terminate` that waits for it.
  action mutantOwnMessageOvertakesTerminate = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_child_own_message_overtook_terminate",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3932: the message of an actor that has not started is on the queue of
  // the team at once, and a teammate is asked to take it before the start has returned.
  action mutantTeamTakesMessageBeforeStart = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_team_member_message_taken_before_start",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3932: the member does not hand its message back. It handles the
  // message ahead of the `Terminate` that waits for it.
  action mutantStoppedMemberKeepsOwnMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "attached_team_member_own_message_overtook_terminate",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3932: the same ahead of `Suspend`.
  action mutantSuspendedMemberKeepsOwnMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "suspended_team_member_handled_own_message",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3932: the message is back on the queue of the team, and the idle
  // teammate is not asked to run. It stays there.
  action mutantNobodyRunsForHandedBackMessage = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "handed_back_message_left_on_the_queue",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  // Negative control for #3932: the full queue refuses the message, and nobody hears of it.
  action mutantRefusedOwnMessageIsLost = all {
    systemAlive,
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "refused_own_message_lost",
    lastErrorCount' = 0,
    attachedRouteeDelivered' = attachedRouteeDelivered,
    refusedPoolRouteesAlive' = refusedPoolRouteesAlive,
    unregisteredSuperviseError' = unregisteredSuperviseError,
    refusedChildReleased' = refusedChildReleased,
    startedHeadRunning' = startedHeadRunning,
  }

  pure val routerOutcomes = Set(
    "pool_head_rejected_config_err",
    "group_head_rejected_config_err",
    "fixed_pool_routee_rejected_config_err",
    "resizable_pool_routee_rejected_config_err",
    "pool_head_unmakeable_config_err",
    "group_head_unmakeable_config_err",
    "fixed_pool_routee_unmakeable_config_err",
    "resizable_pool_routee_unmakeable_config_err",
    "fixed_pool_later_routee_rejected_config_err",
    "resizable_pool_later_routee_rejected_config_err",
    "pool_resizer_failed_config_err",
    "pool_held_message_failed_config_err",
  )

  // The routers that had started a routee when their start failed.
  pure val partlyStartedOutcomes = Set(
    "pool_head_rejected_config_err",
    "pool_head_unmakeable_config_err",
    "fixed_pool_later_routee_rejected_config_err",
    "resizable_pool_later_routee_rejected_config_err",
    "pool_resizer_failed_config_err",
    "pool_held_message_failed_config_err",
  )

  // The attached actors whose start the executor refused.
  pure val refusedAttachedOutcomes = Set(
    "attached_pool_head_rejected_no_routee_delivery",
    "attached_child_refused_while_sending",
    "attached_pool_head_refused_while_sending",
    "refused_child_outlived_parent",
  )

  val inv_plain_keeps_child =
    Set("plain_rejected_retained", "plain_unmakeable_retained").contains(lastOutcome) implies childRegistered

  val inv_router_frees_name =
    routerOutcomes.contains(lastOutcome) implies routerNameFree

  val inv_suspended_2n_plus_1 =
    (lastOutcome == "suspended_parent_2n_plus_1") implies (lastErrorCount == 3)

  val inv_system_actor_of_terminates =
    (lastOutcome == "system_actor_of_terminated") implies not(systemAlive)

  val inv_unhandled_restarts =
    (lastOutcome == "unhandled_parent_restarted") implies (parentRestarts >= 1)

  val inv_attached_pool_no_routee_delivery =
    Set("attached_pool_head_rejected_no_routee_delivery", "attached_pool_head_refused_while_sending")
      .contains(lastOutcome) implies (attachedRouteeDelivered == 0)

  // Nobody but the start asks the executor for an attached actor that it refuses.
  val inv_refused_attached_start_is_reported_once =
    refusedAttachedOutcomes.contains(lastOutcome) implies (lastErrorCount == 1)

  // Each message that waited asks the executor for itself, and none stays behind.
  val inv_kept_messages_are_sent_one_by_one = and {
    lastOutcome != "attached_child_kept_messages_stall",
    (lastOutcome == "attached_child_handles_kept_messages") implies (lastErrorCount == 2),
  }

  // `Terminate` ends the actor ahead of what it sent itself, and no run is refused. `Suspend`
  // keeps a balancing member from its message in the same way.
  val inv_own_message_never_overtakes_terminate = and {
    lastOutcome != "attached_child_own_message_overtook_terminate",
    lastOutcome != "attached_team_member_own_message_overtook_terminate",
    lastOutcome != "suspended_team_member_handled_own_message",
    (lastOutcome == "attached_child_stopped_ahead_of_own_message") implies (lastErrorCount == 0),
  }

  // The team gets the message of an actor that starts from `replaceWith` only.
  val inv_team_waits_for_the_start = and {
    lastOutcome != "attached_team_member_message_taken_before_start",
    (lastOutcome == "attached_team_member_left_own_message_to_team") implies (lastErrorCount == 0),
  }

  // What a member hands back does not wait beside an idle teammate, and no run is refused.
  val inv_team_runs_for_a_handed_back_message = and {
    lastOutcome != "handed_back_message_left_on_the_queue",
    Set("attached_team_member_handed_back_own_message", "suspended_team_member_handed_back_own_message")
      .contains(lastOutcome) implies (lastErrorCount == 0),
  }

  // A message that the full queue of the team refuses is a dead letter.
  val inv_refused_own_message_is_a_dead_letter = and {
    lastOutcome != "refused_own_message_lost",
    (lastOutcome == "full_team_queue_refused_own_message") implies (lastErrorCount == 0),
  }

  val inv_failed_attached_pool_never_starts =
    (lastOutcome == "attached_pool_start_failed_never_started") implies
      (parentRestarts >= 1 and attachedRouteeDelivered == 0)

  val inv_refused_pool_keeps_routees_and_reports_unregistered =
    partlyStartedOutcomes.contains(lastOutcome) implies
      (refusedPoolRouteesAlive and unregisteredSuperviseError)

  // `initialize` sends `Supervise` before `point` throws, whichever part of the
  // router was refused (RepointableActorRef.scala:100-101, ActorCell.scala:712-727).
  val inv_router_reports_unregistered =
    routerOutcomes.contains(lastOutcome) implies unregisteredSuperviseError

  val inv_started_head_goes_on =
    (lastOutcome == "pool_held_message_failed_config_err") implies startedHeadRunning

  val inv_refused_child_is_never_released = not(refusedChildReleased)

  val inv_unmakeable_fails_the_parent_only =
    (lastOutcome == "unmakeable_parent_restarted") implies (systemAlive and parentRestarts >= 1)

  val inv_system_actor_of_unmakeable_terminates =
    (lastOutcome == "system_actor_of_unmakeable_terminated") implies not(systemAlive)

  // A router that could not start is never handed out.
  val inv_no_router_without_executor = lastOutcome != "router_created"

  val invariant = all {
    inv_plain_keeps_child,
    inv_router_frees_name,
    inv_suspended_2n_plus_1,
    inv_system_actor_of_terminates,
    inv_unhandled_restarts,
    inv_attached_pool_no_routee_delivery,
    inv_refused_attached_start_is_reported_once,
    inv_kept_messages_are_sent_one_by_one,
    inv_own_message_never_overtakes_terminate,
    inv_team_waits_for_the_start,
    inv_team_runs_for_a_handed_back_message,
    inv_refused_own_message_is_a_dead_letter,
    inv_failed_attached_pool_never_starts,
    inv_refused_pool_keeps_routees_and_reports_unregistered,
    inv_router_reports_unregistered,
    inv_started_head_goes_on,
    inv_refused_child_is_never_released,
    inv_unmakeable_fails_the_parent_only,
    inv_system_actor_of_unmakeable_terminates,
    inv_no_router_without_executor,
  }

  run rejectedStartLifecycleTest =
    init
      .then(spawnPlainRejected).expect(invariant)
      .then(spawnPlainUnhandled).expect(invariant)
      .then(spawnPoolRouterHeadRejected).expect(invariant)
      .then(spawnGroupRouterHeadRejected).expect(invariant)
      .then(spawnFixedPoolRouteeRejected).expect(invariant)
      .then(spawnResizablePoolRouteeRejected).expect(invariant)
      .then(spawnWhileSuspended).expect(invariant)
      .then(attachedPoolHeadRejected).expect(invariant)
      .then(refusedChildOutlivesParent).expect(invariant)
      .then(systemActorOfRejected).expect(invariant)

  run unmakeableExecutorStartTest =
    init
      .then(spawnPlainUnmakeable).expect(invariant)
      .then(spawnPlainUnmakeableUnhandled).expect(invariant)
      .then(spawnPoolRouterHeadUnmakeable).expect(invariant)
      .then(spawnGroupRouterHeadUnmakeable).expect(invariant)
      .then(spawnFixedPoolRouteeUnmakeable).expect(invariant)
      .then(spawnResizablePoolRouteeUnmakeable).expect(invariant)
      .then(systemActorOfUnmakeable).expect(invariant)

  run partlyStartedPoolKeepsRouteesTest =
    init
      .then(spawnFixedPoolLaterRouteeRejected).expect(invariant and refusedPoolRouteesAlive)
      .then(spawnResizablePoolLaterRouteeRejected).expect(invariant and refusedPoolRouteesAlive)
      .then(spawnPoolResizerFails).expect(invariant and refusedPoolRouteesAlive)

  run failedAttachedPoolNeverStartsTest =
    init
      .then(attachedPoolStartFails).expect(invariant and parentRestarts == 1)
      .then(attachedPoolStartFails).expect(invariant and parentRestarts == 2)

  run refusedAttachedStartIsReportedOnceTest =
    init
      .then(attachedChildRefusedWhileSending).expect(invariant and lastErrorCount == 1)
      .then(attachedPoolHeadRefusedWhileSending)
      .expect(invariant and lastErrorCount == 1 and attachedRouteeDelivered == 0)
      .then(attachedPoolHeadRejected).expect(invariant and lastErrorCount == 1)

  run keptMessagesAreSentOneByOneTest =
    init
      .then(attachedChildKeptMessagesRefused).expect(invariant and lastErrorCount == 2 and parentRestarts == 0)

  run terminateGoesAheadOfOwnMessageTest =
    init
      .then(attachedChildStoppedAheadOfOwnMessage)
      .expect(invariant and lastErrorCount == 0 and parentRestarts == 0)
      .then(attachedChildRefusedWhileSending).expect(invariant and lastErrorCount == 1)

  run mutantOwnMessageOvertakesTerminateBreaksInvariantTest =
    init.then(mutantOwnMessageOvertakesTerminate).expect(not(inv_own_message_never_overtakes_terminate))

  run teamWaitsForTheStartTest =
    init
      .then(attachedTeamMemberLeavesOwnMessageToTeam)
      .expect(invariant and lastErrorCount == 0 and parentRestarts == 0)
      .then(attachedChildStoppedAheadOfOwnMessage).expect(invariant)

  run mutantTeamTakesMessageBeforeStartBreaksInvariantTest =
    init.then(mutantTeamTakesMessageBeforeStart).expect(not(inv_team_waits_for_the_start))

  run overlappingFirstRunLeavesOwnMessageToTeamTest =
    init
      .then(attachedTeamMemberHandsBackOwnMessage)
      .expect(invariant and lastErrorCount == 0 and parentRestarts == 0)
      .then(suspendedTeamMemberHandsBackOwnMessage)
      .expect(invariant and lastErrorCount == 0 and parentRestarts == 0)
      .then(fullTeamQueueRefusesOwnMessage)
      .expect(invariant and lastErrorCount == 0 and parentRestarts == 0)
      .then(attachedTeamMemberLeavesOwnMessageToTeam).expect(invariant)

  run mutantStoppedMemberKeepsOwnMessageBreaksInvariantTest =
    init.then(mutantStoppedMemberKeepsOwnMessage).expect(not(inv_own_message_never_overtakes_terminate))

  run mutantSuspendedMemberKeepsOwnMessageBreaksInvariantTest =
    init.then(mutantSuspendedMemberKeepsOwnMessage).expect(not(inv_own_message_never_overtakes_terminate))

  run mutantNobodyRunsForHandedBackMessageBreaksInvariantTest =
    init.then(mutantNobodyRunsForHandedBackMessage).expect(not(inv_team_runs_for_a_handed_back_message))

  run mutantRefusedOwnMessageIsLostBreaksInvariantTest =
    init.then(mutantRefusedOwnMessageIsLost).expect(not(inv_refused_own_message_is_a_dead_letter))

  run mutantOneRunForKeptMessagesBreaksInvariantTest =
    init.then(mutantOneRunForKeptMessages).expect(not(inv_kept_messages_are_sent_one_by_one))

  run mutantSenderAsksForRefusedChildBreaksInvariantTest =
    init.then(mutantSenderAsksForRefusedChild).expect(not(inv_refused_attached_start_is_reported_once))

  run mutantSenderAsksForRefusedPoolHeadBreaksInvariantTest =
    init.then(mutantSenderAsksForRefusedPoolHead).expect(not(inv_refused_attached_start_is_reported_once))

  run mutantAttachedPoolStartsAgainBreaksInvariantTest =
    init.then(mutantAttachedPoolStartsAgain).expect(not(inv_failed_attached_pool_never_starts))

  run poolRefusedOnHeldMessageKeepsHeadTest =
    init
      .then(spawnPoolResizerFailsOnHeldMessage)
      .expect(invariant and startedHeadRunning and refusedPoolRouteesAlive and routerNameFree)

  run mutantHeldMessageFailureStopsHeadBreaksInvariantTest =
    init.then(mutantHeldMessageFailureStopsHead).expect(not(inv_started_head_goes_on))

  run mutantPartlyStartedPoolStopsRouteesBreaksInvariantTest =
    init
      .then(mutantPartlyStartedPoolStopsRoutees)
      .expect(not(inv_refused_pool_keeps_routees_and_reports_unregistered))

  run mutantUnmakeableEndsSystemBreaksInvariantTest =
    init.then(mutantUnmakeableEndsSystem).expect(not(inv_unmakeable_fails_the_parent_only))

  run mutantUnmakeableLeaksRouterNameBreaksInvariantTest =
    init.then(mutantUnmakeableLeaksRouterName).expect(not(inv_router_frees_name))

  run mutantUnmakeablePoolHeadCreatedBreaksInvariantTest =
    init.then(mutantUnmakeablePoolHeadCreated).expect(not(inv_no_router_without_executor))

  run mutantSystemActorOfUnmakeableStaysAliveBreaksInvariantTest =
    init.then(mutantSystemActorOfUnmakeableStaysAlive).expect(not(inv_system_actor_of_unmakeable_terminates))

  run mutantPlainFreesChildBreaksInvariantTest =
    init.then(mutantPlainFreesChild).expect(not(inv_plain_keeps_child))

  run mutantResizableLeaksRouterNameBreaksInvariantTest =
    init.then(mutantResizableLeaksRouterName).expect(not(inv_router_frees_name))

  run mutantSuspendedWrongErrorCountBreaksInvariantTest =
    init.then(mutantSuspendedWrongErrorCount).expect(not(inv_suspended_2n_plus_1))

  run mutantSystemActorOfStaysAliveBreaksInvariantTest =
    init.then(mutantSystemActorOfStaysAlive).expect(not(inv_system_actor_of_terminates))

  run mutantAttachedPoolRoutesHeldMessagesBreaksInvariantTest =
    init.then(mutantAttachedPoolRoutesHeldMessages).expect(not(inv_attached_pool_no_routee_delivery))

  run mutantRefusedPoolOmitsUnregisteredErrorBreaksInvariantTest =
    init
      .then(mutantRefusedPoolOmitsUnregisteredError)
      .expect(not(inv_refused_pool_keeps_routees_and_reports_unregistered))

  run mutantRefusedChildReleasedBreaksInvariantTest =
    init.then(mutantRefusedChildReleased).expect(not(inv_refused_child_is_never_released))
}
