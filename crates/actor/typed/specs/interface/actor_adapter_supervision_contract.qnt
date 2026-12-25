// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How a typed parent supervises its typed and classic children and decides
// `ChildFailed` vs `Terminated` using kernel watch state and child actor kind.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/
// typed/internal/adapter/ActorAdapter.scala`:
// - `:83`: `failures` is per-incarnation state on `ActorAdapter` (no shared
//   cross-incarnation table).
// - `:94-101`: on `classic.Terminated(ref)`, delivers `ChildFailed` when `ref`
//   is in `failures` (removing it), otherwise `Terminated`.
// - `:236-277`: `supervisorStrategy` queries `ActorCell.isWatching(ref)` to
//   decide whether to record the failure in `failures`, stops typed children
//   (`props.producer.actorClass == classOf[ActorAdapter[?]]`), and applies
//   `classicSupervisorDecider` to classic children.
// - `:55-58`: `classicSupervisorDecider` answers as the classic `defaultDecider`
//   (restart on message-handling exception), and `Restart` where that one
//   matches nothing: for a cause that is not an `Exception`
//   (`actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-223`).
//   A classic parent escalates such a cause instead (`FaultHandling.scala:371`).
//
// Nothing differs from Pekko on purpose.
//
// `rule` is "pekko" for the model. The other values break it for negative
// control testing.
module actor_adapter_supervision {
  var rule: str
  // Whether the child is "typed" or "classic".
  var childKind: str
  // Whether the child is currently alive.
  var childAlive: bool
  // Whether the parent currently watches the child in ActorCell.
  var watching: bool
  // Number of times the child has restarted.
  var restarts: int
  // Whether `ActorAdapter.failures` holds a recorded failure for the child
  // (`ActorAdapter.scala:251,272-277`: recorded on failure whenever watched,
  // even when classic `defaultDecider` restarts the child).
  var recordedFailure: bool
  // Signals the parent received: "ChildFailed" or "Terminated".
  var heard: List[str]

  action initWith(broken: str, kind: str): bool = all {
    rule' = broken,
    childKind' = kind,
    childAlive' = true,
    watching' = false,
    restarts' = 0,
    recordedFailure' = false,
    heard' = [],
  }

  action initTyped = initWith("pekko", "typed")
  action initClassic = initWith("pekko", "classic")
  action init = any { initTyped, initClassic }
  // Broken: records ChildFailed even when unwatched (does not happen for real
  // Terminated delivery, so modeled as delivering ChildFailed when unwatched).
  action initIgnoresWatch = initWith("ignoresWatch", "typed")
  // Broken: treats typed child as classic and restarts it on failure.
  action initRestartsTyped = initWith("restartsTyped", "typed")
  // Broken: stops classic child on message failure instead of restarting it.
  action initStopsClassic = initWith("stopsClassic", "classic")

  // Broken: escalates a cause that is not an `Exception`, as a classic parent
  // does, so the parent fails and ends with its child.
  action initEscalatesError = initWith("escalatesError", "classic")

  action watch = all {
    childAlive,
    not(watching),
    watching' = true,
    rule' = rule,
    childKind' = childKind,
    childAlive' = childAlive,
    restarts' = restarts,
    recordedFailure' = recordedFailure,
    heard' = heard,
  }

  action unwatch = all {
    childAlive,
    watching,
    watching' = false,
    rule' = rule,
    childKind' = childKind,
    childAlive' = childAlive,
    restarts' = restarts,
    recordedFailure' = recordedFailure,
    heard' = heard,
  }

  action failChild = failWith("exception")

  // The child fails with a cause that is not an `Exception`.
  action failChildWithError = all {
    childKind == "classic",
    failWith("error"),
  }

  action failWith(cause: str): bool = all {
    childAlive,
    restarts < 2,
    val parentEnds = cause == "error" and rule == "escalatesError"
    val shouldStop =
      if (childKind == "typed") rule != "restartsTyped"
      else (rule == "stopsClassic" and cause == "exception") or parentEnds
    val nextRecorded = recordedFailure or watching or rule == "ignoresWatch"
    if (shouldStop) all {
      childAlive' = false,
      watching' = false,
      restarts' = restarts,
      recordedFailure' = false,
      heard' =
        if (not(parentEnds) and (watching or rule == "ignoresWatch")) heard.append("ChildFailed")
        else heard,
      rule' = rule,
      childKind' = childKind,
    } else all {
      childAlive' = true,
      watching' = watching,
      restarts' = restarts + 1,
      recordedFailure' = nextRecorded,
      heard' = heard,
      rule' = rule,
      childKind' = childKind,
    },
  }

  action stopChild = all {
    childAlive,
    childAlive' = false,
    watching' = false,
    restarts' = restarts,
    recordedFailure' = false,
    heard' =
      if (watching) heard.append(if (recordedFailure) "ChildFailed" else "Terminated")
      else heard,
    rule' = rule,
    childKind' = childKind,
  }

  action idle = all {
    not(childAlive),
    rule' = rule,
    childKind' = childKind,
    childAlive' = childAlive,
    watching' = watching,
    restarts' = restarts,
    recordedFailure' = recordedFailure,
    heard' = heard,
  }

  action step = any {
    watch,
    unwatch,
    failChild,
    failChildWithError,
    stopChild,
    idle,
  }

  val invariant = all {
    restarts >= 0,
    heard.length() <= 1,
    childKind == "typed" implies restarts == 0,
  }

  run typedWatchedFailsTest =
    initTyped.then(watch).then(failChild).then(all {
      assert(not(childAlive)),
      assert(restarts == 0),
      assert(heard == ["ChildFailed"]),
      idle,
    })

  run typedUnwatchedFailsTest =
    initTyped.then(watch).then(unwatch).then(failChild).then(all {
      assert(not(childAlive)),
      assert(restarts == 0),
      assert(heard == []),
      idle,
    })

  run classicWatchedFailsThenStopsTest =
    initClassic.then(watch).then(failChild).then(stopChild).then(all {
      assert(not(childAlive)),
      assert(restarts == 1),
      assert(heard == ["ChildFailed"]),
      idle,
    })

  run classicFailsWithErrorTest =
    initClassic.then(watch).then(failChildWithError).then(all {
      assert(childAlive),
      assert(restarts == 1),
      assert(heard == []),
      stopChild,
    }).then(all {
      assert(heard == ["ChildFailed"]),
      idle,
    })

  run brokenEscalatesErrorTest =
    initEscalatesError.then(watch).then(failChildWithError).then(all {
      assert(not(childAlive)),
      assert(restarts == 0),
      assert(heard == []),
      idle,
    })
}
