// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// ask_temp_path: temporary reply-to actor naming and post-completion path
// preservation (Issue #126, Pekko v2.0.0 pattern/AskSupport.scala:375-381,
// 455-466, 593-679, pattern/AskSpec.scala:248-289).
//
// Each ask creates a temporary reply address (`PromiseActorRef`) under `/temp`.
// - An `ActorRef` ask encodes the target actor's leaf name as the prefix
//   (e.g. `myName` -> `/temp/myName$<n>`, `pathPrefix` -> `/temp/pathPrefix$<n>`).
// - An `ActorSelection` ask encodes the selection's path string with `/`
//   replaced by `_` (URL-encoded), so `/user/myName` yields prefix
//   `_user_myName` (e.g. `/temp/_user_myName$<n>`).
// - When the ask completes and the temporary reply actor terminates and
//   unregisters from `/temp`, reading the reply `ActorRef`'s path still
//   retains the encoded target name (e.g. `pathPrefix`).
//
// Negative controls model:
// - `bugAskActorRefWithSelectionPrefix`: ActorRef ask mistakenly using the
//   ActorSelection prefix (`_user_<target>`).
// - `bugAskActorSelectionWithRefPrefix`: ActorSelection ask mistakenly using
//   the ActorRef leaf-name prefix (`<target>`).
// - `bugCompleteDropsPath`: completing the ask clears the temporary reply
//   actor's path / drops the target name prefix.
module ask_temp_path {
  pure val TARGETS = Set("myName", "pathPrefix")

  pure def selectionPrefix(target: str): str =
    if (target == "myName") "_user_myName"
    else if (target == "pathPrefix") "_user_pathPrefix"
    else ""

  pure def expectedPrefix(kind: str, target: str): str =
    if (kind == "actorRef") target
    else if (kind == "actorSelection") selectionPrefix(target)
    else ""

  var phase: str
  var registered: bool
  var askKind: str
  var target: str
  var tempNamePrefix: str
  var pathContainsTarget: bool
  var lastPathReadAfterComplete: bool
  var readPathHasTarget: bool
  var lastAction: str

  action init = all {
    phase' = "idle",
    registered' = false,
    askKind' = "none",
    target' = "none",
    tempNamePrefix' = "",
    pathContainsTarget' = false,
    lastPathReadAfterComplete' = false,
    readPathHasTarget' = false,
    lastAction' = "init",
  }

  action startAsk(kind: str, t: str, prefix: str, actionName: str): bool = all {
    TARGETS.contains(t),
    phase != "pending",
    phase' = "pending",
    registered' = true,
    askKind' = kind,
    target' = t,
    tempNamePrefix' = prefix,
    pathContainsTarget' = prefix != "",
    lastPathReadAfterComplete' = false,
    readPathHasTarget' = prefix != "",
    lastAction' = actionName,
  }

  // Start an ask against an `ActorRef` named `t`.
  action askActorRef(t: str): bool =
    startAsk("actorRef", t, t, "askActorRef")

  // Start an ask against an `ActorSelection` targeting `/user/<t>`.
  action askActorSelection(t: str): bool =
    startAsk("actorSelection", t, selectionPrefix(t), "askActorSelection")

  // Complete the pending ask, terminating and unregistering the temporary reply
  // actor while preserving its path and encoded target name.
  action completeAsk = all {
    phase == "pending",
    phase' = "completed",
    registered' = false,
    askKind' = askKind,
    target' = target,
    tempNamePrefix' = tempNamePrefix,
    pathContainsTarget' = pathContainsTarget,
    lastPathReadAfterComplete' = false,
    readPathHasTarget' = readPathHasTarget,
    lastAction' = "completeAsk",
  }

  // Read the temporary reply actor's path (allowed while pending or after completion).
  action readPath = all {
    phase != "idle",
    phase' = phase,
    registered' = registered,
    askKind' = askKind,
    target' = target,
    tempNamePrefix' = tempNamePrefix,
    pathContainsTarget' = pathContainsTarget,
    lastPathReadAfterComplete' = phase == "completed",
    readPathHasTarget' = pathContainsTarget,
    lastAction' = "readPath",
  }

  // Negative-control bug actions (excluded from `step`).
  action bugAskActorRefWithSelectionPrefix(t: str): bool =
    startAsk("actorRef", t, selectionPrefix(t), "bugAskActorRefWithSelectionPrefix")

  action bugAskActorSelectionWithRefPrefix(t: str): bool =
    startAsk("actorSelection", t, t, "bugAskActorSelectionWithRefPrefix")

  action bugCompleteDropsPath = all {
    phase == "pending",
    phase' = "completed",
    registered' = false,
    askKind' = askKind,
    target' = target,
    tempNamePrefix' = "",
    pathContainsTarget' = false,
    lastPathReadAfterComplete' = false,
    readPathHasTarget' = false,
    lastAction' = "bugCompleteDropsPath",
  }

  action step = {
    nondet t = TARGETS.oneOf()
    any {
      askActorRef(t),
      askActorSelection(t),
      completeAsk,
      readPath,
    }
  }

  // ActorRef ask encodes the target leaf name as the temporary actor name prefix.
  val actorRefPrefixMatches =
    (phase != "idle" and askKind == "actorRef") implies tempNamePrefix == target

  // ActorSelection ask encodes the selection path (`/` -> `_`) as the prefix.
  val actorSelectionPrefixMatches =
    (phase != "idle" and askKind == "actorSelection") implies tempNamePrefix == selectionPrefix(target)

  // After completion, the temporary reply actor's path still retains the target name.
  val pathPreservedAfterCompletion =
    (phase == "completed") implies (pathContainsTarget and tempNamePrefix == expectedPrefix(askKind, target))

  // Reading the path of an active or completed temporary reply actor observes the target name.
  val readPathPreservesTarget =
    (phase != "idle") implies readPathHasTarget

  // The temporary reply actor is registered under `/temp` if and only if the ask is pending.
  val registeredMatchesPending =
    registered == (phase == "pending")

  val invariant = all {
    actorRefPrefixMatches,
    actorSelectionPrefixMatches,
    pathPreservedAfterCompletion,
    readPathPreservesTarget,
    registeredMatchesPending,
  }

  // Positive witness for GAP-ASK-005 (AskSpec.scala L248-266):
  // ActorRef ask uses `myName`, ActorSelection ask uses `_user_myName`.
  run encodeTargetNameActorRefAndSelectionTest =
    init
      .then(askActorRef("myName"))
      .expect(tempNamePrefix == "myName" and registered and invariant)
      .then(completeAsk)
      .expect(phase == "completed" and not(registered) and tempNamePrefix == "myName" and invariant)
      .then(askActorSelection("myName"))
      .expect(tempNamePrefix == "_user_myName" and registered and invariant)
      .then(completeAsk)
      .expect(phase == "completed" and not(registered) and tempNamePrefix == "_user_myName" and invariant)

  // Positive witness for GAP-ASK-006 (AskSpec.scala L268-289):
  // Reading the temporary reply actor's path after completion still contains `pathPrefix`.
  run properPathAfterPromiseTerminatedTest =
    init
      .then(askActorRef("pathPrefix"))
      .expect(tempNamePrefix == "pathPrefix" and registered and invariant)
      .then(completeAsk)
      .expect(phase == "completed" and not(registered) and invariant)
      .then(readPath)
      .expect(lastPathReadAfterComplete and readPathHasTarget and tempNamePrefix == "pathPrefix" and invariant)

  // Positive witness for post-completion path preservation on ActorSelection ask.
  run selectionProperPathAfterPromiseTerminatedTest =
    init
      .then(askActorSelection("pathPrefix"))
      .expect(tempNamePrefix == "_user_pathPrefix" and registered and invariant)
      .then(completeAsk)
      .expect(phase == "completed" and not(registered) and invariant)
      .then(readPath)
      .expect(lastPathReadAfterComplete and readPathHasTarget and tempNamePrefix == "_user_pathPrefix" and invariant)

  // Negative controls (Fail-First).
  run bugRefUsesSelectionPrefixTest =
    init
      .then(bugAskActorRefWithSelectionPrefix("myName"))
      .expect(tempNamePrefix == "_user_myName" and not(actorRefPrefixMatches))

  run bugSelectionUsesRefPrefixTest =
    init
      .then(bugAskActorSelectionWithRefPrefix("myName"))
      .expect(tempNamePrefix == "myName" and not(actorSelectionPrefixMatches))

  run bugCompleteDropsPathTest =
    init
      .then(askActorRef("pathPrefix"))
      .then(bugCompleteDropsPath)
      .then(readPath)
      .expect(lastPathReadAfterComplete and not(readPathHasTarget) and not(pathPreservedAfterCompletion))
}
