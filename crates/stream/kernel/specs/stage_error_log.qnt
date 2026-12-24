// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// spec-kind: interface
// Which failures of a stage the interpreter logs, and at which level.
//
// Pekko v2.0.0: `impl/fusing/GraphInterpreter.scala:358-376` (`init`), `:454-485`
// (`reportStageError`), `:381-392` (`finish`), `:584-607` (`runAsyncInput`) and `:860-868` (`finalizeStage`); the tests
// `ActorGraphInterpreterSpec.scala:225-247` and `GraphInterpreterFailureModesSpec.scala:112-123`.
//
// Deliberate differences from Pekko:
// - A thrown exception is an `Err` that a handler returns or a panic. Both are "throws" here.
// Temporary difference (#2577): the level of a stage without the attribute is always "Error" here.
// Pekko reads it from `stage-errors-default-log-level`, whose default is the same.
module stage_error_log {
  // `LogLevels.onFailure` of the stage; "unset" is a stage without the attribute.
  pure val LEVELS = Set("unset", "Error", "Warning", "Info", "Debug", "Off")

  // The last action with its arguments, so that a replay can repeat it.
  type Action = Init({ level: str, stopThrows: bool }) | Start({ how: str }) | Pull({ how: str }) | Callback({ how: str })
    | Abort

  var lastAction: Action
  var level: str
  var stopThrows: bool
  // "new", "running" or "stopped".
  var phase: str
  // How many errors of each kind the stage threw, for the invariant.
  var portErrors: int
  var otherErrors: int
  // What the replay compares: the logs, oldest first.
  var logs: List[{ level: str, moment: str }]
  var stopped: bool

  pure def portLogs(at: str): List[{ level: str, moment: str }] =
    if (at == "Off") List() else [{ level: if (at == "unset") "Error" else at, moment: "stage" }]

  // `postStop` runs in the same step as the event that ended the stage.
  pure def stopLogs(throwing: bool): List[{ level: str, moment: str }] =
    if (throwing) [{ level: "Error", moment: "postStop" }] else List()

  action keep = all { level' = level, stopThrows' = stopThrows }

  action live(threwAtPort: int, threwElsewhere: int): bool = all {
    phase' = "running", stopped' = false, logs' = logs,
    portErrors' = portErrors + threwAtPort, otherErrors' = otherErrors + threwElsewhere,
  }

  action stop(threwAtPort: int, threwElsewhere: int, written: List[{ level: str, moment: str }]): bool = all {
    phase' = "stopped", stopped' = true, logs' = logs.concat(written).concat(stopLogs(stopThrows)),
    portErrors' = portErrors + threwAtPort, otherErrors' = otherErrors + threwElsewhere,
  }

  action begin(at: str, throwing: bool): bool = all {
    lastAction' = Init({ level: at, stopThrows: throwing }), level' = at, stopThrows' = throwing, phase' = "new",
    portErrors' = 0, otherErrors' = 0, logs' = List(), stopped' = false,
  }

  action init = {
    nondet at = oneOf(LEVELS)
    nondet throwing = oneOf(Bool)
    begin(at, throwing)
  }

  action start(how: str): bool = all {
    phase == "new", keep, lastAction' = Start({ how: how }),
    if (how == "throws") stop(0, 1, [{ level: "Error", moment: "preStart" }]) else live(0, 0),
  }

  // `completesThenThrows` throws in a stage that is already completed.
  action pull(how: str): bool = all {
    phase == "running", keep, lastAction' = Pull({ how: how }),
    if (how == "throws" or how == "completesThenThrows") stop(1, 0, portLogs(level))
    else if (how == "failsStage" or how == "completes") stop(0, 0, List())
    else live(0, 0),
  }

  // An async callback fails the stage without a log.
  action callback(how: str): bool = all {
    phase == "running", keep, lastAction' = Callback({ how: how }),
    if (how == "throws") stop(0, 0, List()) else live(0, 0),
  }

  // The island ends while the stage still runs: `finish` finalizes it.
  action abort: bool = all {
    phase == "running", keep, lastAction' = Abort,
    stop(0, 0, List()),
  }

  action step = any {
    abort,
    { nondet how = oneOf(Set("returns", "throws")) start(how) },
    { nondet how = oneOf(Set("throws", "completesThenThrows", "failsStage", "completes")) pull(how) },
    { nondet how = oneOf(Set("returns", "throws")) callback(how) },
  }

  def count(moment: str): int = logs.select(entry => entry.moment == moment).length()

  val portErrorIsLogged = count("stage") == (if (level == "Off") 0 else portErrors)
  val startErrorIsLogged = count("preStart") == otherErrors
  val stopErrorIsLogged = count("postStop") == (if (stopped and stopThrows) 1 else 0)
  val levelIsTheStages = logs.indices().forall(i =>
    logs[i].level == (if (logs[i].moment == "stage" and level != "unset") level else "Error"))
  val invariant = portErrorIsLogged and startErrorIsLogged and stopErrorIsLogged and levelIsTheStages

  run portErrorTest = begin("unset", true).then(start("returns")).then(callback("returns")).then(pull("throws"))
    .expect(logs == [{ level: "Error", moment: "stage" }, { level: "Error", moment: "postStop" }])
  run completedStageTest = begin("Error", false).then(start("returns")).then(pull("completesThenThrows"))
    .expect(logs == [{ level: "Error", moment: "stage" }])
  run warningTest = begin("Warning", true).then(start("returns")).then(pull("throws"))
    .expect(logs == [{ level: "Warning", moment: "stage" }, { level: "Error", moment: "postStop" }])
  run infoTest = begin("Info", false).then(start("returns")).then(pull("throws"))
    .expect(logs == [{ level: "Info", moment: "stage" }])
  run debugTest = begin("Debug", false).then(start("returns")).then(pull("throws"))
    .expect(logs == [{ level: "Debug", moment: "stage" }])
  run offTest = begin("Off", true).then(start("returns")).then(pull("throws"))
    .expect(logs == [{ level: "Error", moment: "postStop" }])
  run startErrorTest = begin("Off", false).then(start("throws")).expect(logs == [{ level: "Error", moment: "preStart" }])
  run failStageTest = begin("unset", false).then(start("returns")).then(pull("failsStage")).expect(logs == List())
  run callbackTest = begin("unset", false).then(start("returns")).then(callback("throws")).expect(logs == List())
  run abortTest = begin("Off", true).then(start("returns")).then(abort)
    .expect(logs == [{ level: "Error", moment: "postStop" }])
  run quietTest = begin("unset", false).then(start("returns")).then(pull("completes")).expect(logs == List())
}
