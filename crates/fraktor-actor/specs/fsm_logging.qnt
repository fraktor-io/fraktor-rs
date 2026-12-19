// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Pekko v2.0.0 FSMActorSpec.scala:263-333 and FSM.scala:596-613, 963-1023.
module fsm_logging {
  type Command = Init | DebugOn | EnableOnly | DebugOff | PlainFsm | InfoLevel | DepthThree | DepthZero | Go | Stop | Count | ReadLog
  type Entry = (int, int, str)

  var lastAction: Command
  var mode: str
  var progress: int
  var countValue: int
  var debugLines: List[str]
  var history: List[Entry]
  var ring: List[Entry]
  var entries: List[Entry]

  action init = all {
    lastAction' = Init,
    mode' = "",
    progress' = 0,
    countValue' = 0,
    debugLines' = [],
    history' = [],
    ring' = [],
    entries' = [],
  }

  action configure(setting: str, command: Command): bool = all {
    mode == "",
    lastAction' = command,
    mode' = setting,
    progress' = progress,
    countValue' = countValue,
    debugLines' = [],
    history' = [],
    ring' = [],
    entries' = [],
  }

  action debugOn = configure("debug", DebugOn)
  // A LoggingFSM of the default log depth 0, made by enable_logging_fsm alone.
  action enableOnly = configure("enableOnly", EnableOnly)
  action debugOff = configure("configOff", DebugOff)
  action plainFsm = configure("plain", PlainFsm)
  action infoLevel = configure("info", InfoLevel)
  action depthThree = configure("depthThree", DepthThree)
  action depthZero = configure("depthZero", DepthZero)

  pure val GoLines = ["processing go from sender in state 1",
    "setting timer 't'/1500 milliseconds: Shutdown", "transition 1 -> 2"]
  pure val StopLines = ["processing stop from sender in state 2", "canceling timer 't'"]

  val debugEnabled = mode == "debug" or mode == "enableOnly"
  val debugScenario = Set("debug", "enableOnly", "configOff", "plain", "info").contains(mode)

  action debugEvent(at: int, lines: List[str], publish: bool): bool = all {
    debugScenario and progress == at,
    lastAction' = if (at == 0) Go else Stop,
    mode' = mode,
    progress' = progress + 1,
    countValue' = countValue,
    debugLines' = if (publish) lines else [],
    history' = history,
    ring' = ring,
    entries' = [],
  }

  action go = debugEvent(0, GoLines, debugEnabled)
  action stop = debugEvent(1, StopLines, debugEnabled)

  pure def suffix(rows: List[Entry], depth: int): List[Entry] =
    rows.slice(if (rows.length() > depth) rows.length() - depth else 0, rows.length())

  val rollingScenario = mode == "depthThree" or mode == "depthZero"
  val depth = if (mode == "depthThree") 3 else 0

  action rollingEvent(event: str, newestFirst: bool): bool = {
    val incoming = (1, countValue, event)
    val updated = history.append(incoming)
    val oldestFirst = if (depth == 0) []
      else if (ring.length() == depth) ring.slice(1, depth).append(incoming)
      else ring.append(incoming)
    all {
      rollingScenario and progress < 5,
      lastAction' = if (event == "count") Count else ReadLog,
      mode' = mode,
      progress' = progress + 1,
      countValue' = if (event == "count") countValue + 1 else countValue,
      debugLines' = [],
      history' = updated,
      ring' = oldestFirst,
      entries' = if (event != "log") []
        else if (newestFirst) oldestFirst.foldl([], (reversed, row) => [row].concat(reversed))
        else oldestFirst,
    }
  }

  action count = rollingEvent("count", false)
  action readLog = rollingEvent("log", false)
  action same = all {
    lastAction' = lastAction,
    mode' = mode, progress' = progress, countValue' = countValue,
    debugLines' = debugLines, history' = history, ring' = ring, entries' = entries,
  }

  action stepIgnoresDebug = any { debugOff, debugEvent(0, GoLines, true), same }
  action stepReadsNewest = any { depthThree, count, rollingEvent("log", true), same }

  action step = any {
    debugOn, enableOnly, debugOff, plainFsm, infoLevel, depthThree, depthZero, go, stop, count, readLog,
    all { progress == 5 or (debugScenario and progress == 2), same },
  }

  val debugLinesMatchSettings = debugLines ==
    (if (not(debugEnabled) or progress == 0) []
     else if (progress == 1) GoLines else StopLines)

  val rollingLogKeepsLatestBeforeHandling =
    (rollingScenario and history != [] and history[history.length() - 1]._3 == "log")
      implies entries == suffix(history, depth)

  val invariant = debugLinesMatchSettings and rollingLogKeepsLatestBeforeHandling

  run enabledDebugLinesTest = init.then(debugOn).then(go)
    .expect(debugLinesMatchSettings).then(stop).expect(debugLinesMatchSettings)
  run enableOnlyDebugLinesTest = init.then(enableOnly).then(go)
    .expect(debugLinesMatchSettings).then(stop).expect(debugLinesMatchSettings)
  run disabledDebugLinesTest = init.then(debugOff).then(go)
    .expect(debugLinesMatchSettings).then(stop).expect(debugLinesMatchSettings)
  run plainFsmDoesNotLogTest = init.then(plainFsm).then(go)
    .expect(debugLinesMatchSettings).then(stop).expect(debugLinesMatchSettings)
  run infoLevelDoesNotPublishDebugTest = init.then(infoLevel).then(go)
    .expect(debugLinesMatchSettings).then(stop).expect(debugLinesMatchSettings)

  run rollingLogHandsOutLatestEventsTest = init.then(depthThree).then(readLog)
    .expect(entries == [(1, 0, "log")] and invariant)
    .then(count).then(readLog)
    .expect(entries == [(1, 0, "log"), (1, 0, "count"), (1, 1, "log")] and invariant)
    .then(count).then(readLog)
    .expect(entries == [(1, 1, "log"), (1, 1, "count"), (1, 2, "log")] and invariant)

  run depthZeroRecordsNothingTest = init.then(depthZero).then(count).then(readLog)
    .expect(entries == [] and invariant)

  run bugIgnoresDebugSettingTest = init.then(debugOff).then(debugEvent(0, GoLines, true))
    .expect(not(debugLinesMatchSettings))
  run bugEnableOnlyIsPlainTest = init.then(enableOnly).then(debugEvent(0, GoLines, false))
    .expect(not(debugLinesMatchSettings))
  run bugReadsNewestFirstTest = init.then(depthThree).then(count).then(rollingEvent("log", true))
    .expect(not(rollingLogKeepsLatestBeforeHandling))
}
