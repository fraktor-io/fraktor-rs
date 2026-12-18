// SPDX-License-Identifier: Apache-2.0
// The PR-Agent agent step: preflight, the command sequence with bounded retry, and how the run ends.
// A failed run of this workflow is shown on main, so only integrity faults may fail it.
module pr_agent_lifecycle {
  pure val MAX_ATTEMPTS = 2
  pure val CODES = Set("missing_endpoint", "version_mismatch", "endpoint_conn_refused", "endpoint_timeout",
    "endpoint_http_5xx", "endpoint_http_error", "command_failed")

  type Scenario = { endpoint: bool, version: bool, curlExit: int, httpCode: int, command: str, failing: List[int] }
  type Result = { exitCode: int, diagnostics: List[str], attempts: List[int] }

  pure def healthy(command: str, failing: List[int]): Scenario =
    { endpoint: true, version: true, curlExit: 0, httpCode: 200, command: command, failing: failing }
  pure def probed(curlExit: int, httpCode: int, command: str): Scenario =
    { endpoint: true, version: true, curlExit: curlExit, httpCode: httpCode, command: command, failing: [] }

  // `failing` holds, per command, how many leading attempts fail.
  pure val SCENARIOS: List[Scenario] = [
    healthy("auto", [0, 0]),
    healthy("review", [1]),
    healthy("auto", [2, 0]),
    healthy("describe", [2]),
    probed(7, 0, "auto"),
    probed(28, 0, "review"),
    probed(0, 503, "auto"),
    probed(0, 404, "improve"),
    probed(6, 0, "review"),
    { ...healthy("auto", []), endpoint: false },
    { ...healthy("review", []), version: false },
    { ...healthy("improve", [0]), httpCode: 204 },
  ]

  pure def probe(curlExit: int, httpCode: int): str =
    if (curlExit == 7) "endpoint_conn_refused"
    else if (curlExit == 28) "endpoint_timeout"
    else if (curlExit != 0) "endpoint_http_error"
    else if (httpCode >= 200 and httpCode <= 299) ""
    else if (httpCode >= 500 and httpCode <= 599) "endpoint_http_5xx"
    else "endpoint_http_error"

  pure def afterAttempt(attempt: int, succeeded: bool): str =
    if (succeeded) "succeeded" else if (attempt < MAX_ATTEMPTS) "retry" else "exhausted"

  pure def commands(command: str): List[str] = if (command == "auto") ["review", "improve"] else [command]

  // Runs one command until it succeeds or exhausts its attempts.
  pure def commandResult(failing: int): { made: int, exhausted: bool } = {
    val result = range(1, MAX_ATTEMPTS + 1).foldl({ made: 0, exhausted: false, done: false }, (s, attempt) =>
      if (s.done) s
      else {
        val decision = afterAttempt(attempt, attempt > failing)
        { made: attempt, exhausted: decision == "exhausted", done: decision != "retry" }
      })
    { made: result.made, exhausted: result.exhausted }
  }

  pure def execute(s: Scenario): Result =
    if (not(s.endpoint)) { exitCode: 1, diagnostics: ["missing_endpoint"], attempts: [] }
    else if (not(s.version)) { exitCode: 1, diagnostics: ["version_mismatch"], attempts: [] }
    else if (probe(s.curlExit, s.httpCode) != "") {
      exitCode: 0, diagnostics: [probe(s.curlExit, s.httpCode)], attempts: []
    }
    else s.failing.foldl({ exitCode: 0, diagnostics: [], attempts: [] }, (r, failing) => {
      val c = commandResult(failing)
      {
        exitCode: r.exitCode,
        diagnostics: if (c.exhausted) r.diagnostics.append("command_failed") else r.diagnostics,
        attempts: r.attempts.append(c.made),
      }
    })

  var index: int
  var scenario: Scenario
  var exitCode: int
  var diagnostics: List[str]
  var attempts: List[int]

  action visit(i: int): bool = {
    val s = SCENARIOS[i]
    val r = execute(s)
    all {
      index' = i,
      scenario' = s,
      exitCode' = r.exitCode,
      diagnostics' = r.diagnostics,
      attempts' = r.attempts,
    }
  }
  action init = visit(0)
  action step = visit((index + 1) % SCENARIOS.length())

  val integrity = scenario.endpoint and scenario.version
  val advisory_outage_never_fails_main = integrity implies exitCode == 0
  val config_fault_fails_closed = not(integrity) implies (exitCode == 1 and attempts == [])
  val retries_bounded = attempts.foldl(true, (ok, made) => ok and made >= 1 and made <= MAX_ATTEMPTS)
  val diagnostics_closed = diagnostics.foldl(true, (ok, code) => ok and CODES.contains(code))
  val every_command_runs = (integrity and probe(scenario.curlExit, scenario.httpCode) == "")
    implies attempts.length() == commands(scenario.command).length()
  val safe = and {
    advisory_outage_never_fails_main,
    config_fault_fails_closed,
    retries_bounded,
    diagnostics_closed,
    every_command_runs,
  }

  run retryTest = init.then(all { assert(attempts == [1, 1] and diagnostics == []), step })
    .then(all { assert(attempts == [2] and diagnostics == []), step })
    .then(all { assert(attempts == [2, 1] and diagnostics == ["command_failed"] and exitCode == 0), step })
  run outageTest = init.then(visit(4))
    .then(all { assert(diagnostics == ["endpoint_conn_refused"] and exitCode == 0), visit(9) })
    .then(all { assert(diagnostics == ["missing_endpoint"] and exitCode == 1), visit(10) })
    .then(all { assert(diagnostics == ["version_mismatch"] and exitCode == 1), step })
}
