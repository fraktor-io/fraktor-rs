// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Gate observations and the final comment after a failed, successful or retryable attempt.
// A prefix comparison cannot establish the identity or validity of a credential.
module claude_review_diagnosis {
  // `checked` is false when the workflow passed no shape flags (an older workflow file).
  type Shape = { registered: bool, checked: bool, apiPrefix: bool, whitespace: bool }
  // `key` is the attempted secret (1 to 3); `source` is "env" (`ANTHROPIC_API_KEY`), "none" (no
  // key or no session), or "other".
  type Row = { succeeded: bool, more: bool, shapes: List[Shape], key: int, source: str, error: str }
  type Failure = { end: str, error: str, diagnosis: str }

  pure val GOOD: Shape = { registered: true, checked: true, apiPrefix: true, whitespace: false }
  pure val UNSET: Shape = { registered: false, checked: true, apiPrefix: false, whitespace: false }
  pure val CHECKS = Set("unset", "unchecked", "whitespace", "prefix_mismatch", "prefix_match")
  pure val DIAGNOSES = Set("not_authentication", "whitespace", "source_unconfirmed", "unchecked", "authentication_rejected", "billing_rejected")
  // The SDK's assistant error codes (`SDKAssistantMessageError`) and the two codes for missing evidence.
  // `next` reports each by its own code, so an unavailable model and an account on hold differ.
  pure val ERRORS = Set(
    "authentication_failed", "oauth_org_not_allowed", "account_on_hold", "verification_required", "billing_error",
    "rate_limit", "overloaded", "invalid_request", "model_not_found", "server_error", "unknown", "max_output_tokens",
    "cloud_credential_error", "none", "unrecognized",
  )
  pure val RETRYABLE = Set("authentication_failed", "billing_error", "rate_limit")
  pure val UNKNOWN_ERROR = Set("none", "unknown", "unrecognized")
  pure val STOPPED = "stopped: the review failed without a retryable API error"
  pure val EXHAUSTED = "stopped after all attempts (authentication, rate limit, or billing)"
  pure val NO_FAILURE: Failure = { end: "", error: "", diagnosis: "" }

  // The last two rows cover a successful review and a retry with another key available.
  pure val ROWS: List[Row] = [
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, { ...GOOD, whitespace: true }, GOOD], key: 2, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, { ...GOOD, apiPrefix: false }], key: 3, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [{ ...GOOD, whitespace: true, apiPrefix: false }, GOOD, UNSET], key: 1, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 2, source: "none", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 3, source: "other", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [{ ...GOOD, checked: false }, GOOD, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, { ...GOOD, whitespace: true }, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, { ...GOOD, apiPrefix: false }], key: 3, source: "env", error: "billing_error" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "none" },
    { succeeded: false, more: false, shapes: [UNSET, GOOD, UNSET], key: 2, source: "env", error: "rate_limit" },
    { succeeded: false, more: false, shapes: [UNSET, GOOD, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "model_not_found" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 2, source: "env", error: "account_on_hold" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 2, source: "env", error: "billing_error" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "none", error: "billing_error" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "unknown" },
    { succeeded: false, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "unrecognized" },
    { succeeded: true, more: false, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "none" },
    { succeeded: false, more: true, shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "rate_limit" },
  ]

  pure def check(s: Shape): str =
    if (not(s.registered)) "unset"
    else if (not(s.checked)) "unchecked"
    else if (s.whitespace) "whitespace"
    else if (not(s.apiPrefix)) "prefix_mismatch"
    else "prefix_match"

  pure def diagnose(c: str, source: str, error: str): str =
    if (error == "billing_error") "billing_rejected"
    else if (error != "authentication_failed") "not_authentication"
    else if (c == "whitespace") c
    else if (source != "env") "source_unconfirmed"
    else if (c == "prefix_match" or c == "prefix_mismatch") "authentication_rejected"
    else "unchecked"

  var reviewed: bool
  var retry: bool
  var comments: int
  var marked: bool
  var index: int
  var current: Row
  // The gate's verdict for each secret, by its number.
  var checks: List[str]
  var diagnosis: str
  // The API error code `next` reports for the attempt.
  var reportedError: str
  var failure: Failure

  action visit(i: int): bool = {
    val r = ROWS[i]
    val keyError = RETRYABLE.contains(r.error)
    val again = not(r.succeeded) and r.more and keyError
    val report = if (r.succeeded) "reviewed" else if (again) "retry" else "failed"
    val cs = r.shapes.foldl([], (acc, s) => acc.append(check(s)))
    val observed = diagnose(cs[r.key - 1], r.source, r.error)
    val unknown = UNKNOWN_ERROR.contains(r.error)
    all {
      reviewed' = r.succeeded,
      retry' = again,
      comments' = if (report == "retry") 0 else 1,
      marked' = report == "reviewed",
      index' = i,
      current' = r,
      checks' = cs,
      diagnosis' = observed,
      reportedError' = r.error,
      failure' = if (report == "failed") {
        end: if (keyError) EXHAUSTED else STOPPED,
        error: if (unknown) "unknown" else r.error,
        diagnosis: if (unknown) "unknown" else observed,
      } else NO_FAILURE,
    }
  }
  action init = visit(0)
  action step = visit((index + 1) % ROWS.length())

  val attempted = checks[current.key - 1]
  val auth = current.error == "authentication_failed"
  val known = CHECKS.contains(attempted) and DIAGNOSES.contains(diagnosis)
  // The verdict is the attempted key's own: a fault on another secret is never blamed.
  val unset_iff_unregistered = 0.to(2).forall(i => (checks[i] == "unset") == not(current.shapes[i].registered))
  val billing = current.error == "billing_error"
  val prefix_checked = Set("prefix_match", "prefix_mismatch").contains(attempted)
  val terminal_failure = not(reviewed) and not(retry)
  val unknown_error = UNKNOWN_ERROR.contains(current.error)
  val safe = and {
    known,
    ERRORS.contains(current.error) and reportedError == current.error,
    unset_iff_unregistered,
    not(auth or billing) iff diagnosis == "not_authentication",
    billing iff diagnosis == "billing_rejected",
    (auth and attempted == "whitespace") iff diagnosis == "whitespace",
    (auth and attempted != "whitespace" and current.source != "env") iff diagnosis == "source_unconfirmed",
    (auth and prefix_checked and current.source == "env") iff diagnosis == "authentication_rejected",
    (auth and Set("unset", "unchecked").contains(attempted) and current.source == "env") iff diagnosis == "unchecked",
    terminal_failure implies (comments == 1 and not(marked)),
    terminal_failure implies ((failure.end == EXHAUSTED) iff RETRYABLE.contains(reportedError)),
    terminal_failure implies ((failure.end == STOPPED) iff not(RETRYABLE.contains(reportedError))),
    (terminal_failure and unknown_error) implies (failure.error == "unknown" and failure.diagnosis == "unknown"),
    (terminal_failure and not(unknown_error)) implies (failure.error == reportedError and failure.diagnosis == diagnosis),
    not(terminal_failure) implies failure == NO_FAILURE,
    reviewed implies (comments == 1 and marked),
    retry implies (comments == 0 and not(marked)),
  }

  run diagnosisTest = init
    .then(all { assert(diagnosis == "authentication_rejected"), step })
    .then(all { assert(checks[1] == "whitespace" and diagnosis == "whitespace"), step })
    .then(all { assert(checks[2] == "prefix_mismatch" and diagnosis == "authentication_rejected"), step })
    .then(all { assert(checks == ["whitespace", "prefix_match", "unset"] and diagnosis == "whitespace"), step })
    .then(all { assert(diagnosis == "source_unconfirmed"), step })
    .then(all { assert(diagnosis == "source_unconfirmed"), step })
    .then(all { assert(checks[0] == "unchecked" and diagnosis == "unchecked"), step })
    .then(all { assert(diagnosis == "authentication_rejected"), step })
    .then(all { assert(diagnosis == "billing_rejected"), step })
    .then(all { assert(diagnosis == "not_authentication"), step })
    .then(all { assert(checks == ["unset", "prefix_match", "unset"] and diagnosis == "not_authentication"), step })
    .then(all { assert(checks[0] == "unset" and diagnosis == "unchecked"), step })
    .then(all { assert(reportedError == "model_not_found" and diagnosis == "not_authentication"), step })
    .then(all { assert(reportedError == "account_on_hold" and diagnosis == "not_authentication"), step })
    .then(all { assert(checks[1] == "prefix_match" and diagnosis == "billing_rejected"), step })
    .then(all { assert(current.source == "none" and failure.diagnosis == "billing_rejected"), step })
    .then(all { assert(failure.end == STOPPED and failure.error == "unknown" and failure.diagnosis == "unknown"), step })
    .then(all { assert(reportedError == "unrecognized" and failure.error == "unknown" and failure.diagnosis == "unknown"), step })
    .then(all { assert(reviewed and marked and comments == 1), step })
    .then(all { assert(retry and not(marked) and comments == 0), step })
}
