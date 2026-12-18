// SPDX-License-Identifier: Apache-2.0
// Why an attempt's key was rejected, narrowed without ever reading a secret. The gate gets three
// flags per secret from workflow expressions: registered, has whitespace or a line break, starts
// with `sk-ant-api`. `next` reads which key source the CLI saw (`apiKeySource` of the session's
// init message) and the API error. A rejected key is blamed on its shape first, then on the value
// not reaching the CLI, and only then on the key itself (revoked or deleted). A key whose budget
// is used up (`billing_error`, such as a credit balance too low) is named `out_of_credit`: the API
// accepted the key, so it is never mistaken for a revoked one, and the run still tries the next key.
module claude_review_diagnosis {
  // `checked` is false when the workflow passed no shape flags (an older workflow file).
  type Shape = { registered: bool, checked: bool, apiPrefix: bool, whitespace: bool }
  // `key` is the attempted secret (1 to 3); `source` is "env" (`ANTHROPIC_API_KEY`), "none" (no
  // key or no session), or "other".
  type Row = { shapes: List[Shape], key: int, source: str, error: str }

  pure val GOOD: Shape = { registered: true, checked: true, apiPrefix: true, whitespace: false }
  pure val UNSET: Shape = { registered: false, checked: true, apiPrefix: false, whitespace: false }
  pure val CHECKS = Set("unset", "unchecked", "whitespace", "not_api_key", "well_formed")
  pure val DIAGNOSES = Set("not_authentication", "whitespace", "not_api_key", "not_passed", "unchecked", "revoked", "out_of_credit")
  // The SDK's assistant error codes (`SDKAssistantMessageError`), and `none` for no API error.
  // `next` reports each by its own code, so an unavailable model and an account on hold differ.
  pure val ERRORS = Set(
    "authentication_failed", "oauth_org_not_allowed", "account_on_hold", "verification_required", "billing_error",
    "rate_limit", "overloaded", "invalid_request", "model_not_found", "server_error", "unknown", "max_output_tokens",
    "cloud_credential_error", "none",
  )

  // Each step of the narrowing, a shape fault on a key that is not the attempted one, both faults
  // at once, errors that are not authentication failures, and a rejected unregistered key, which
  // the try order never attempts and which is never blamed on the key itself.
  pure val ROWS: List[Row] = [
    { shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { shapes: [GOOD, { ...GOOD, whitespace: true }, GOOD], key: 2, source: "env", error: "authentication_failed" },
    { shapes: [GOOD, GOOD, { ...GOOD, apiPrefix: false }], key: 3, source: "env", error: "authentication_failed" },
    { shapes: [{ ...GOOD, whitespace: true, apiPrefix: false }, GOOD, UNSET], key: 1, source: "env", error: "authentication_failed" },
    { shapes: [GOOD, GOOD, GOOD], key: 2, source: "none", error: "authentication_failed" },
    { shapes: [GOOD, GOOD, GOOD], key: 3, source: "other", error: "authentication_failed" },
    { shapes: [{ ...GOOD, checked: false }, GOOD, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { shapes: [GOOD, { ...GOOD, whitespace: true }, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { shapes: [GOOD, GOOD, { ...GOOD, apiPrefix: false }], key: 3, source: "env", error: "billing_error" },
    { shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "none" },
    { shapes: [UNSET, GOOD, UNSET], key: 2, source: "env", error: "rate_limit" },
    { shapes: [UNSET, GOOD, GOOD], key: 1, source: "env", error: "authentication_failed" },
    { shapes: [GOOD, GOOD, GOOD], key: 1, source: "env", error: "model_not_found" },
    { shapes: [GOOD, GOOD, GOOD], key: 2, source: "env", error: "account_on_hold" },
    { shapes: [GOOD, GOOD, GOOD], key: 2, source: "env", error: "billing_error" },
    { shapes: [GOOD, GOOD, GOOD], key: 1, source: "none", error: "billing_error" },
  ]

  pure def check(s: Shape): str =
    if (not(s.registered)) "unset"
    else if (not(s.checked)) "unchecked"
    else if (s.whitespace) "whitespace"
    else if (not(s.apiPrefix)) "not_api_key"
    else "well_formed"

  pure def diagnose(c: str, source: str, error: str): str =
    if (error == "billing_error") "out_of_credit"
    else if (error != "authentication_failed") "not_authentication"
    else if (c == "whitespace" or c == "not_api_key") c
    else if (source != "env") "not_passed"
    else if (c == "well_formed") "revoked"
    else "unchecked"

  var index: int
  var current: Row
  // The gate's verdict for each secret, by its number.
  var checks: List[str]
  var diagnosis: str
  // The API error code `next` reports for the attempt.
  var reportedError: str

  action visit(i: int): bool = {
    val r = ROWS[i]
    val cs = r.shapes.foldl([], (acc, s) => acc.append(check(s)))
    all {
      index' = i,
      current' = r,
      checks' = cs,
      diagnosis' = diagnose(cs[r.key - 1], r.source, r.error),
      reportedError' = r.error,
    }
  }
  action init = visit(0)
  action step = visit((index + 1) % ROWS.length())

  val attempted = checks[current.key - 1]
  val auth = current.error == "authentication_failed"
  val known = CHECKS.contains(attempted) and DIAGNOSES.contains(diagnosis)
  // The verdict is the attempted key's own: a fault on another secret is never blamed.
  val unset_iff_unregistered = 0.to(2).forall(i => (checks[i] == "unset") == not(current.shapes[i].registered))
  val credit = current.error == "billing_error"
  val only_authentication_is_narrowed = not(auth or credit) iff diagnosis == "not_authentication"
  // A used-up budget is named as such whatever the key's shape or source, and never as revoked.
  val credit_named = credit iff diagnosis == "out_of_credit"
  // (1) The shape is blamed first.
  val shape_first = (auth and (attempted == "whitespace" or attempted == "not_api_key")) implies diagnosis == attempted
  // (2) Then a value the CLI never saw.
  val passed_second = (auth and Set("well_formed", "unchecked").contains(attempted) and current.source != "env")
    implies diagnosis == "not_passed"
  // (3) The key itself only when it is well-formed and reached the CLI.
  val revoked_last = diagnosis == "revoked" iff (auth and attempted == "well_formed" and current.source == "env")
  // Every documented code is reported as itself, never folded into another.
  val error_reported_as_itself = ERRORS.contains(current.error) and reportedError == current.error
  val safe = and {
    known,
    error_reported_as_itself,
    unset_iff_unregistered,
    only_authentication_is_narrowed,
    credit_named,
    shape_first,
    passed_second,
    revoked_last,
  }

  run diagnosisTest = init
    .then(all { assert(diagnosis == "revoked"), step })
    .then(all { assert(checks[1] == "whitespace" and diagnosis == "whitespace"), step })
    .then(all { assert(checks[2] == "not_api_key" and diagnosis == "not_api_key"), step })
    .then(all { assert(checks == ["whitespace", "well_formed", "unset"] and diagnosis == "whitespace"), step })
    .then(all { assert(diagnosis == "not_passed"), step })
    .then(all { assert(diagnosis == "not_passed"), step })
    .then(all { assert(checks[0] == "unchecked" and diagnosis == "unchecked"), step })
    .then(all { assert(diagnosis == "revoked"), step })
    .then(all { assert(diagnosis == "out_of_credit"), step })
    .then(all { assert(diagnosis == "not_authentication"), step })
    .then(all { assert(checks == ["unset", "well_formed", "unset"] and diagnosis == "not_authentication"), step })
    .then(all { assert(checks[0] == "unset" and diagnosis == "unchecked"), step })
    .then(all { assert(reportedError == "model_not_found" and diagnosis == "not_authentication"), step })
    .then(all { assert(reportedError == "account_on_hold" and diagnosis == "not_authentication"), step })
    .then(all { assert(checks[1] == "well_formed" and diagnosis == "out_of_credit"), step })
    .then(all { assert(current.source == "none" and diagnosis == "out_of_credit"), step })
}
