// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which value of `vars.CLAUDE_REVIEW_MODEL` the gate hands to the review's `claude_args`. The
// action splits that text like a shell, so a value that could add a flag must stop the run.
module claude_review_model {
  type Value = {
    empty: bool,
    leadingDash: bool,
    separator: bool,
    tooLong: bool,
  }

  pure val CHOICES = Set("default", "named", "rejected")

  pure val PLAIN: Value = { empty: false, leadingDash: false, separator: false, tooLong: false }

  // One row per choice, one per reason to reject, and rows with two reasons at once.
  pure val SCENARIOS: List[Value] = [
    PLAIN,
    { ...PLAIN, empty: true },
    { ...PLAIN, leadingDash: true },
    { ...PLAIN, separator: true },
    { ...PLAIN, tooLong: true },
    { ...PLAIN, leadingDash: true, separator: true },
    { ...PLAIN, separator: true, tooLong: true },
  ]

  pure def choose(v: Value): str =
    if (v.empty) "default"
    else if (v.leadingDash or v.separator or v.tooLong) "rejected"
    else "named"

  var index: int
  var value: Value
  var choice: str

  action visit(i: int): bool = all {
    index' = i,
    value' = SCENARIOS[i],
    choice' = choose(SCENARIOS[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % SCENARIOS.length())

  val named_is_plain = choice == "named" implies not(value.empty or value.leadingDash or value.separator or value.tooLong)
  val default_only_when_empty = (choice == "default") == value.empty
  val choices_closed = CHOICES.contains(choice)
  val safe = and {
    named_is_plain,
    default_only_when_empty,
    choices_closed,
  }

  run choicesTest = init
    .then(all { assert(choice == "named"), visit(1) })
    .then(all { assert(choice == "default"), visit(2) })
    .then(all { assert(choice == "rejected"), visit(3) })
    .then(all { assert(choice == "rejected"), visit(4) })
    .then(all { assert(choice == "rejected"), step })
}
