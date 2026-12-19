// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which reads of `secrets` `xtask check-workflows` accepts in a workflow expression. A literal
// name sends the runner that one secret; a computed name, `secrets.*` or the whole context sends
// every secret, and so does `toJSON` around any of them, which CodeQL reports as
// `actions/excessive-secrets-exposure`. Each row is an expression the replay writes verbatim.
module claude_review_secret_reads {
  // `selector` is "property" (`secrets.NAME`), "quoted" (`secrets['NAME']`) or "other";
  // `serialized` says whether an enclosing `toJSON(...)` holds the reference.
  type Row = { form: str, selector: str, serialized: bool }

  pure val ROWS: List[Row] = [
    { form: "secrets.TOKEN != ''", selector: "property", serialized: false },
    { form: "secrets['TOKEN'] != ''", selector: "quoted", serialized: false },
    { form: "startsWith(secrets.TOKEN, 'x') || toJSON(github) != ''", selector: "property", serialized: false },
    { form: "toJSON(github) != '' && contains(secrets.TOKEN, fromJSON('1'))", selector: "property", serialized: false },
    { form: "secrets[format('T{0}', 'OKEN')] != ''", selector: "other", serialized: false },
    { form: "toJSON(secrets.*)", selector: "other", serialized: true },
    { form: "toJSON(secrets)", selector: "other", serialized: true },
    { form: "toJSON(secrets.TOKEN)", selector: "property", serialized: true },
    { form: "contains(toJSON(secrets['TOKEN']), 'x')", selector: "quoted", serialized: true },
    { form: "format('{0}', ToJson( secrets.TOKEN ))", selector: "property", serialized: true },
  ]

  pure def literal(r: Row): bool = not(r.serialized) and Set("property", "quoted").contains(r.selector)

  var index: int
  var current: Row
  var accepted: bool

  action visit(i: int): bool = all { index' = i, current' = ROWS[i], accepted' = literal(ROWS[i]) }
  action init = visit(0)
  action step = visit((index + 1) % ROWS.length())

  // A serialized secret is never accepted, whatever selects it.
  val serialized_rejected = current.serialized implies not(accepted)
  val only_literal_names = accepted implies Set("property", "quoted").contains(current.selector)
  val literal_accepted = (not(current.serialized) and current.selector != "other") implies accepted
  val safe = and { serialized_rejected, only_literal_names, literal_accepted }

  run readsTest = init
    .then(all { assert(accepted), step })
    .then(all { assert(accepted), step })
    .then(all { assert(accepted), step })
    .then(all { assert(accepted), step })
    .then(all { assert(not(accepted)), step })
    .then(all { assert(not(accepted)), step })
    .then(all { assert(not(accepted)), step })
    .then(all { assert(not(accepted) and current.selector == "property"), step })
    .then(all { assert(not(accepted) and current.selector == "quoted"), step })
    .then(all { assert(not(accepted)), step })
}
