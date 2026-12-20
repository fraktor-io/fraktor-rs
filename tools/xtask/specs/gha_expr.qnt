// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pure decision model for the GitHub Actions expression evaluator subset used by badge workflows (#1695, #1699).
module gha_expr {
  // Abstract atom and composite-reference kinds matching gha_expr_domain.
  // "null", "false", "true", "zero", "one", "empty", "str_zero", "str_one", "word_a", "word_b",
  // "obj_a", "obj_a_alias" (same instance as obj_a via different notation),
  // "obj_b" (distinct instance with identical content), "arr_a", "arr_b" (distinct empty arrays).
  pure def truthy(a: str): bool = a != "null" and a != "false" and a != "zero" and a != "empty"
  pure def refId(a: str): int = if (a == "obj_a" or a == "obj_a_alias") 1 else if (a == "obj_b") 2 else if (a == "arr_a") 3 else if (a == "arr_b") 4 else 0
  pure def isComposite(a: str): bool = refId(a) > 0
  pure def isStr(a: str): bool = a == "empty" or a == "str_zero" or a == "str_one" or a == "word_a" or a == "word_b"
  // -1 represents NaN (non-numeric strings and composites).
  pure def toNum(a: str): int = if (a == "null" or a == "false" or a == "zero" or a == "empty" or a == "str_zero") 0 else if (a == "true" or a == "one" or a == "str_one") 1 else -1
  pure def looseEq(l: str, r: str): bool = if (isComposite(l) or isComposite(r)) refId(l) > 0 and refId(l) == refId(r) else if (isStr(l) and isStr(r)) l == r else toNum(l) >= 0 and toNum(r) >= 0 and toNum(l) == toNum(r)
  pure def evalNot(v: str): str = if (truthy(v)) "false" else "true"
  pure def evalAnd(l: str, r: str): str = if (truthy(l)) r else l
  pure def evalOr(l: str, r: str): str = if (truthy(l)) l else r
  pure def evalEq(l: str, r: str): str = if (looseEq(l, r)) "true" else "false"
  pure def evalNe(l: str, r: str): str = if (looseEq(l, r)) "false" else "true"
  pure def evalOp(op: str, l: str, r: str): str = if (op == "not") evalNot(l) else if (op == "and") evalAnd(l, r) else if (op == "or") evalOr(l, r) else if (op == "eq") evalEq(l, r) else evalNe(l, r)

  type Case = { op: str, left: str, right: str }

  pure val CASES: List[Case] = [
    { op: "not", left: "null", right: "null" },       { op: "not", left: "false", right: "null" },
    { op: "not", left: "zero", right: "null" },       { op: "not", left: "empty", right: "null" },
    { op: "not", left: "str_zero", right: "null" },   { op: "not", left: "word_a", right: "null" },
    { op: "eq", left: "null", right: "zero" },        { op: "eq", left: "false", right: "zero" },
    { op: "eq", left: "true", right: "one" },         { op: "eq", left: "empty", right: "zero" },
    { op: "eq", left: "str_zero", right: "zero" },    { op: "eq", left: "empty", right: "str_zero" },
    { op: "eq", left: "word_a", right: "word_a" },    { op: "eq", left: "word_a", right: "word_b" },
    { op: "eq", left: "word_a", right: "zero" },      { op: "ne", left: "word_a", right: "word_b" },
    { op: "and", left: "false", right: "word_a" },    { op: "and", left: "true", right: "word_a" },
    { op: "and", left: "empty", right: "one" },       { op: "or", left: "word_a", right: "word_b" },
    { op: "or", left: "false", right: "word_b" },     { op: "or", left: "zero", right: "str_zero" },
    { op: "eq", left: "obj_a", right: "obj_a" },      { op: "eq", left: "obj_a", right: "obj_a_alias" },
    { op: "ne", left: "obj_a", right: "obj_a_alias" },{ op: "eq", left: "obj_a", right: "obj_b" },
    { op: "ne", left: "obj_a", right: "obj_b" },      { op: "eq", left: "arr_a", right: "arr_b" },
    { op: "eq", left: "obj_a", right: "arr_a" },      { op: "eq", left: "obj_a", right: "zero" }
  ]

  var cursor: int
  var lastOp: str
  var lastLeft: str
  var lastRight: str
  var lastResult: str
  var lastTruthy: bool

  action init = all {
    cursor' = 0,
    lastOp' = "eq",
    lastLeft' = "null",
    lastRight' = "null",
    lastResult' = "true",
    lastTruthy' = true,
  }

  action applyCase(c: Case): bool = {
    val res = evalOp(c.op, c.left, c.right)
    all {
      lastOp' = c.op,
      lastLeft' = c.left,
      lastRight' = c.right,
      lastResult' = res,
      lastTruthy' = truthy(res),
    }
  }

  action replay = all {
    cursor < CASES.length(),
    cursor' = cursor + 1,
    applyCase(CASES[cursor]),
  }

  action step = {
    val atoms = Set(
      "null", "false", "true", "zero", "one", "empty", "str_zero", "str_one", "word_a", "word_b",
      "obj_a", "obj_a_alias", "obj_b", "arr_a", "arr_b"
    )
    val ops = Set("not", "and", "or", "eq", "ne")
    nondet op = oneOf(ops)
    nondet left = oneOf(atoms)
    nondet right = oneOf(atoms)
    all {
      cursor' = cursor + 1,
      applyCase({ op: op, left: left, right: right }),
    }
  }

  // Independent reference-identity specification (does not call refId / looseEq / evalOp).
  pure def sameCompositeAlias(l: str, r: str): bool =
    ((l == "obj_a" or l == "obj_a_alias") and (r == "obj_a" or r == "obj_a_alias"))
    or (l == "obj_b" and r == "obj_b")
    or (l == "arr_a" and r == "arr_a")
    or (l == "arr_b" and r == "arr_b")
  pure def isCompositeName(a: str): bool =
    a == "obj_a" or a == "obj_a_alias" or a == "obj_b" or a == "arr_a" or a == "arr_b"

  val safe: bool = and {
    lastResult == evalOp(lastOp, lastLeft, lastRight),
    lastTruthy == truthy(lastResult),
    (lastOp == "not") implies (lastResult == (if (truthy(lastLeft)) "false" else "true")),
    (lastOp == "and" and not(truthy(lastLeft))) implies (lastResult == lastLeft),
    (lastOp == "and" and truthy(lastLeft)) implies (lastResult == lastRight),
    (lastOp == "or" and truthy(lastLeft)) implies (lastResult == lastLeft),
    (lastOp == "or" and not(truthy(lastLeft))) implies (lastResult == lastRight),
    (lastOp == "ne") implies (lastResult == evalNot(evalEq(lastLeft, lastRight))),
    (lastOp == "eq" and sameCompositeAlias(lastLeft, lastRight)) implies (lastResult == "true"),
    (lastOp == "eq" and (isCompositeName(lastLeft) or isCompositeName(lastRight)) and not(sameCompositeAlias(lastLeft, lastRight))) implies (lastResult == "false"),
  }

  run replayTest = init.then(CASES.length().reps(_ => replay))

  // Model-level negative controls: mutated composite identity outcomes violate `safe`.
  run conflateRefViolatesSafeTest = init.then(all {
    cursor' = 1, lastOp' = "eq", lastLeft' = "obj_a", lastRight' = "obj_b",
    lastResult' = "true", lastTruthy' = true,
  }).then(all {
    assert(not(safe)),
    cursor' = cursor, lastOp' = lastOp, lastLeft' = lastLeft, lastRight' = lastRight,
    lastResult' = lastResult, lastTruthy' = lastTruthy,
  })

  run splitAliasViolatesSafeTest = init.then(all {
    cursor' = 1, lastOp' = "eq", lastLeft' = "obj_a", lastRight' = "obj_a_alias",
    lastResult' = "false", lastTruthy' = false,
  }).then(all {
    assert(not(safe)),
    cursor' = cursor, lastOp' = lastOp, lastLeft' = lastLeft, lastRight' = lastRight,
    lastResult' = lastResult, lastTruthy' = lastTruthy,
  })
}
