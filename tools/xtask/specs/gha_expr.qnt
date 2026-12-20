// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pure decision model for the GitHub Actions expression evaluator subset used by badge workflows (#1695, #1699).
module gha_expr {
  // Abstract atom kinds matching gha_expr_domain::Atom.
  // "null", "false", "true", "zero", "one", "empty", "str_zero", "str_one", "word_a", "word_b"
  pure def truthy(atom: str): bool = {
    atom != "null" and atom != "false" and atom != "zero" and atom != "empty"
  }

  pure def isStr(atom: str): bool = {
    atom == "empty" or atom == "str_zero" or atom == "str_one" or atom == "word_a" or atom == "word_b"
  }

  // -1 represents NaN (non-numeric strings).
  pure def toNum(atom: str): int = {
    if (atom == "null" or atom == "false" or atom == "zero" or atom == "empty" or atom == "str_zero") 0
    else if (atom == "true" or atom == "one" or atom == "str_one") 1
    else -1
  }

  pure def looseEq(left: str, right: str): bool = {
    if (isStr(left) and isStr(right)) left == right
    else {
      val a = toNum(left)
      val b = toNum(right)
      a >= 0 and b >= 0 and a == b
    }
  }

  pure def evalNot(v: str): str = if (truthy(v)) "false" else "true"
  pure def evalAnd(l: str, r: str): str = if (truthy(l)) r else l
  pure def evalOr(l: str, r: str): str = if (truthy(l)) l else r
  pure def evalEq(l: str, r: str): str = if (looseEq(l, r)) "true" else "false"
  pure def evalNe(l: str, r: str): str = if (looseEq(l, r)) "false" else "true"

  pure def evalOp(op: str, left: str, right: str): str = {
    if (op == "not") evalNot(left)
    else if (op == "and") evalAnd(left, right)
    else if (op == "or") evalOr(left, right)
    else if (op == "eq") evalEq(left, right)
    else evalNe(left, right)
  }

  type Case = { op: str, left: str, right: str }

  pure val CASES: List[Case] = [
    { op: "not", left: "null", right: "null" },
    { op: "not", left: "false", right: "null" },
    { op: "not", left: "zero", right: "null" },
    { op: "not", left: "empty", right: "null" },
    { op: "not", left: "str_zero", right: "null" },
    { op: "not", left: "word_a", right: "null" },
    { op: "eq", left: "null", right: "zero" },
    { op: "eq", left: "false", right: "zero" },
    { op: "eq", left: "true", right: "one" },
    { op: "eq", left: "empty", right: "zero" },
    { op: "eq", left: "str_zero", right: "zero" },
    { op: "eq", left: "empty", right: "str_zero" },
    { op: "eq", left: "word_a", right: "word_a" },
    { op: "eq", left: "word_a", right: "word_b" },
    { op: "eq", left: "word_a", right: "zero" },
    { op: "ne", left: "word_a", right: "word_b" },
    { op: "and", left: "false", right: "word_a" },
    { op: "and", left: "true", right: "word_a" },
    { op: "and", left: "empty", right: "one" },
    { op: "or", left: "word_a", right: "word_b" },
    { op: "or", left: "false", right: "word_b" },
    { op: "or", left: "zero", right: "str_zero" }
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
    val atoms = Set("null", "false", "true", "zero", "one", "empty", "str_zero", "str_one", "word_a", "word_b")
    val ops = Set("not", "and", "or", "eq", "ne")
    nondet op = oneOf(ops)
    nondet left = oneOf(atoms)
    nondet right = oneOf(atoms)
    all {
      cursor' = cursor + 1,
      applyCase({ op: op, left: left, right: right }),
    }
  }

  val safe: bool = and {
    lastResult == evalOp(lastOp, lastLeft, lastRight),
    lastTruthy == truthy(lastResult),
    (lastOp == "not") implies (lastResult == (if (truthy(lastLeft)) "false" else "true")),
    (lastOp == "and" and not(truthy(lastLeft))) implies (lastResult == lastLeft),
    (lastOp == "and" and truthy(lastLeft)) implies (lastResult == lastRight),
    (lastOp == "or" and truthy(lastLeft)) implies (lastResult == lastLeft),
    (lastOp == "or" and not(truthy(lastLeft))) implies (lastResult == lastRight),
    (lastOp == "ne") implies (lastResult == evalNot(evalEq(lastLeft, lastRight))),
  }

  run replayTest = init.then(CASES.length().reps(_ => replay))
}
