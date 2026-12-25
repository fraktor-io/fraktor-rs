// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rules for the envelopes that wait in a calling-thread mailbox, with
// one line of envelopes for each sending context
// (`crates/actor/kernel/specs/impl/calling_thread_queue_overflow_impl.qnt`,
// #2894, #2890, Apache Pekko v2.0.0
// `testkit/.../CallingThreadDispatcher.scala:109-133`, `:209-221`):
//   - A gather appends the whole line of each other context, one after the
//     other, behind the line of the gathering context.
//   - A dequeue takes the head of the line of its own context.
//   - An envelope is classified once when it is sent and once when it moves to
//     another context, always by the queue of the context where it waits.
module calling_thread_queue_overflow_rules {
  type Contract = {
    line1: List[int],
    line2: List[int],
    line3: List[int],
    orderKept: bool,
    classifiedOnce: bool,
  }

  pure val fresh: Contract = {
    line1: [],
    line2: [],
    line3: [],
    orderKept: true,
    classifiedOnce: true,
  }

  pure def withLine(c: Contract, context: int, line: List[int]): Contract =
    if (context == 1) { ...c, line1: line }
    else if (context == 2) { ...c, line2: line }
    else { ...c, line3: line }

  pure def lineOf(c: Contract, context: int): List[int] =
    if (context == 1) c.line1 else if (context == 2) c.line2 else c.line3

  // `context` sent `id`; `line` is its line after that.
  pure def observeSend(
    c: Contract, context: int, id: int, accepted: bool, line: List[int], classified: List[int]
  ): Contract = {
    val before = lineOf(c, context)
    val expected = if (accepted) before.append(id) else before
    {
      ...withLine(c, context, line),
      orderKept: c.orderKept and line == expected,
      classifiedOnce: c.classifiedOnce and classified == [id],
    }
  }

  // `context` was handed `id` from a line that was not empty; `line` is what is left.
  pure def observeDequeue(c: Contract, context: int, id: int, line: List[int]): Contract = {
    ...withLine(c, context, line),
    orderKept: c.orderKept and [id].concat(line) == lineOf(c, context),
  }

  // `context` (1 or 2) took over the lines of the other contexts; `line` is its line after that.
  pure def observeGather(c: Contract, context: int, line: List[int], classified: List[int]): Contract = {
    val moved = if (context == 1) c.line2.concat(c.line3) else c.line1.concat(c.line3)
    val expected = lineOf(c, context).concat(moved)
    {
      line1: if (context == 1) line else [],
      line2: if (context == 2) line else [],
      line3: [],
      orderKept: c.orderKept and line == expected,
      classifiedOnce: c.classifiedOnce and classified == moved,
    }
  }

  // `stale` names the waiting envelopes that another context's queue classified last.
  pure def contractHolds(c: Contract, stale: Set[int]): bool =
    c.orderKept and c.classifiedOnce and stale == Set()
}
