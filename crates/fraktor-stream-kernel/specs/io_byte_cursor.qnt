// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 ByteStringParser.scala:185-264. The reader is synchronous and owns no callbacks or resources.
module io_byte_cursor {
  pure val input = [31, 139, 0, 255]
  var st: { before: int, count: int, offset: int, prefix: List[int], remaining: List[int], ok: bool }

  action init = st' = { before: 0, count: 0, offset: 0, prefix: [], remaining: input, ok: true }

  action skip(n: int): bool = {
    val fits = n <= st.remaining.length()
    val end = if (fits) st.offset + n else st.offset
    st' = {
      before: st.offset, count: n, offset: end, ok: fits,
      prefix: input.slice(0, end), remaining: input.slice(end, input.length())
    }
  }

  action step = any { skip(0), skip(1), skip(2), skip(3), skip(4), skip(5) }

  val skipResult = st.ok == (st.before + st.count <= input.length())
  val skipOffset = st.offset == (if (st.ok) st.before + st.count else st.before)
  val partition = st.prefix.length() == st.offset and st.prefix.concat(st.remaining) == input
  val invariant = and { skipResult, skipOffset, partition }

  run everyBoundaryTest = init.then(skip(0)).then(skip(1)).then(skip(1)).then(skip(1)).then(skip(1))
    .then(skip(0)).then(skip(1)).expect(invariant and not(st.ok) and st.prefix == input)

  run retryShortTest = init.then(skip(2)).then(skip(3)).then(skip(2))
    .expect(invariant and st.ok and st.offset == 4)

  run exactTest = init.then(skip(4)).expect(invariant and st.ok)

  action bugSkip(n: int): bool = all {
    n > st.remaining.length(),
    st' = { ...st, before: st.offset, count: n, offset: st.offset + 1, ok: false },
  }

  run advanceOnShortTest = init.then(skip(2)).then(bugSkip(3))
    .expect(not(skipOffset) and not(invariant))
}
