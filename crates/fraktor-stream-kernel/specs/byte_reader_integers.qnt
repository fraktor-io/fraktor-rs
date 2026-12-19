// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 ByteStringParser.ByteReader (ByteStringParser.scala:185-264).
// Reads are synchronous and own no deferred callbacks or drop obligations.
module byte_reader_integers {
  pure val bytes = [128, 1, 2, 3, 4, 5, 6, 255, 8, 9]
  var st: { offset: int, rest: List[int], ok: bool, little: bool, value: int }

  action prefix(n: int): bool =
    st' = { offset: 0, rest: bytes.slice(0, n), ok: false, little: false, value: 0 }

  action init = prefix(10)

  // Sign extend the most significant byte before accumulating lower bytes.
  action read(width: int, little: bool): bool = {
    val available = st.rest.length()
    if (available < width)
      st' = { ...st, ok: false, little: little, value: 0 }
    else {
      val decoded = range(0, width).foldl(0, (acc, i) => {
        val b = st.rest.nth(if (little) width - 1 - i else i)
        val digit = if (i == 0 and width > 2 and b >= 128) b - 256 else b
        acc * 256 + digit
      })
      st' = { offset: st.offset + width, rest: st.rest.slice(width, available), ok: true, little: little, value: decoded }
    }
  }

  action shortBE = read(2, false)
  action intBE = read(4, false)
  action longBE = read(8, false)
  action longLE = read(8, true)
  action step = any { shortBE, intBE, longBE, longLE }

  val cursorInBounds = st.offset >= 0 and st.offset + st.rest.length() <= bytes.length()
  val suffixIntact = st.rest == bytes.slice(st.offset, st.offset + st.rest.length())
  val littleEndianLowByte = (st.ok and st.little) implies ((st.value % 256) + 256) % 256 == bytes.nth(st.offset - 8)
  val invariant = and { cursorInBounds, suffixIntact, littleEndianLowByte }

  run bigEndianTest = init.then(longBE).then(shortBE).then(intBE).expect(st.offset == 10 and not(st.ok))
  run littleEndianTest = prefix(8).then(longLE).expect(littleEndianLowByte).then(longBE).expect(st.offset == 8 and not(st.ok))
  run mixedTest = init.then(shortBE).then(longLE).expect(st.offset == 10 and st.ok and littleEndianLowByte)
  run exactTest = prefix(8).then(longBE).expect(st.offset == 8 and st.ok)
  run prefix0Test = prefix(0).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix1Test = prefix(1).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix2Test = prefix(2).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix3Test = prefix(3).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix4Test = prefix(4).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix5Test = prefix(5).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix6Test = prefix(6).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
  run prefix7Test = prefix(7).then(longBE).then(longLE).then(intBE).then(shortBE).expect(invariant)
}
