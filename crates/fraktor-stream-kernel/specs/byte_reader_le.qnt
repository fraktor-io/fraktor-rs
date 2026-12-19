// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 ByteStringParser.ByteReader. An empty result means NeedMoreData after a read.
module byte_reader_le {
  pure val input = [255, 52, 254, 120, 86, 52, 128]
  var offset: int
  var unread: List[int]
  var result: List[int]

  action init = all { offset' = 0, unread' = input, result' = [] }

  pure def decode(bytes: List[int], width: int): int = {
    val byte = bytes[0]
    if (width == 1) byte else {
      val short = byte + 256 * bytes[1]
      if (width == 2) short else {
        val high = if (bytes[3] >= 128) bytes[3] - 256 else bytes[3]
        short + 65536 * bytes[2] + 16777216 * high
      }
    }
  }

  action read(width: int): bool =
    if (unread.length() < width)
      all { offset' = offset, unread' = unread, result' = [] }
    else all {
      result' = [decode(unread, width)],
      offset' = offset + width,
      unread' = unread.slice(width, unread.length())
    }

  action readByte = read(1)
  action readShortLe = read(2)
  action readIntLe = read(4)
  action step = any { readByte, readShortLe, readIntLe }

  val cursorMatchesSuffix = unread == input.slice(offset, input.length())
  val invariant = cursorMatchesSuffix and result.length() <= 1

  run signedTrailerTest = init
    .then(readByte).expect(result == [255])
    .then(readShortLe).expect(result == [65076])
    .then(readIntLe).expect(result == [-2144053640])
    .then(readByte).expect(result == [] and offset == 7 and invariant)

  run partialReadsTest = init
    .then(readIntLe).expect(result == [2029925631])
    .then(readIntLe).expect(result == [] and offset == 4)
    .then(readByte).then(readIntLe).expect(result == [] and offset == 5)
    .then(readByte).then(readIntLe).expect(result == [] and offset == 6)
    .then(readShortLe).expect(result == [] and offset == 6)
    .then(readByte).expect(result == [128])
    .then(readShortLe).then(readIntLe).expect(result == [] and offset == 7 and invariant)

  run exactShortTest = init.then(readIntLe).then(readByte)
    .then(readShortLe).expect(result == [32820] and offset == 7 and invariant)

  action bugReadIntLe = all {
    unread.length() < 4,
    offset' = offset + 1,
    unread' = unread,
    result' = []
  }

  run bugAdvanceOnShortInputTest = init.then(readIntLe)
    .then(bugReadIntLe).expect(not(cursorMatchesSuffix) and not(invariant))
}
