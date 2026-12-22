// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// FileChannelPort is synchronous. No callbacks or deferred completions intervene,
// and close must be observable before the channel is dropped.
module std_file_channel {
  var contents: str
  var position: int
  var closed: bool
  var outcome: str

  // A pipe has no seek position or backing file.
  action openFile = all {
    contents' = "abcd", position' = 0, closed' = false, outcome' = "opened",
  }
  action openPipe = all {
    contents' = "", position' = -1, closed' = false, outcome' = "opened",
  }
  action init = any { openFile, openPipe }

  action writePair = all {
    position == 0, not(closed),
    contents' = "XYcd", position' = 2, closed' = closed, outcome' = "ok",
  }
  action readTail = all {
    contents == "XYcd", not(closed),
    contents' = contents, position' = position, closed' = closed, outcome' = "d",
  }
  action readMiddle = all {
    contents == "XYcd", not(closed),
    contents' = contents, position' = position, closed' = closed, outcome' = "Yc",
  }
  action writeLast = all {
    contents == "XYcd",
    contents' = if (closed) contents else "XYZd",
    position' = if (closed) position else 3,
    closed' = closed, outcome' = if (closed) "closed" else "ok",
  }
  action force = all {
    contents' = contents, position' = position, closed' = closed,
    outcome' = if (closed) "closed" else if (position == -1) "syncError" else "ok",
  }
  action close = all {
    contents' = contents, position' = position, closed' = true, outcome' = "ok",
  }
  action step = any { writePair, readTail, readMiddle, writeLast, force, close }

  val invariant = and {
    position == -1 or position == 0 or position == 2 or position == 3,
    position == -1 implies contents == "",
    (position == -1 and not(closed)) implies outcome != "ok",
    position == 0 implies contents == "abcd",
    position == 2 implies contents == "XYcd",
    position == 3 implies contents == "XYZd",
    outcome == "syncError" implies (position == -1 and not(closed)),
    outcome == "closed" implies closed,
  }

  run overwriteTest = openFile.then(writePair).then(readTail).then(readMiddle)
    .then(writeLast).then(force).expect(outcome == "ok" and contents == "XYZd")
    .then(close).then(close).then(force).expect(outcome == "closed")
  run closeBeforeWriteTest = openFile.then(writePair).then(force).then(close)
    .then(writeLast).expect(outcome == "closed" and contents == "XYcd")
  run failedForceTest = openPipe.then(force).expect(outcome == "syncError" and not(closed))
    .then(close).then(force).expect(outcome == "closed")
}
