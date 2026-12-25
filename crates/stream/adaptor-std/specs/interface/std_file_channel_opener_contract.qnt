// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Each synchronous open includes the first IO and explicit close. No callbacks run.
module std_file_channel_opener {
  var contents: str
  var outcome: str

  action init = all { contents' = "missing", outcome' = "ready" }
  action readFile = all {
    contents' = contents,
    outcome' = if (contents == "missing") "NotFound" else contents,
  }
  action readDirectory = all { contents' = contents, outcome' = "IsDirectory" }
  action requireExisting = all {
    contents == "missing", contents' = contents, outcome' = "NotFound",
  }
  action createNew = all {
    contents' = if (contents == "missing") "abcd" else contents,
    outcome' = if (contents == "missing") "written" else "AlreadyExists",
  }
  action overwrite = all { contents' = "X", outcome' = "written" }
  action writeAtTwo = all {
    contents == "abcd", contents' = "abXd", outcome' = "written",
  }
  action appendAtOne = all {
    contents == "abXd", contents' = "abXdY", outcome' = "written",
  }
  action conflictingFlags = all { contents' = contents, outcome' = "InvalidArgument" }

  action step = any {
    readFile, readDirectory, requireExisting, createNew, overwrite,
    writeAtTwo, appendAtOne, conflictingFlags,
  }

  val readMatchesFile = outcome.in(Set("abcd", "X", "abXd", "abXdY")) implies outcome == contents
  val failureMatchesPath = and {
    outcome == "NotFound" implies contents == "missing",
    outcome == "AlreadyExists" implies contents != "missing",
  }
  val writesCreateFile = outcome == "written" implies contents != "missing"
  val invariant = and { readMatchesFile, failureMatchesPath, writesCreateFile }

  run readFailuresTest = init.then(readDirectory).expect(outcome == "IsDirectory")
    .then(readFile).expect(outcome == "NotFound")
  run exclusiveTest = init.then(requireExisting).then(createNew).then(createNew)
    .expect(outcome == "AlreadyExists" and contents == "abcd")
    .then(conflictingFlags).expect(outcome == "InvalidArgument" and contents == "abcd")
  run positionTest = init.then(createNew).then(writeAtTwo).then(appendAtOne)
    .then(readFile).expect(outcome == "abXdY")
    .then(overwrite).then(readFile).expect(outcome == "X")
  run createTest = init.then(conflictingFlags).then(overwrite).then(readFile).expect(outcome == "X")
}
