// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_tcp_magic_settings {
  // ArterySettings.scala:122-143. `tcp-magic` is a non-empty list (:124). Each entry must
  // produce at least 4 UTF-8 bytes (:130-131, :139-140) and is truncated to its first 4
  // (:132, :141); the outbound magic is the first entry (:127-128), and the accepted magics
  // drop duplicates after truncation, keeping the first occurrence (:142).
  // A setting is one of a few literals whose UTF-8 byte length and first 4 bytes are tabled
  // below; "ÄÖ" is 2 characters but 4 bytes.
  type Outcome = Pending | Accepted(List[str]) | EmptyRejected | TooShort(str)
  var settings: List[str]
  var outcome: Outcome

  pure val SETTINGS = Set("PEKK", "AKKA", "PEKKO", "AKKAX", "ÄÖ", "PEK", "")
  pure def byteLength(s: str): int =
    if (s == "PEKKO" or s == "AKKAX") 5 else if (s == "PEK") 3 else if (s == "") 0 else 4
  pure def magicOf(s: str): str =
    if (s == "PEKKO") "PEKK" else if (s == "AKKAX") "AKKA" else s

  pure def keepFirst(kept: List[str], magic: str): List[str] =
    if (kept.indices().exists(i => kept[i] == magic)) kept else kept.append(magic)
  pure def firstShortIndex(values: List[str]): int =
    values.foldl((0, -1), (acc, s) => {
      val found = if (acc._2 < 0 and byteLength(s) < 4) acc._1 else acc._2
      (acc._1 + 1, found)
    })._2
  // Swaps the last two entries of a list of three or more.
  pure def swapLastTwo(kept: List[str]): List[str] =
    if (kept.length() < 3) kept
    else kept.slice(0, kept.length() - 2).append(kept[kept.length() - 1]).append(kept[kept.length() - 2])
  // `dedupe`, `checkLength` and `keepOrder` are true for the upstream decision; each bug run turns
  // one off.
  pure def decideWith(values: List[str], dedupe: bool, checkLength: bool, keepOrder: bool): Outcome =
    if (values.length() == 0) EmptyRejected
    else if (checkLength and firstShortIndex(values) >= 0) TooShort(values[firstShortIndex(values)])
    else {
      val kept = values.foldl(List(), (kept, s) => if (dedupe) keepFirst(kept, magicOf(s)) else kept.append(magicOf(s)))
      Accepted(if (keepOrder) kept else swapLastTwo(kept))
    }

  action init = all { settings' = List(), outcome' = Pending }
  action add(s: str): bool = all { outcome == Pending, settings' = settings.append(s), outcome' = outcome }
  action buildWith(dedupe: bool, checkLength: bool, keepOrder: bool): bool =
    all { outcome == Pending, settings' = settings, outcome' = decideWith(settings, dedupe, checkLength, keepOrder) }
  action build = buildWith(true, true, true)

  action step = {
    nondet s = SETTINGS.oneOf()
    any { init, add(s), build }
  }

  // The accepted list is non-empty, starts with the first setting's magic, and holds each
  // setting's magic exactly once, in the order of first occurrence.
  val acceptedStartsWithFirstSetting = match outcome {
    | Accepted(magics) => magics.length() > 0 and settings.length() > 0 and magics[0] == magicOf(settings[0])
    | _ => true
  }
  val acceptedIsDistinct = match outcome {
    | Accepted(magics) => magics.indices().forall(i => magics.indices().forall(j => i < j implies magics[i] != magics[j]))
    | _ => true
  }
  // The index of the first setting whose magic is `m`, or -1.
  pure def firstIndexOf(values: List[str], m: str): int =
    values.foldl((0, -1), (acc, s) => {
      val found = if (acc._2 < 0 and magicOf(s) == m) acc._1 else acc._2
      (acc._1 + 1, found)
    })._2
  // Consecutive accepted magics first occur in increasing setting order (so all of them do).
  val acceptedInFirstOccurrenceOrder = match outcome {
    | Accepted(magics) => magics.indices().forall(i => i + 1 < magics.length() implies
      firstIndexOf(settings, magics[i]) < firstIndexOf(settings, magics[i + 1]))
    | _ => true
  }
  val acceptedCoversSettings = match outcome {
    | Accepted(magics) =>
      settings.indices().forall(i => magics.indices().exists(j => magics[j] == magicOf(settings[i])))
        and magics.indices().forall(j => settings.indices().exists(i => magicOf(settings[i]) == magics[j]))
    | _ => true
  }
  val acceptedSettingsAreLongEnough = match outcome {
    | Accepted(_) => settings.indices().forall(i => byteLength(settings[i]) >= 4)
    | _ => true
  }
  val rejectionNamesTheFirstShortSetting = match outcome {
    | EmptyRejected => settings.length() == 0
    | TooShort(s) =>
      settings.indices().exists(i => settings[i] == s and byteLength(s) < 4
        and settings.indices().forall(j => j < i implies byteLength(settings[j]) >= 4))
    | _ => true
  }
  val invariant = and {
    acceptedStartsWithFirstSetting,
    acceptedIsDistinct,
    acceptedInFirstOccurrenceOrder,
    acceptedCoversSettings,
    acceptedSettingsAreLongEnough,
    rejectionNamesTheFirstShortSetting,
  }

  run configurationOrderAndDuplicatesTest =
    init.then(add("AKKA")).then(add("PEKK")).then(build)
      .expect(outcome == Accepted(List("AKKA", "PEKK")))
      .then(init).then(add("PEKK")).then(add("AKKA")).then(add("PEKK")).then(build)
      .expect(outcome == Accepted(List("PEKK", "AKKA")))

  run truncationBeforeDeduplicationTest =
    init.then(add("PEKKO")).then(build)
      .expect(outcome == Accepted(List("PEKK")))
      .then(init).then(add("PEKKO")).then(add("PEKK")).then(add("ÄÖ")).then(build)
      .expect(outcome == Accepted(List("PEKK", "ÄÖ")))

  run rejectionTest =
    init.then(build)
      .expect(outcome == EmptyRejected)
      .then(init).then(add("PEKK")).then(add("PEK")).then(add("")).then(build)
      .expect(outcome == TooShort("PEK"))

  run bugKeepDuplicatesTest =
    init.then(add("PEKK")).then(add("AKKA")).then(add("PEKK")).then(buildWith(false, true, true))
      .expect(not(acceptedIsDistinct))

  run bugAcceptShortTest =
    init.then(add("PEKK")).then(add("PEK")).then(buildWith(true, false, true))
      .expect(not(acceptedSettingsAreLongEnough))

  run threeDistinctValuesTest =
    init.then(add("AKKAX")).then(add("ÄÖ")).then(add("PEKK")).then(add("AKKA")).then(build)
      .expect(outcome == Accepted(List("AKKA", "ÄÖ", "PEKK")))

  run bugSwapOrderTest =
    init.then(add("AKKAX")).then(add("ÄÖ")).then(add("PEKK")).then(buildWith(true, true, false))
      .expect(not(acceptedInFirstOccurrenceOrder))
}
