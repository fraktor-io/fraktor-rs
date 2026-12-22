// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Whether CI got slower than a fixed baseline, and the notice about it (#2269). There is no upstream
// counterpart: the source is the approved design of the issue.
//
// `judge` compares the 30 runs of the baseline with the 30 latest runs of one metric. `look`, `ack`,
// `close` and `rebaseline` are the events of the watch. The history variables below `event` record
// what happened without reading the watch, so the invariants do not restate the transition rules.
//
// Bounds: the pair counts sit on both sides of the rank test limit and the run totals on both sides
// of the 12-run limit. Counting pairs, medians and windows from CI records is outside this model.
module ci_speed {
  pure val windowSize = 30
  pure val minNewRuns = 12
  pure val pairs = windowSize * windowSize
  pure val never = -1

  pure val metrics = Set("mq", "pr")

  type Reading = {
    readable: bool,
    baseline: int,
    latest: int,
    slowerPairs: int,
    withinPairs: int,
    medianAtLimit: bool,
  }

  /// `streak` is "clear", "once" or "confirmed".
  type Track = {streak: str, countedAt: int}
  /// `stage` is "none", "pending" or "sent". `id` is the last number given out.
  type Notice = {stage: str, id: int, metrics: Set[str]}
  type Watch = {mq: Track, pr: Track, notice: Notice, baseline: int}

  /// What one delivery of a notice said.
  type Message = {id: int, metrics: Set[str]}

  type Runs = {mq: Set[int], pr: Set[int]}

  type Event =
    | Started
    | Looked({metric: str, total: int, reading: Reading})
    | Acked(Message)
    | Closed({id: int})
    | Rebaselined
    | Interrupted

  // ---- judge ----

  /// `doubled` is twice the pairs in an order plus the ties: the Mann-Whitney test of two full sides
  /// at z >= 2.33, without fractions.
  pure def ranksApart(doubled: int): bool = {
    val excess = doubled - pairs
    excess > 0 and 300 * excess * excess >= 543 * pairs * (2 * windowSize + 1)
  }

  pure def judge(reading: Reading): str =
    if (not(reading.readable)) "unreadable"
    else if (reading.baseline != windowSize or reading.latest != windowSize) "insufficient"
    else if (reading.medianAtLimit and ranksApart(reading.slowerPairs)) "slower"
    else if (ranksApart(reading.withinPairs)) "within"
    else "inconclusive"

  pure val slower: Reading = {
    readable: true, baseline: windowSize, latest: windowSize,
    slowerPairs: 1216, withinPairs: 1216, medianAtLimit: true,
  }
  pure val unreadable = slower.with("readable", false)
  pure val shortBaseline = slower.with("baseline", windowSize - 1)
  pure val shortLatest = slower.with("latest", windowSize - 1)
  pure val smallRise = slower.with("medianAtLimit", false)
  pure val weakRank = slower.with("slowerPairs", 1215)
  pure val inconclusive = weakRank.with("withinPairs", 1215)
  pure val readings = Set(slower, unreadable, shortBaseline, shortLatest, smallRise, weakRank, inconclusive)

  // ---- watch ----

  pure val newTrack: Track = {streak: "clear", countedAt: never}
  pure val newWatch: Watch = {
    mq: newTrack, pr: newTrack, notice: {stage: "none", id: 0, metrics: Set()}, baseline: 0,
  }

  pure def decisive(verdict: str): bool = verdict.in(Set("slower", "within", "inconclusive"))

  /// A look at the same records, or at fewer of them, is not a new observation.
  pure def isNew(track: Track, total: int): bool =
    track.countedAt == never or total - track.countedAt >= minNewRuns

  pure def nextStreak(streak: str, verdict: str): str =
    if (streak == "confirmed") "confirmed"
    else if (verdict != "slower") "clear"
    else if (streak == "once") "confirmed"
    else "once"

  pure def observe(track: Track, total: int, verdict: str): Track =
    if (decisive(verdict) and isNew(track, total))
      {streak: nextStreak(track.streak, verdict), countedAt: total}
    else track

  pure def reminder(notice: Notice): str = if (notice.stage == "pending") "resend" else "nothing"

  pure def report(notice: Notice, metric: str): {notice: Notice, effect: str} =
    if (notice.stage == "none")
      {notice: {stage: "pending", id: notice.id + 1, metrics: Set(metric)}, effect: "open"}
    else if (metric.in(notice.metrics)) {notice: notice, effect: reminder(notice)}
    else {
      notice: {stage: "pending", id: notice.id, metrics: notice.metrics.union(Set(metric))},
      effect: "append",
    }

  pure def lookAt(prior: Watch, metric: str, total: int, seen: str): {watch: Watch, effect: str} = {
    val before = if (metric == "mq") prior.mq else prior.pr
    val after = observe(before, total, seen)
    val confirmed = before.streak != "confirmed" and after.streak == "confirmed"
    val reported =
      if (confirmed) report(prior.notice, metric)
      else {notice: prior.notice, effect: reminder(prior.notice)}
    val looked =
      if (metric == "mq") prior.with("mq", after) else prior.with("pr", after)
    {watch: looked.with("notice", reported.notice), effect: reported.effect}
  }

  pure def isOpen(notice: Notice, id: int): bool = notice.stage != "none" and notice.id == id

  /// Only a delivery of what the notice says now counts. One from before a metric was added leaves the
  /// notice pending, so the next look sends it again.
  pure def ackNotice(prior: Watch, sent: Message): Watch =
    if (prior.notice.stage == "pending" and prior.notice.id == sent.id and prior.notice.metrics == sent.metrics)
      prior.with("notice", prior.notice.with("stage", "sent"))
    else prior

  /// `countedAt` stays, so the records judged before do not start a new streak.
  pure def startOver(prior: Watch): Watch =
    prior.with("mq", prior.mq.with("streak", "clear")).with("pr", prior.pr.with("streak", "clear"))

  pure def closeNotice(prior: Watch, id: int): Watch =
    if (isOpen(prior.notice, id))
      startOver(prior).with("notice", {stage: "none", id: id, metrics: Set()})
    else prior

  pure def replaceBaseline(prior: Watch): Watch =
    startOver(prior).with("baseline", prior.baseline + 1)

  var watch: Watch
  /// What to send after the last event: "nothing", "open", "append" or "resend".
  var effect: str
  var verdict: str
  var event: Event

  // ---- history ----

  var totals: {mq: int, pr: int}
  /// Totals at which a metric was judged "slower", or anything else decisive, since the last time a
  /// person closed the notice or replaced the baseline. `otherAt` leaves out a total below an earlier
  /// one, so that comparing two totals also orders them in time.
  var slowAt: Runs
  var otherAt: Runs
  /// Notices sent and not closed.
  var openIds: Set[int]
  /// Everything ever sent, and the metrics of open notices that no acknowledged message carried yet.
  var messages: Set[Message]
  var unsent: Set[{id: int, metric: str}]
  /// The last notice each metric was sent in, and whether one was ever sent twice in one notice.
  var sentIn: {mq: int, pr: int}
  var repeated: bool
  var replacements: int

  pure val noRuns: Runs = {mq: Set(), pr: Set()}

  pure def runsOf(runs: Runs, metric: str): Set[int] = if (metric == "mq") runs.mq else runs.pr

  pure def addRun(runs: Runs, metric: str, total: int): Runs =
    if (metric == "mq") runs.with("mq", runs.mq.union(Set(total)))
    else runs.with("pr", runs.pr.union(Set(total)))

  action init = all {
    watch' = newWatch,
    effect' = "nothing",
    verdict' = "none",
    event' = Started,
    totals' = {mq: 0, pr: 0},
    slowAt' = noRuns,
    otherAt' = noRuns,
    openIds' = Set(),
    messages' = Set(),
    unsent' = Set(),
    sentIn' = {mq: 0, pr: 0},
    repeated' = false,
    replacements' = 0,
  }

  /// `added` new runs arrive and the metric is judged. 0 looks at the same records again, and a
  /// negative number is a cache that was rebuilt with fewer runs.
  action look(metric: str, added: int, reading: Reading): bool = {
    val total = (if (metric == "mq") totals.mq else totals.pr) + added
    val seen = judge(reading)
    val result = lookAt(watch, metric, total, seen)
    val id = result.watch.notice.id
    val newest = runsOf(slowAt, metric).union(runsOf(otherAt, metric)).forall(earlier => earlier <= total)
    val sends = result.effect.in(Set("open", "append"))
    all {
      total >= 0,
      watch' = result.watch,
      effect' = result.effect,
      verdict' = seen,
      event' = Looked({metric: metric, total: total, reading: reading}),
      totals' = if (metric == "mq") totals.with("mq", total) else totals.with("pr", total),
      slowAt' = if (seen == "slower") addRun(slowAt, metric, total) else slowAt,
      otherAt' =
        if (seen.in(Set("within", "inconclusive")) and newest) addRun(otherAt, metric, total)
        else otherAt,
      openIds' = if (result.effect == "open") openIds.union(Set(id)) else openIds,
      messages' =
        if (sends) messages.union(Set({id: id, metrics: result.watch.notice.metrics})) else messages,
      unsent' = if (sends) unsent.union(Set({id: id, metric: metric})) else unsent,
      sentIn' =
        if (not(sends)) sentIn
        else if (metric == "mq") sentIn.with("mq", id)
        else sentIn.with("pr", id),
      repeated' = (repeated or (sends and id == (if (metric == "mq") sentIn.mq else sentIn.pr))),
      replacements' = replacements,
    }
  }

  /// A message that was never sent delivers nothing.
  action ack(sent: Message): bool = all {
    watch' = ackNotice(watch, sent),
    effect' = "nothing",
    verdict' = "none",
    event' = Acked(sent),
    messages' = messages,
    unsent' =
      if (sent.in(messages)) unsent.filter(part => part.id != sent.id or not(part.metric.in(sent.metrics)))
      else unsent,
    totals' = totals,
    slowAt' = slowAt,
    otherAt' = otherAt,
    openIds' = openIds,
    sentIn' = sentIn,
    repeated' = repeated,
    replacements' = replacements,
  }

  action close(id: int): bool = all {
    watch' = closeNotice(watch, id),
    effect' = "nothing",
    verdict' = "none",
    event' = Closed({id: id}),
    totals' = totals,
    slowAt' = if (id.in(openIds)) noRuns else slowAt,
    otherAt' = if (id.in(openIds)) noRuns else otherAt,
    openIds' = openIds.exclude(Set(id)),
    messages' = messages,
    unsent' = unsent.filter(part => part.id != id),
    sentIn' = sentIn,
    repeated' = repeated,
    replacements' = replacements,
  }

  action rebaseline = all {
    watch' = replaceBaseline(watch),
    effect' = "nothing",
    verdict' = "none",
    event' = Rebaselined,
    totals' = totals,
    slowAt' = noRuns,
    otherAt' = noRuns,
    openIds' = openIds,
    messages' = messages,
    unsent' = unsent,
    sentIn' = sentIn,
    repeated' = repeated,
    replacements' = replacements + 1,
  }

  /// The command stops after sending and before the acknowledgement, and starts again.
  action interrupt = all {
    watch' = watch,
    effect' = "nothing",
    verdict' = "none",
    event' = Interrupted,
    totals' = totals,
    slowAt' = slowAt,
    otherAt' = otherAt,
    openIds' = openIds,
    messages' = messages,
    unsent' = unsent,
    sentIn' = sentIn,
    repeated' = repeated,
    replacements' = replacements,
  }

  /// The metric is judged with 0 to 12 new runs, or with one run less than before.
  action lookAny(reading: Reading): bool = {
    nondet metric = metrics.oneOf()
    nondet added = Set(-1, 0, 11, 12).oneOf()
    look(metric, added, reading)
  }

  /// One reading for each way a verdict changes a streak. Each stands in its own branch, so that the
  /// model checker folds the products of the rank test. `judgeTest` covers every reading.
  action step = any {
    lookAny(slower),
    lookAny(inconclusive),
    lookAny(unreadable),
    {
      nondet sent = messages.oneOf()
      ack(sent)
    },
    {
      nondet age = Set(0, 1).oneOf()
      all { watch.notice.id >= age, close(watch.notice.id - age) }
    },
    rebaseline,
    interrupt,
  }

  /// `step` with every reading, more slowdowns, and acknowledgements of messages never sent, for random
  /// traces: they often reach a second notice this way.
  action slowStep = any {
    step,
    {
      nondet reading = readings.oneOf()
      lookAny(reading)
    },
    {
      nondet metric = metrics.oneOf()
      look(metric, 12, slower)
    },
    {
      nondet age = Set(0, 1).oneOf()
      nondet listed = Set(Set("mq"), Set("pr"), metrics).oneOf()
      ack({id: watch.notice.id + age, metrics: listed})
    },
  }

  // ---- invariants ----

  val oneOpenNotice = openIds.size() <= 1

  /// The baseline changes only when a person replaces it.
  val onlyPeopleReplaceTheBaseline = watch.baseline == replacements

  /// A notice counts as sent only when every metric in it was delivered. Until then, or until it is
  /// closed, it stays and every look sends it again.
  val unsentNoticeStays = and {
    (watch.notice.stage == "pending") == (unsent != Set()),
    unsent.forall(part => part.id == watch.notice.id and part.metric.in(watch.notice.metrics)),
    openIds == (if (watch.notice.stage == "none") Set() else Set(watch.notice.id)),
    (verdict != "none" and unsent != Set()) implies effect != "nothing",
  }

  /// A metric is sent only after two "slower" verdicts at least 12 runs apart, with no other decisive
  /// verdict 12 or more runs after the first. The history starts over when a person closes the
  /// notice, so a notice after that rests on two later verdicts.
  val sentAfterTwoVerdicts = match event {
    | Looked(judged) => effect.in(Set("open", "append")) implies and {
        verdict == "slower",
        runsOf(slowAt, judged.metric).exists(first => and {
          judged.total - first >= minNewRuns,
          not(runsOf(otherAt, judged.metric).exists(other =>
            other - first >= minNewRuns and other < judged.total)),
        }),
      }
    | _ => true
  }

  /// A streak of one does not outlive a later counted verdict other than "slower".
  val otherVerdictEndsTheStreak = metrics.forall(metric => {
    val track = if (metric == "mq") watch.mq else watch.pr
    track.streak == "once" implies and {
      track.countedAt.in(runsOf(slowAt, metric)),
      not(runsOf(otherAt, metric).exists(other => other - track.countedAt >= minNewRuns)),
    }
  })

  val eachMetricReportedOnce = not(repeated)

  val safe = and {
    oneOpenNotice,
    onlyPeopleReplaceTheBaseline,
    unsentNoticeStays,
    sentAfterTwoVerdicts,
    otherVerdictEndsTheStreak,
    eachMetricReportedOnce,
  }

  // ---- runs ----

  run judgeTest = init
    .then(look("pr", 30, unreadable)).expect(verdict == "unreadable")
    .then(look("pr", 0, shortBaseline)).expect(verdict == "insufficient")
    .then(look("pr", 0, shortLatest)).expect(verdict == "insufficient")
    .then(look("pr", 0, weakRank)).expect(verdict == "within")
    .then(look("pr", 0, inconclusive)).expect(verdict == "inconclusive")
    .then(look("pr", 0, smallRise)).expect(verdict == "within")
    .then(look("pr", 0, slower)).expect(verdict == "slower")

  /// One slowdown from the first verdict to a second notice after the first was closed.
  run lifecycleTest = init
    .then(look("pr", 30, slower)).expect(watch.pr == {streak: "once", countedAt: 30})
    .then(look("pr", 0, slower)).expect(watch.pr == {streak: "once", countedAt: 30})
    .then(look("pr", 11, slower)).expect(watch.pr == {streak: "once", countedAt: 30})
    .then(look("pr", 1, unreadable)).expect(watch.pr == {streak: "once", countedAt: 30})
    .then(look("pr", 0, slower)).expect(effect == "open" and watch.pr == {streak: "confirmed", countedAt: 42})
    .then(interrupt).expect(watch.notice == {stage: "pending", id: 1, metrics: Set("pr")})
    .then(look("pr", 0, slower)).expect(effect == "resend")
    .then(look("mq", 30, slower)).expect(effect == "resend")
    .then(look("mq", 12, slower)).expect(effect == "append" and watch.notice.metrics == metrics)
    .then(ack({id: 1, metrics: metrics})).expect(watch.notice.stage == "sent")
    .then(look("pr", 12, slower)).expect(effect == "nothing" and watch.pr == {streak: "confirmed", countedAt: 54})
    .then(look("pr", 12, inconclusive)).expect(watch.pr == {streak: "confirmed", countedAt: 66})
    .then(close(1)).expect(watch.baseline == 0 and watch.pr == {streak: "clear", countedAt: 66})
    .then(look("pr", 0, slower)).expect(watch.pr.streak == "clear")
    .then(look("pr", 30, slower)).expect(watch.pr.streak == "once")
    .then(look("pr", 12, slower)).expect(effect == "open" and watch.notice.id == 2)

  /// Any other counted verdict between two "slower" ones starts the count over.
  run brokenStreakTest = init
    .then(look("pr", 30, slower)).expect(watch.pr == {streak: "once", countedAt: 30})
    .then(look("pr", 12, inconclusive)).expect(watch.pr == {streak: "clear", countedAt: 42})
    .then(look("pr", 12, slower)).expect(watch.pr == {streak: "once", countedAt: 54})
    .then(look("pr", 12, weakRank)).expect(watch.pr == {streak: "clear", countedAt: 66})
    .then(look("pr", 12, slower)).expect(effect == "nothing" and watch.notice.stage == "none")

  /// A metric confirmed again after the baseline was replaced is already in the open notice.
  run rebaselineTest = init
    .then(look("pr", 30, slower))
    .then(look("pr", 12, slower)).expect(effect == "open")
    .then(ack({id: 1, metrics: Set("pr")}))
    .then(rebaseline).expect(watch.baseline == 1 and watch.pr.streak == "clear" and watch.notice.stage == "sent")
    .then(look("pr", 30, slower))
    .then(look("pr", 12, slower)).expect(effect == "nothing" and watch.pr.streak == "confirmed")

  /// The acknowledgement of the first message arrives after a metric was added to the notice.
  run staleAckTest = init
    .then(look("pr", 30, slower))
    .then(look("pr", 12, slower)).expect(effect == "open")
    .then(look("mq", 30, slower)).expect(effect == "resend")
    .then(look("mq", 12, slower)).expect(effect == "append")
    .then(ack({id: 1, metrics: Set("pr")})).expect(watch.notice == {stage: "pending", id: 1, metrics: metrics})
    .then(look("mq", 0, slower)).expect(effect == "resend")
    .then(ack({id: 1, metrics: metrics})).expect(watch.notice.stage == "sent")
    .then(look("mq", 0, slower)).expect(effect == "nothing")
}
