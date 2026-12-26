// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Adaptive hit sampling and compression table settings for Artery (#451).
//
// Pekko v2.0.0 sources:
// - Codecs.scala:396-400,421,491,580-595 -> adaptive sampling mask and hit gating
// - Codecs.scala:407-419                 -> sampling, actor-ref and manifest timer arming (`startInbound`)
// - Codecs.scala:578-603                 -> the three timers fire in the decoder alone
// - ArteryTcpTransport.scala:407-431     -> one decoder behind a MergeHub serves all inbound
//                                           connections, so all peers share the count and the mask
//                                           (`receiveFromOtherPeer`); no outbound stream reaches it
//                                           (`stopLane`)
// - Codecs.scala:488-503                 -> hits go to the tables of the peer that sent the message
// - ArteryTcpTransport.scala:497         -> the inbound kill switch ends the decoder (`stopInbound`)
// - ArteryTransport.scala:308            -> tables outlive the inbound streams (`startInbound`)
// - InboundCompressions.scala:523-541    -> a new table needs a running lane (`laneRunning`)
// - ArterySettings.scala:304-341         -> actor-refs.max, manifests.max (including off/0),
//                                           and advertisement intervals
//
// Action-to-production mapping:
// - `init` / `initDisabled` / `initManifestsOnly` -> `ArteryAssociation::with_compression_settings`
// - `receiveFrame`   -> user frame through `InboundConnection::receive` (ordinary stream)
// - `receiveFromOtherPeer` -> the same for a second `ArteryAssociation` with the same `InboundSampling`
// - `advanceSlow`    -> `FakeClock::advance(1_000_000_000)` + `InboundSampling::on_timer(TimerKey::SamplingTick)`
// - `advanceRate64`  -> `FakeClock::advance(1_000_000)` + `InboundSampling::on_timer(TimerKey::SamplingTick)`
// - `advanceRate128` -> `FakeClock::advance(100_000)` + `InboundSampling::on_timer(TimerKey::SamplingTick)`
// - `advanceRate256` -> `FakeClock::advance(10_000)` + `InboundSampling::on_timer(TimerKey::SamplingTick)`
// - `fireActorRefs`  -> `ArteryAssociation::on_timer(TimerKey::AdvertiseActorRefs)` + `take_advertisement`
// - `fireManifests`  -> `ArteryAssociation::on_timer(TimerKey::AdvertiseManifests)` + `take_advertisement`
// - `stopLane`       -> `ArteryAssociation::cancel`
// - `startLane`      -> `ArteryAssociation::restart_lane`
// - `stopInbound`    -> `InboundSampling::stop` + `ArteryAssociation::stop_inbound`
// - `startInbound`   -> `InboundSampling::restart` + `ArteryAssociation::restart_inbound`
//
// A tick of a stopped decoder stands for one that was under way when it stopped; it only passes time.
module remote_compression_sampling {
  pure val NANOS_PER_SECOND = 1000000000
  pure val THRESHOLD_64 = 1000
  pure val THRESHOLD_128 = 10000
  pure val THRESHOLD_256 = 100000
  pure val MASK_NONE = 0
  pure val MASK_64 = 63
  pure val MASK_128 = 127
  pure val MASK_256 = 255

  // Rule broken by this walk, or "none".
  var mutant: str
  var actorRefsEnabled: bool
  var manifestsEnabled: bool
  var messageCount: int
  var heavyHitterMask: int
  var tickTimestampNanos: int
  var tickMessageCount: int
  var nowNanos: int
  // The outbound lane and the inbound streams run independently of each other.
  var laneRunning: bool
  var inboundRunning: bool
  var samplingTimerArmed: bool
  var actorRefTimerArmed: bool
  var manifestTimerArmed: bool
  var actorRefsUsed: bool
  var manifestsUsed: bool
  var advertisedActorRef: bool
  var advertisedManifest: bool

  pure def maskForRate(rate: int, broken: str): int =
    if (broken == "neverSamples") MASK_NONE
    else if (rate < THRESHOLD_64) MASK_NONE
    else if (rate < THRESHOLD_128) MASK_64
    else if (rate < THRESHOLD_256)
      if (broken == "wrongThreshold") MASK_64 else MASK_128
    else MASK_256

  pure def isSampled(count: int, mask: int): bool =
    if (mask == MASK_NONE) true
    else (count % (mask + 1)) == 0

  action streamsUnchanged = all {
    laneRunning' = laneRunning,
    inboundRunning' = inboundRunning,
    samplingTimerArmed' = samplingTimerArmed,
    actorRefTimerArmed' = actorRefTimerArmed,
    manifestTimerArmed' = manifestTimerArmed,
  }

  action initConfig(broken: str, refsOn: bool, manifestsOn: bool): bool = all {
    mutant' = broken,
    actorRefsEnabled' = refsOn,
    manifestsEnabled' = manifestsOn,
    messageCount' = 0,
    heavyHitterMask' = MASK_NONE,
    tickTimestampNanos' = 0,
    tickMessageCount' = 0,
    nowNanos' = 0,
    laneRunning' = true,
    inboundRunning' = true,
    samplingTimerArmed' = true,
    actorRefTimerArmed' = (refsOn or broken == "armsDisabledTimers"),
    manifestTimerArmed' = (manifestsOn or broken == "armsDisabledTimers"),
    actorRefsUsed' = false,
    manifestsUsed' = false,
    advertisedActorRef' = false,
    advertisedManifest' = false,
  }

  action init = initConfig("none", true, true)
  action initDisabled = initConfig("none", false, false)
  action initManifestsOnly = initConfig("none", false, true)
  action initNeverSamples = initConfig("neverSamples", true, true)
  action initWrongThreshold = initConfig("wrongThreshold", true, true)
  action initRecordsWhenDisabled = initConfig("recordsWhenDisabled", false, false)
  action initArmsDisabledTimers = initConfig("armsDisabledTimers", false, false)
  action initLaneStopsInboundTimers = initConfig("laneStopsInboundTimers", true, true)
  action initInboundKeepsTimers = initConfig("inboundKeepsTimers", true, true)
  action initSamplesPerPeer = initConfig("samplesPerPeer", true, true)

  action receiveFrame = all {
    inboundRunning,
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    nowNanos' = nowNanos,
    tickTimestampNanos' = tickTimestampNanos,
    tickMessageCount' = tickMessageCount,
    heavyHitterMask' = heavyHitterMask,
    streamsUnchanged,
    val nextCount = messageCount + 1
    val anyEnabled = actorRefsEnabled or manifestsEnabled
    val sampled = (anyEnabled or mutant == "recordsWhenDisabled") and isSampled(nextCount, heavyHitterMask)
    all {
      messageCount' = nextCount,
      actorRefsUsed' = (actorRefsUsed or (sampled and (actorRefsEnabled or mutant == "recordsWhenDisabled"))),
      manifestsUsed' = (manifestsUsed or (sampled and (manifestsEnabled or mutant == "recordsWhenDisabled"))),
      advertisedActorRef' = false,
      advertisedManifest' = false,
    },
  }

  // Another peer counts in the same window; its hits leave the tables of the first peer alone.
  action receiveFromOtherPeer = all {
    inboundRunning,
    countsUnchanged,
    streamsUnchanged,
    messageCount' = if (mutant == "samplesPerPeer") messageCount else messageCount + 1,
    heavyHitterMask' = heavyHitterMask,
    tickTimestampNanos' = tickTimestampNanos,
    tickMessageCount' = tickMessageCount,
  }

  action samplingTick(advanceNanos: int): bool = all {
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    messageCount' = messageCount,
    streamsUnchanged,
    actorRefsUsed' = actorRefsUsed,
    manifestsUsed' = manifestsUsed,
    advertisedActorRef' = false,
    advertisedManifest' = false,
    val nextNow = nowNanos + advanceNanos
    val elapsed = if (nextNow > tickTimestampNanos) nextNow - tickTimestampNanos else 1
    val delta = messageCount - tickMessageCount
    val rate = (delta * NANOS_PER_SECOND) / elapsed
    all {
      nowNanos' = nextNow,
      tickTimestampNanos' = if (inboundRunning) nextNow else tickTimestampNanos,
      tickMessageCount' = if (inboundRunning) messageCount else tickMessageCount,
      heavyHitterMask' = if (inboundRunning) maskForRate(rate, mutant) else heavyHitterMask,
    },
  }

  action advanceSlow = samplingTick(NANOS_PER_SECOND)
  action advanceRate64 = samplingTick(1000000)
  action advanceRate128 = samplingTick(100000)
  action advanceRate256 = samplingTick(10000)

  action fireActorRefs = all {
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    messageCount' = messageCount,
    heavyHitterMask' = heavyHitterMask,
    tickTimestampNanos' = tickTimestampNanos,
    tickMessageCount' = tickMessageCount,
    nowNanos' = nowNanos,
    streamsUnchanged,
    manifestsUsed' = manifestsUsed,
    val sends = inboundRunning and laneRunning and (actorRefsEnabled or mutant == "recordsWhenDisabled") and actorRefsUsed
    all {
      actorRefsUsed' = if (sends) false else actorRefsUsed,
      advertisedActorRef' = sends,
      advertisedManifest' = false,
    },
  }

  action fireManifests = all {
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    messageCount' = messageCount,
    heavyHitterMask' = heavyHitterMask,
    tickTimestampNanos' = tickTimestampNanos,
    tickMessageCount' = tickMessageCount,
    nowNanos' = nowNanos,
    streamsUnchanged,
    actorRefsUsed' = actorRefsUsed,
    val sends = inboundRunning and laneRunning and (manifestsEnabled or mutant == "recordsWhenDisabled") and manifestsUsed
    all {
      manifestsUsed' = if (sends) false else manifestsUsed,
      advertisedActorRef' = false,
      advertisedManifest' = sends,
    },
  }

  // What neither side's end nor restart touches.
  action countsUnchanged = all {
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    nowNanos' = nowNanos,
    actorRefsUsed' = actorRefsUsed,
    manifestsUsed' = manifestsUsed,
    advertisedActorRef' = false,
    advertisedManifest' = false,
  }

  action samplerUnchanged = all {
    messageCount' = messageCount,
    heavyHitterMask' = heavyHitterMask,
    tickTimestampNanos' = tickTimestampNanos,
    tickMessageCount' = tickMessageCount,
  }

  action stopLane = all {
    laneRunning,
    countsUnchanged,
    samplerUnchanged,
    laneRunning' = false,
    inboundRunning' = inboundRunning,
    val keeps = mutant != "laneStopsInboundTimers"
    all {
      samplingTimerArmed' = (samplingTimerArmed and keeps),
      actorRefTimerArmed' = (actorRefTimerArmed and keeps),
      manifestTimerArmed' = (manifestTimerArmed and keeps),
    },
  }

  action startLane = all {
    not(laneRunning),
    countsUnchanged,
    samplerUnchanged,
    laneRunning' = true,
    inboundRunning' = inboundRunning,
    samplingTimerArmed' = samplingTimerArmed,
    actorRefTimerArmed' = actorRefTimerArmed,
    manifestTimerArmed' = manifestTimerArmed,
  }

  action stopInbound = all {
    inboundRunning,
    countsUnchanged,
    samplerUnchanged,
    laneRunning' = laneRunning,
    inboundRunning' = false,
    val leaks = mutant == "inboundKeepsTimers"
    all {
      samplingTimerArmed' = (samplingTimerArmed and leaks),
      actorRefTimerArmed' = (actorRefTimerArmed and leaks),
      manifestTimerArmed' = (manifestTimerArmed and leaks),
    },
  }

  // A new decoder counts from zero and arms its timers; what the peer used stays.
  action startInbound = all {
    not(inboundRunning),
    countsUnchanged,
    messageCount' = 0,
    heavyHitterMask' = MASK_NONE,
    tickTimestampNanos' = nowNanos,
    tickMessageCount' = 0,
    laneRunning' = laneRunning,
    inboundRunning' = true,
    samplingTimerArmed' = true,
    actorRefTimerArmed' = actorRefsEnabled,
    manifestTimerArmed' = manifestsEnabled,
  }

  // One alternative of `step`, so that random walks still reach the sampling thresholds.
  action streamStep = any {
    stopLane,
    startLane,
    stopInbound,
    startInbound,
  }

  action step = any {
    receiveFrame,
    receiveFromOtherPeer,
    advanceSlow,
    advanceRate64,
    advanceRate128,
    advanceRate256,
    fireActorRefs,
    fireManifests,
    streamStep,
  }

  val validMask = Set(MASK_NONE, MASK_64, MASK_128, MASK_256).contains(heavyHitterMask)
  val disabledNeverAdvertises =
    (actorRefsEnabled or not(advertisedActorRef)) and
    (manifestsEnabled or not(advertisedManifest))
  // The lane is absent here on purpose: its end leaves the timers of the decoder alone.
  val timersMatchSettings = and {
    samplingTimerArmed == inboundRunning,
    actorRefTimerArmed == (inboundRunning and actorRefsEnabled),
    manifestTimerArmed == (inboundRunning and manifestsEnabled),
  }
  val invariant = and { validMask, disabledNeverAdvertises, timersMatchSettings }

  run rateThresholdsTest = init
    .then(receiveFrame)
    .then(advanceRate64).expect(heavyHitterMask == MASK_64)
    .then(receiveFrame)
    .then(advanceRate128).expect(heavyHitterMask == MASK_128)
    .then(receiveFrame)
    .then(advanceRate256).expect(heavyHitterMask == MASK_256)
    .then(advanceSlow).expect(heavyHitterMask == MASK_NONE)

  run disabledNeverRecordsOrArmsTest = initDisabled
    .expect(not(actorRefTimerArmed) and not(manifestTimerArmed))
    .then(receiveFrame)
    .then(fireActorRefs).expect(not(advertisedActorRef))
    .then(fireManifests).expect(not(advertisedManifest))

  run manifestsOnlyTest = initManifestsOnly
    .expect(not(actorRefTimerArmed) and manifestTimerArmed)
    .then(receiveFrame)
    .then(fireActorRefs).expect(not(advertisedActorRef))
    .then(fireManifests).expect(advertisedManifest)

  run laneEndKeepsInboundTimersTest = init
    .then(receiveFrame)
    .then(stopLane).expect(samplingTimerArmed and actorRefTimerArmed and manifestTimerArmed)
    .then(advanceRate64).expect(heavyHitterMask == MASK_64)
    .then(advanceSlow).expect(heavyHitterMask == MASK_NONE)
    .then(fireActorRefs).expect(not(advertisedActorRef))
    .then(startLane)
    .then(fireActorRefs).expect(advertisedActorRef)

  run inboundEndStopsItsTimersTest = init
    .then(receiveFrame)
    .then(stopInbound).expect(not(samplingTimerArmed) and not(actorRefTimerArmed) and not(manifestTimerArmed))
    .then(advanceRate64).expect(heavyHitterMask == MASK_NONE)
    .then(fireManifests).expect(not(advertisedManifest))
    .then(startInbound).expect(samplingTimerArmed and messageCount == 0)
    .then(fireManifests).expect(advertisedManifest)

  run peersShareOneWindowTest = init
    .then(receiveFromOtherPeer)
    .then(advanceRate64).expect(heavyHitterMask == MASK_64)
    .then(fireManifests).expect(not(advertisedManifest))
    .then(receiveFrame).expect(messageCount == 2 and not(manifestsUsed))
}
