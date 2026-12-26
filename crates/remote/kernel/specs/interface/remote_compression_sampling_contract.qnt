// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Adaptive hit sampling and compression table settings for Artery (#451).
//
// Pekko v2.0.0 sources:
// - Codecs.scala:396-400,421,491,580-595 -> adaptive sampling mask and hit gating
// - Codecs.scala:407-418                 -> actor-ref and manifest advertisement timer arming
// - ArterySettings.scala:304-341         -> actor-refs.max, manifests.max (including off/0),
//                                           and advertisement intervals
//
// Action-to-production mapping:
// - `init` / `initDisabled` / `initManifestsOnly` -> `ArteryAssociation::with_compression_settings`
// - `receiveFrame`   -> user frame through `InboundConnection::receive` (ordinary stream)
// - `advanceSlow`    -> `FakeClock::advance(1_000_000_000)` + `ArteryAssociation::on_sampling_tick`
// - `advanceRate64`  -> `FakeClock::advance(1_000_000)` + `ArteryAssociation::on_sampling_tick`
// - `advanceRate128` -> `FakeClock::advance(100_000)` + `ArteryAssociation::on_sampling_tick`
// - `advanceRate256` -> `FakeClock::advance(10_000)` + `ArteryAssociation::on_sampling_tick`
// - `fireActorRefs`  -> `ArteryAssociation::on_timer(TimerKey::AdvertiseActorRefs)` + `take_advertisement`
// - `fireManifests`  -> `ArteryAssociation::on_timer(TimerKey::AdvertiseManifests)` + `take_advertisement`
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

  action initConfig(broken: str, refsOn: bool, manifestsOn: bool): bool = all {
    mutant' = broken,
    actorRefsEnabled' = refsOn,
    manifestsEnabled' = manifestsOn,
    messageCount' = 0,
    heavyHitterMask' = MASK_NONE,
    tickTimestampNanos' = 0,
    tickMessageCount' = 0,
    nowNanos' = 0,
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

  action receiveFrame = all {
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    nowNanos' = nowNanos,
    tickTimestampNanos' = tickTimestampNanos,
    tickMessageCount' = tickMessageCount,
    heavyHitterMask' = heavyHitterMask,
    actorRefTimerArmed' = actorRefTimerArmed,
    manifestTimerArmed' = manifestTimerArmed,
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

  action samplingTick(advanceNanos: int): bool = all {
    mutant' = mutant,
    actorRefsEnabled' = actorRefsEnabled,
    manifestsEnabled' = manifestsEnabled,
    messageCount' = messageCount,
    actorRefTimerArmed' = actorRefTimerArmed,
    manifestTimerArmed' = manifestTimerArmed,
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
      tickTimestampNanos' = nextNow,
      tickMessageCount' = messageCount,
      heavyHitterMask' = maskForRate(rate, mutant),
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
    actorRefTimerArmed' = actorRefTimerArmed,
    manifestTimerArmed' = manifestTimerArmed,
    manifestsUsed' = manifestsUsed,
    val sends = (actorRefsEnabled or mutant == "recordsWhenDisabled") and actorRefsUsed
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
    actorRefTimerArmed' = actorRefTimerArmed,
    manifestTimerArmed' = manifestTimerArmed,
    actorRefsUsed' = actorRefsUsed,
    val sends = (manifestsEnabled or mutant == "recordsWhenDisabled") and manifestsUsed
    all {
      manifestsUsed' = if (sends) false else manifestsUsed,
      advertisedActorRef' = false,
      advertisedManifest' = sends,
    },
  }

  action step = any {
    receiveFrame,
    advanceSlow,
    advanceRate64,
    advanceRate128,
    advanceRate256,
    fireActorRefs,
    fireManifests,
  }

  val validMask = Set(MASK_NONE, MASK_64, MASK_128, MASK_256).contains(heavyHitterMask)
  val disabledNeverAdvertises =
    (actorRefsEnabled or not(advertisedActorRef)) and
    (manifestsEnabled or not(advertisedManifest))
  val timersMatchSettings =
    actorRefTimerArmed == actorRefsEnabled and manifestTimerArmed == manifestsEnabled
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
}
