// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import com.typesafe.config.{ Config, ConfigFactory, ConfigParseOptions, ConfigSyntax }
import org.scalatest.funsuite.AnyFunSuite

import TestTime.{ dilated, timeout }

/** Real time in tests, scaled by `FRAKTOR_TEST_TIME_FACTOR` as in the Rust tests. */
private object TestTime:
  private val factor = sys.env.get("FRAKTOR_TEST_TIME_FACTOR").fold(1.0)(_.toDouble)
  require(factor > 0 && !factor.isInfinite, s"FRAKTOR_TEST_TIME_FACTOR is $factor")

  extension (duration: FiniteDuration)
    def dilated: FiniteDuration = (duration.toNanos * factor).toLong.nanos.toCoarsest

  /** How long a test waits for what must happen. */
  val timeout: FiniteDuration = 30.seconds.dilated

final class TrialTest extends AnyFunSuite:
  private val plan = Plan.Smoke.copy(
    warmUpBatches = 4,
    samples = 3,
    batchesPerSample = 2,
    steady = Plan.Smoke.steady.copy(limit = timeout),
  )

  /** Warm-up with one batch in each of five windows. */
  private val oneBatchPerWindow =
    plan.copy(steady = plan.steady.copy(window = 1.nano, windows = 5, minimum = Duration.Zero))
  private val batchesOfSampler = 4 + 5 + 3 * 2

  private def parsed(trial: Trial): Config =
    ConfigFactory.parseString(trial.json, ConfigParseOptions.defaults().setSyntax(ConfigSyntax.JSON))

  test("warm-up batches stay out of the samples") {
    val pause = 100.millis.dilated
    val sampler = Sampler(oneBatchPerWindow, () => ())
    var batches = 0
    sampler.repeat: () =>
      batches += 1
      if batches <= 4 + 5 then Thread.sleep(pause.toMillis)
    val (samples, figures) = sampler.result()
    assert(batches == batchesOfSampler)
    assert(samples.size == 3 && samples.forall(_ < pause.toNanos))
    assert(figures.toMap.apply("warm_up_windows") == 5)
    assert(figures.toMap.apply("warm_up_ms") >= 5 * pause.toMillis)
    assert(figures.toMap.apply("wall_ns") < pause.toNanos)
  }

  test("a JVM that never becomes steady fails instead of being measured") {
    val limit = 500.millis.dilated
    val sampler = Sampler(plan.copy(steady = plan.steady.copy(limit = limit, maxSpread = -1)), () => ())
    val message = intercept[ScenarioFailure](sampler.repeat(() => Thread.sleep(1.milli.dilated.toMillis))).getMessage
    assert(message.startsWith(s"not steady after $limit: throughput spread is "), message)
  }

  for (suite, name) <- Seq(
      Suite.Classic -> "pekko_classic_jvm",
      Suite.Typed -> "pekko_typed_jvm",
      Suite.Stream -> "pekko_stream_jvm",
    )
  do
    test(s"$name: a scenario trial prints valid JSON with samples and CPU, GC and warm-up figures") {
      val json = parsed(Trial.run(suite, suite.scenarios(1), plan, timeout, () => ()))
      assert(json.root.keySet.asScala == Set("implementation", "trial", "samples_ns", "figures", "jvm"))
      assert(json.getString("implementation") == name)
      assert(json.getString("trial") == suite.scenarios(1))
      assert(json.getDoubleList("samples_ns").size == 3)
      val time = Set("measured_batches", "wall_ns", "cpu_user_ns", "cpu_system_ns", "warm_up_windows", "warm_up_ms")
      assert(json.getConfig("figures").root.keySet.asScala == time ++ Set("gc_count", "gc_time_ms", "jit_time_ms"))
      assert(json.getDouble("figures.cpu_user_ns") + json.getDouble("figures.cpu_system_ns") > 0)
    }

    test(s"$name: the resources trial prints the RSS and the idle CPU load") {
      val json = parsed(Trial.run(suite, "resources", plan, timeout, () => ()))
      assert(json.getDoubleList("samples_ns").isEmpty)
      val held = if suite == Suite.Stream then "held_streams" else "held_actors"
      assert(json.getConfig("figures").root.keySet.asScala == Set(held, "idle_cpu_pct", "max_rss_kib"))
      assert(json.getInt(s"figures.$held") == 16)
      // A wrong unit would be off by a factor of 1024.
      val rss = json.getDouble("figures.max_rss_kib")
      assert(rss > 10 * 1024 && rss < 4 * 1024 * 1024)
      assert(json.getDouble("figures.idle_cpu_pct") >= 0)
    }

  test("a figure that JSON cannot hold is refused") {
    val trial = Trial("x", "y", Vector.empty, Vector("idle_cpu_pct" -> Double.NaN), Vector.empty)
    assert(intercept[IllegalArgumentException](trial.json).getMessage.contains("idle_cpu_pct is NaN"))
  }

  test("a slow trial does not stall while its batches end in time") {
    var now = 0L
    val limit = 90.seconds
    val watchdog = Watchdog(limit, () => now)
    Sampler(oneBatchPerWindow, () => watchdog.progress()).repeat: () =>
      now += (limit - 1.second).toNanos
      assert(watchdog.remaining == 1.second)
    assert(now.nanos == (limit - 1.second) * batchesOfSampler)
    assert(watchdog.remaining == limit)
    now += limit.toNanos
    assert(watchdog.remaining == Duration.Zero)
  }

  for
    suite <- Seq(Suite.Classic, Suite.Typed, Suite.Stream)
    name <- suite.scenarios :+ "resources"
  do
    test(s"the ${suite.id} trial $name reports its progress") {
      var calls = 0
      Trial.run(suite, name, oneBatchPerWindow, timeout, () => calls += 1)
      // The start, the end, and every batch, or for `resources` one batch of each scenario and the idle actors.
      assert(calls == 2 + (if name == "resources" then suite.mixed.size + 1 else batchesOfSampler))
    }

  test("a trial of another suite is refused") {
    val others = Seq(
      Suite.Classic -> "batch",
      Suite.Stream -> "ping_pong",
      Suite.Tail -> "density_1k",
      Suite.Cold -> "tail_steady",
    )
    val messages = for (suite, name) <- others yield
      intercept[IllegalArgumentException](Trial.run(suite, name, plan, timeout, () => ())).getMessage
    assert(messages == others.map((_, name) => s"unknown trial $name"))
  }

  test("the command line names the trial, its size and the suite") {
    assert(Main.parse(Seq("ping_pong")).contains(("ping_pong", Plan.Full, Suite.Classic)))
    assert(Main.parse(Seq("--smoke", "resources")).contains(("resources", Plan.Smoke, Suite.Classic)))
    for args <- Seq(Seq("--suite", "typed", "--smoke"), Seq("--smoke", "--suite", "typed")) do
      assert(Main.parse(args :+ "ping_pong").contains(("ping_pong", Plan.Smoke, Suite.Typed)))
    assert(Main.parse(Seq("--suite", "stream", "map_async")).contains(("map_async", Plan.Full, Suite.Stream)))
    assert(Main.parse(Seq("--suite", "tail", "tail_steady")).contains(("tail_steady", Plan.Full, Suite.Tail)))
    assert(Main.parse(Seq("--suite", "cold", "density_1k")).contains(("density_1k", Plan.Full, Suite.Cold)))
  }

  for args <- Seq("", "--smoke", "--suite typed", "--suite other ping_pong", "--other ping_pong", "ping_pong resources") do
    test(s"the command line [$args] is refused") {
      assert(Main.parse(args.split(" ").toSeq.filter(_.nonEmpty)).isEmpty)
    }

  test("the watchdog waits while there is progress and then reports the stall once") {
    val limit = 500.millis.dilated
    val watchdog = Watchdog(limit)
    val stalled = CountDownLatch(1)
    watchdog.start(() => stalled.countDown())
    val start = System.nanoTime()
    while System.nanoTime() - start < 3 * limit.toNanos do
      assert(stalled.getCount == 1)
      watchdog.progress()
      Thread.sleep((limit / 20).toMillis)
    assert(stalled.await(timeout.toNanos, NANOSECONDS))
  }
