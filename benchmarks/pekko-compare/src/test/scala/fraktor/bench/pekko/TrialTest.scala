// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import com.typesafe.config.{ Config, ConfigFactory, ConfigParseOptions, ConfigSyntax }
import org.scalatest.funsuite.AnyFunSuite

final class TrialTest extends AnyFunSuite:
  private val timeout = 30.seconds
  private val plan = Plan.Smoke.copy(warmUpBatches = 4, samples = 3, batchesPerSample = 2)

  private def parsed(trial: Trial): Config =
    ConfigFactory.parseString(trial.json, ConfigParseOptions.defaults().setSyntax(ConfigSyntax.JSON))

  test("warm-up batches stay out of the samples") {
    // Every window holds one batch.
    val steady = plan.steady.copy(window = 1.nano, windows = 5, minimum = Duration.Zero)
    val sampler = Sampler(plan.copy(steady = steady))
    var batches = 0
    sampler.repeat: () =>
      batches += 1
      if batches <= 4 + 5 then Thread.sleep(100)
    val (samples, figures) = sampler.result()
    assert(batches == 4 + 5 + 3 * 2)
    assert(samples.size == 3 && samples.forall(_ < 100e6))
    assert(figures.toMap.apply("warm_up_windows") == 5)
    assert(figures.toMap.apply("warm_up_ms") >= 5 * 100)
    assert(figures.toMap.apply("wall_ns") < 100e6)
  }

  test("a JVM that never becomes steady fails instead of being measured") {
    val never = plan.steady.copy(limit = 100.millis, maxSpread = -1)
    val message = intercept[ScenarioFailure](Sampler(plan.copy(steady = never)).repeat(() => Thread.sleep(1))).getMessage
    assert(message.startsWith("not steady after 100 milliseconds: throughput spread is "), message)
  }

  test("a scenario trial prints valid JSON with samples and CPU, GC and warm-up figures") {
    val json = parsed(Trial.run("tell_throughput", plan, timeout, () => ClassicBackend(timeout)))
    assert(json.root.keySet.asScala == Set("implementation", "trial", "samples_ns", "figures", "jvm"))
    assert(json.getString("implementation") == "pekko_classic_jvm")
    assert(json.getString("trial") == "tell_throughput")
    assert(json.getDoubleList("samples_ns").size == 3)
    val time = Set("measured_batches", "wall_ns", "cpu_user_ns", "cpu_system_ns", "warm_up_windows", "warm_up_ms")
    assert(json.getConfig("figures").root.keySet.asScala == time ++ Set("gc_count", "gc_time_ms", "jit_time_ms"))
    assert(json.getDouble("figures.cpu_user_ns") + json.getDouble("figures.cpu_system_ns") > 0)
  }

  test("the resources trial prints the RSS and the idle CPU load") {
    val json = parsed(Trial.run("resources", plan, timeout, () => ClassicBackend(timeout)))
    assert(json.getDoubleList("samples_ns").isEmpty)
    // A wrong unit would be off by a factor of 1024.
    val rss = json.getDouble("figures.max_rss_kib")
    assert(rss > 10 * 1024 && rss < 4 * 1024 * 1024)
    assert(json.getDouble("figures.idle_cpu_pct") >= 0)
  }

  test("a figure that JSON cannot hold is refused") {
    val trial = Trial("x", "y", Vector.empty, Vector("idle_cpu_pct" -> Double.NaN), Vector.empty)
    assert(intercept[IllegalArgumentException](trial.json).getMessage.contains("idle_cpu_pct is NaN"))
  }
