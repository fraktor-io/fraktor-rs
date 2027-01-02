// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite

import TestTime.{ dilated, timeout }

/** Runs the two actors of a tail trial, with correct and with deliberately broken answers. */
final class TailTest extends AnyFunSuite:
  private val Requests = 500
  private val interval = 20.micros

  private def record(load: Load, answer: Answer): Recording =
    val service = TailLoad(load, timeout, answer)
    try service.run(Requests, interval).recording
    finally service.shutdown()

  private def failure(load: Load, answer: Answer): String =
    intercept[ScenarioFailure](record(load, answer).check(load)).getMessage

  for load <- Load.values do
    test(s"${load.id}: every request is answered once in every run") {
      val service = TailLoad(load, timeout)
      try
        for _ <- 0 until 3 do assert(service.run(Requests, interval).recording.check(load).length == Requests)
      finally service.shutdown()
    }

    test(s"${load.id}: a lost request is reported") {
      val message = failure(load, request => if request.index == 123 then None else Answer.Correct(request))
      assert(message == s"${load.id}: 499 responses instead of 500")
    }

  test("a response that the handler did not compute is reported") {
    val expected = Load.AllocHeavy.checksum(Requests)
    val message = failure(Load.AllocHeavy, request => Some(request.payload))
    assert(message == s"tail_alloc_heavy: checksum ${expected - Requests * 512L} instead of $expected")
  }

  test("a request that another one replaced is reported") {
    val recording = Recording(Array(5L, Recording.Missing, 7L), 3, 3)
    assert(
      intercept[ScenarioFailure](recording.check(Load.Steady)).getMessage == "tail_steady: no response to request 1")
  }

  test("a pause delays every request that was due in it") {
    val pause = 50.millis.dilated
    val answer: Answer = request =>
      if request.index == 0 then Thread.sleep(pause.toMillis)
      Answer.Correct(request)
    val latencies = record(Load.Steady, answer).check(Load.Steady)
    // The last request is due after 10 ms, and waits for the rest of the pause.
    assert(latencies.forall(_ >= (pause - interval * Requests).toNanos))
  }

  test("every request has a payload of its own") {
    val (first, second) = (Load.AllocHeavy.payload(7), Load.AllocHeavy.payload(7))
    assert(first.length == 512 && first(0) == 7 && first(511) == 518)
    assert(first ne second)
    val response = Answer.Correct(Request(7, 0, first)).get
    assert(response.length == 512 && response(0) == 8)
    assert(response ne first)
  }

  test("the checksum is the one that the driver expects of fraktor") {
    // 0 + 1 + ... + 499, and for each of 512 words the sum of the requests and of the words, counted from 1.
    assert(Load.values.toSeq.map(_.checksum(500)) == Seq(124_750L, 124_750L * 513 + 500L * 131_328))
  }

  test("the histogram keeps eight bits of every latency") {
    val histogram = TailTrial.histogram(Array(1_001, 255, 0, 256, 257, 255))
    assert(histogram == Vector(0L -> 1L, 255L -> 2L, 256L -> 2L, 1_000L -> 1L))
  }

  test("a tail trial prints its latencies, and figures of the CPU and of the garbage collector") {
    var calls = 0
    val plan = Plan.Smoke.copy(steady = SteadyState(1.nano, 5, Duration.Zero, timeout, 1e9, 1e9, 1e9))
    val trial = Trial.run(Suite.Tail, "tail_alloc_heavy", plan, timeout, () => calls += 1)
    // The start, the warm-up with one batch in each of five windows, and the end.
    assert(calls == 1 + plan.warmUpBatches + 5 + 1)
    val json = ConfigFactory.parseString(trial.json)
    assert(json.getString("implementation") == "pekko_classic_jvm_g1gc")
    assert(json.getList("samples_ns").isEmpty)
    val latencies = json.getList("latency_ns").unwrapped.asScala.toSeq.map: entry =>
      entry.asInstanceOf[java.util.List[Number]].asScala.toSeq.map(_.longValue)
    assert(latencies.map(_(1)).sum == plan.requests)
    assert(latencies.map(_(0)) == latencies.map(_(0)).sorted)
    val figures = json.getConfig("figures").root.keySet.asScala
    val expected = Set("measured_requests", "wall_ns", "cpu_user_ns", "cpu_system_ns", "generator_cpu_ns") ++
      Set("gc_pause_count", "gc_pause_ms", "gc_pause_max_ms", "requests_in_gc_pct", "slowest_in_gc_pct")
    assert((expected -- figures).isEmpty)
    val cpu = json.getDouble("figures.cpu_user_ns") + json.getDouble("figures.cpu_system_ns")
    assert(cpu > json.getDouble("figures.generator_cpu_ns") && json.getDouble("figures.generator_cpu_ns") > 0)
  }
