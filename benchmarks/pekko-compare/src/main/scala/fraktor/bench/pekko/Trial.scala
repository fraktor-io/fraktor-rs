// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

/** How much one process measures. */
final case class Plan(
    warmUpBatches: Int,
    samples: Int,
    batchesPerSample: Int,
    held: Int,
    settle: FiniteDuration,
    idle: FiniteDuration,
    memoryBatches: Int,
    steady: SteadyState,
    requests: Int,
    interval: FiniteDuration,
    density: Seq[Int])

object Plan:
  val Full: Plan =
    Plan(1_000, 15, 500, 1_000, 1.second, 200.millis, 4, SteadyState.Full, 1_000_000, 20.micros, Seq(1_000, 10_000, 100_000))
  val Smoke: Plan =
    Plan(1, 3, 1, 16, 20.millis, 50.millis, 1, SteadyState.Smoke, 2_000, 20.micros, Seq(16, 64, 128))

/** What a trial prints: the time of one batch in each sample, figures by name, and facts about the JVM. A tail trial
  * has no samples, and says how often it measured each latency instead.
  */
final case class Trial(
    implementation: String,
    name: String,
    samplesNs: Vector[Double],
    figures: Vector[(String, Double)],
    jvm: Vector[(String, String)],
    latencies: Option[Vector[(Long, Long)]] = None):

  def json: String =
    def numbers(entries: Vector[(String, Double)]) =
      for (name, value) <- entries yield
        require(!value.isNaN && !value.isInfinite, s"$name is $value")
        s"\"$name\":$value"
    val texts = jvm.map((name, value) => s"\"$name\":${Trial.quoted(value)}")
    val histogram = latencies.fold(""): counts =>
      counts.map((latency, count) => s"[$latency,$count]").mkString("\"latency_ns\":[", ",", "],")
    s"""{"implementation":"$implementation","trial":"$name","samples_ns":${samplesNs.mkString("[", ",", "]")},""" +
      s"$histogram" + s""""figures":{${numbers(figures).mkString(",")}},"jvm":{${texts.mkString(",")}}}"""

object Trial:
  private def quoted(text: String): String =
    val escaped = text.map(c => if c.isControl then ' ' else c).replace("\\", "\\\\").replace("\"", "\\\"")
    s"\"$escaped\""

  /** Measures the trial `name` of `suite`. It fails when a message or an element is lost, and calls
    * `progress` after every batch and every phase.
    */
  def run(suite: Suite, name: String, plan: Plan, timeout: FiniteDuration, progress: () => Unit): Trial =
    // The first reading links the system call and loads classes, which must not count as work of the backend.
    ProcessUsage.read(): Unit
    JvmTotals.read(): Unit
    suite match
      case Suite.Classic => batches(suite, Scenarios(ClassicBackend(timeout), timeout), name, plan, progress)
      case Suite.Typed   => batches(suite, Scenarios(TypedBackend(timeout), timeout), name, plan, progress)
      case Suite.Stream  => batches(suite, StreamScenarios(StreamBackend(timeout), timeout), name, plan, progress)
      case Suite.Tail    => TailTrial.run(name, plan, timeout, progress)
      case Suite.Cold    => Density.run(name, plan, timeout, progress)

  private def batches(suite: Suite, workloads: Workloads, name: String, plan: Plan, progress: () => Unit): Trial =
    progress()
    val (samples, figures) =
      if name == "resources" then (Vector.empty, resources(suite, workloads, plan, progress))
      else
        val sampler = Sampler(plan, progress)
        workloads.run(name, sampler)
        sampler.result()
    progress()
    workloads.shutdown()
    Trial(workloads.name, name, samples, figures, describeJvm())

  private def resources(suite: Suite, workloads: Workloads, plan: Plan, progress: () => Unit) =
    for scenario <- suite.mixed do
      workloads.run(
        scenario,
        batch =>
          for _ <- 0 until plan.memoryBatches do
            batch()
            progress(),
      )
    var idle = 0.0
    workloads.hold(plan.held):
      progress()
      // Lets the JIT compiler finish and the workers park.
      Thread.sleep(plan.settle.toMillis)
      val (before, start) = (ProcessUsage.read(), System.nanoTime())
      Thread.sleep(plan.idle.toMillis)
      val after = ProcessUsage.read()
      val cpu = (after.user + after.system - before.user - before.system).toNanos
      idle = cpu.toDouble / (System.nanoTime() - start) * 100
    Vector(
      s"held_${suite.held}" -> plan.held.toDouble,
      "idle_cpu_pct" -> idle,
      "max_rss_kib" -> ProcessUsage.read().maxRssKib.toDouble,
    )

  def describeJvm(): Vector[(String, String)] =
    Vector(
      "version" -> System.getProperty("java.runtime.version"),
      "vendor" -> System.getProperty("java.vendor"),
      "collectors" -> JvmTotals.collectorNames,
    )

/** Warms the JVM up until it is steady, then times the samples. */
final class Sampler(plan: Plan, progress: () => Unit) extends Repeat:
  private var measured: Option[(Vector[Double], Vector[(String, Double)])] = None

  def result(): (Vector[Double], Vector[(String, Double)]) =
    measured.getOrElse(throw ScenarioFailure("the scenario ran no batches"))

  override def repeat(work: () => Unit): Unit =
    val batch = () =>
      work()
      progress()
    for _ <- 0 until plan.warmUpBatches do batch()
    val windows = Sampler.warmUp(plan.steady, batch)
    val samples = Array.ofDim[Double](plan.samples)
    val (jvmBefore, before, start) = (JvmTotals.read(), ProcessUsage.read(), System.nanoTime())
    for index <- samples.indices do
      val sampleStart = System.nanoTime()
      for _ <- 0 until plan.batchesPerSample do batch()
      samples(index) = (System.nanoTime() - sampleStart).toDouble / plan.batchesPerSample
    val (wall, after, jvmAfter) = (System.nanoTime() - start, ProcessUsage.read(), JvmTotals.read())
    val figures = Vector(
      "measured_batches" -> plan.samples.toDouble * plan.batchesPerSample,
      "wall_ns" -> wall.toDouble,
      "cpu_user_ns" -> (after.user - before.user).toNanos.toDouble,
      "cpu_system_ns" -> (after.system - before.system).toNanos.toDouble,
      "warm_up_windows" -> windows.size.toDouble,
      "warm_up_ms" -> windows.map(_.wall.toMillis).sum.toDouble,
      "gc_count" -> (jvmAfter.gcCount - jvmBefore.gcCount).toDouble,
      "gc_time_ms" -> (jvmAfter.gcTime - jvmBefore.gcTime).toMillis.toDouble,
      "jit_time_ms" -> (jvmAfter.compiling - jvmBefore.compiling).toMillis.toDouble,
    )
    measured = Some((samples.toVector, figures))

object Sampler:
  /** Repeats `batch` until the JVM is steady, and returns what each window showed. */
  def warmUp(steady: SteadyState, batch: () => Unit): Vector[Window] =
    val deadline = steady.limit.fromNow
    var windows = Vector.empty[Window]
    var objection = steady.objection(windows)
    while objection.isDefined do
      if deadline.isOverdue() then throw ScenarioFailure(s"not steady after ${steady.limit}: ${objection.get}")
      windows :+= observe(steady, batch)
      objection = steady.objection(windows)
    windows

  private def observe(steady: SteadyState, batch: () => Unit): Window =
    val (before, start) = (JvmTotals.read(), System.nanoTime())
    var batches = 0
    var wall = 0L
    while wall < steady.window.toNanos do
      batch()
      batches += 1
      wall = System.nanoTime() - start
    val after = JvmTotals.read()
    val heap = if after.gcCount > before.gcCount then JvmTotals.heapAfterGc() else None
    Window(batches * 1e9 / wall, after.compiling - before.compiling, wall.nanos, heap)
