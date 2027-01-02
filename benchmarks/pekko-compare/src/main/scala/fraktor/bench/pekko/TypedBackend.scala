// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.BlockingQueue

import scala.concurrent.Await
import scala.concurrent.duration.FiniteDuration

import org.apache.pekko.actor.AllDeadLetters
import org.apache.pekko.actor.typed.{ ActorSystem, Behavior, PostStop, Props, Terminated }
import org.apache.pekko.actor.typed.scaladsl.{ ActorContext, Behaviors }
import org.apache.pekko.actor.typed.scaladsl.adapter.*

private enum GuardianCommand:
  case SpawnBatch(actors: Vector[ActorInit], reply: BlockingQueue[Vector[Address]])
  case StopWorkers(reply: BlockingQueue[Unit])

/** Apache Pekko's typed actors on one dispatcher thread, as `fraktor_typed_std` runs. */
final class TypedBackend(timeout: FiniteDuration, worker: ActorInit => Worker = Worker(_)) extends Backend:
  import GuardianCommand.*

  override val name: String = "pekko_typed_jvm"

  private val system = ActorSystem(TypedBackend.guardian(worker), "CompareTyped", TypedBackend.config)
  private val deadLetters = system.systemActorOf(TypedBackend.countDeadLetters(0), "dead-letter-counter", Props.empty)
  // `EventStream.Subscribe` would take effect some time later. This call subscribes before it returns.
  system.toClassic.eventStream.subscribe(deadLetters.toClassic, classOf[AllDeadLetters])

  override def spawnBatch(actors: Vector[ActorInit]): Vector[Address] =
    val reply = replies[Vector[Address]]()
    system ! SpawnBatch(actors, reply)
    awaitReply(reply, "spawn", timeout)

  override def shutdown(): Long =
    try
      // The guardian must outlive the workers: its end terminates the system, and the counter with it.
      val stopped = replies[Unit]()
      system ! StopWorkers(stopped)
      awaitReply(stopped, "stop workers", timeout)
      val reply = replies[Long]()
      deadLetters ! ReadUndelivered(reply)
      awaitReply(reply, "shutdown", timeout)
    finally
      system.terminate()
      Await.result(system.whenTerminated, timeout): Unit

private object TypedBackend:
  import GuardianCommand.*

  private val config = Backend.config(
    Some("org.apache.pekko.actor.typed.internal.adapter.ActorSystemAdapter$LoadTypedExtensions"),
    slf4j = true,
  )

  private def guardian(worker: ActorInit => Worker): Behavior[GuardianCommand] =
    Behaviors.receive: (context, command) =>
      command match
        case SpawnBatch(actors, reply) =>
          reply.put(actors.map(init => context.spawnAnonymous(behavior(worker(init)))))
          Behaviors.same
        case StopWorkers(reply) =>
          context.children.foreach: child =>
            context.watch(child)
            context.stop(child)
          awaitWorkers(context, reply)

  /** Replies when no worker is left. What was in the mailbox of a worker has become dead letters by then. */
  private def awaitWorkers(context: ActorContext[GuardianCommand], reply: BlockingQueue[Unit]): Behavior[GuardianCommand] =
    if context.children.isEmpty then
      reply.put(())
      // The signals of the other workers may still follow, and one that is not handled would fail the guardian.
      Behaviors.ignore
    else Behaviors.receiveSignal { case (context, Terminated(_)) => awaitWorkers(context, reply) }

  private def behavior(worker: Worker): Behavior[Work] =
    Behaviors
      .receiveMessage[Work](work => if worker.receive(work) then Behaviors.stopped else Behaviors.same)
      .receiveSignal { case (_, PostStop) =>
        worker.stopped()
        Behaviors.same
      }

  private def countDeadLetters(undelivered: Long): Behavior[AllDeadLetters | ReadUndelivered] =
    Behaviors.receiveMessage:
      case ReadUndelivered(reply) =>
        reply.put(undelivered)
        Behaviors.same
      case _: AllDeadLetters => countDeadLetters(undelivered + 1)
