import HeavyQueueGuard
import AskAwaiter
#print axioms AskAwaiter.Proofs.poll_refines
#print axioms AskAwaiter.Proofs.settle_refines
#print axioms AskAwaiter.Proofs.release_refines
#print axioms AskAwaiter.Proofs.nothing_kept_after_settle
#print axioms AskAwaiter.Proofs.nothing_kept_after_release
#print axioms AskAwaiter.Proofs.ready_keeps_nothing
#print axioms AskAwaiter.Proofs.settle_wakes_kept
#print axioms AskAwaiter.Proofs.pending_poll_keeps_latest
#print axioms AskAwaiter.Proofs.release_hands_back_kept
#print axioms AskAwaiter.Proofs.settled_absorbs
