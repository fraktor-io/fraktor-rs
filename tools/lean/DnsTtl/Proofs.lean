import DnsTtl.Funs

open Aeneas Aeneas.Std Result fraktor_actor_kernel
open fraktor_actor_kernel.kernel.io.dns.settings

/-! `Ttl::from_positive` and `TtlSetting::cache_policy` in
`crates/fraktor-actor-kernel/src/kernel/io/dns/settings/` (#1127), proved for the extracted Rust
methods.

Apache Pekko v2.0.0 `Ttl.fromPositive` (`io/dns/CachePolicy.scala:47-52`) rejects a value that is
not strictly positive. A Rust `Duration` cannot be negative, so the port rejects exactly the zero
duration. `getTtl` (`io/dns/DnsSettings.scala:98-107`) maps `forever` and `never` to their policies
and a duration to `Ttl.fromPositive`. The theorems cover every `CoreTime.Duration`: seconds are
`u64` and nanoseconds are in [0, 1,000,000,000). -/

namespace DnsTtl

theorem from_positive_rejects_zero (duration : core.time.Duration)
    (seconds_zero : duration.secs.val = 0) (nanos_zero : duration.nanos.val = 0) :
    ttl.Ttl.from_positive duration = ok (.Err ()) := by
  simp [ttl.Ttl.from_positive, core.time.Duration.is_zero, seconds_zero, nanos_zero]

theorem from_positive_keeps_positive (duration : core.time.Duration)
    (positive : 0 < duration.secs.val ∨ 0 < duration.nanos.val) :
    ttl.Ttl.from_positive duration = ok (.Ok { value := duration }) := by
  have nonzero : ¬ (duration.secs.val = 0 ∧ duration.nanos.val = 0) := by
    intro ⟨seconds_zero, nanos_zero⟩
    simp [seconds_zero, nanos_zero] at positive
  simp [ttl.Ttl.from_positive, core.time.Duration.is_zero, nonzero]

theorem cache_policy_forever :
    ttl_setting.TtlSetting.cache_policy .Forever = ok (.Ok .Forever) := by
  rfl

theorem cache_policy_never :
    ttl_setting.TtlSetting.cache_policy .Never = ok (.Ok .Never) := by
  rfl

theorem cache_policy_rejects_zero (duration : core.time.Duration)
    (seconds_zero : duration.secs.val = 0) (nanos_zero : duration.nanos.val = 0) :
    ttl_setting.TtlSetting.cache_policy (.Duration duration) = ok (.Err ()) := by
  simp [ttl_setting.TtlSetting.cache_policy, from_positive_rejects_zero duration seconds_zero nanos_zero]

theorem cache_policy_keeps_positive (duration : core.time.Duration)
    (positive : 0 < duration.secs.val ∨ 0 < duration.nanos.val) :
    ttl_setting.TtlSetting.cache_policy (.Duration duration) =
      ok (.Ok (.Ttl { value := duration })) := by
  simp [ttl_setting.TtlSetting.cache_policy, from_positive_keeps_positive duration positive,
    P.Insts.CoreOpsFunctionFnOnceTupleTtlCachePolicy,
    P.Insts.CoreOpsFunctionFnOnceTupleTtlCachePolicy.call_once,
    cache_policy.CachePolicy.Ttl.constructor]

end DnsTtl
