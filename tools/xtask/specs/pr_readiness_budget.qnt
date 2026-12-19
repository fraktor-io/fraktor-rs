// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module pr_readiness_budget {
  var phase: int
  var sent: int
  var corrected: int
  // Two stable scans cost 22 requests. Reserve 11 for a new scan plus one per SHA.
  pure val capacity = (200 - 22 - 11) / 2
  action init = all {phase'=0,sent'=0,corrected'=0}
  action failedRead = all {phase==0,phase'=1,sent'=capacity,corrected'=capacity}
  action partial = all {phase==1,phase'=2,sent'=capacity,corrected'=0}
  action recover = all {phase==2,phase'=3,sent'=138-sent,corrected'=0}
  action deferredUpdate = all {phase==3 or phase==4, phase'=4, sent'=capacity, corrected'=capacity}
  action step = any {failedRead,partial,recover,deferredUpdate}
  val safe = and { (phase==1 or phase==4) implies sent==corrected,22+11+sent*2<=200 }
  run quotaTest = init.then(failedRead).then(all{assert(safe),partial})
    .then(all{assert(safe),recover}).then(all{assert(safe and sent==55),deferredUpdate}).then(all{assert(safe),init})
}
