---- MODULE m_work ----
EXTENDS Integers, TLC
CONSTANTS Peers, MaxMempool, MaxOrphans
VARIABLES mempool, orphans, score, phase, pending

vars == <<mempool, orphans, score, phase, pending>>

TypeOK ==
  /\ mempool \in 0..MaxMempool
  /\ orphans \in 0..MaxOrphans
  /\ score \in [Peers -> 0..2]
  /\ phase \in {"idle", "resolving"}
  /\ pending \in 0..MaxOrphans

Init ==
  /\ mempool = 0
  /\ orphans = 0
  /\ score = [p \in Peers |-> 0]
  /\ phase = "idle"
  /\ pending = 0

RecvValidTx(p) ==
  /\ phase = "idle"
  /\ score[p] < 2
  /\ mempool < MaxMempool
  /\ mempool' = mempool + 1
  /\ IF orphans > 0
     THEN phase' = "resolving" /\ pending' = orphans
     ELSE phase' = "idle" /\ pending' = 0
  /\ UNCHANGED <<orphans, score>>

RecvOrphan(p) ==
  /\ phase = "idle"
  /\ score[p] < 2
  /\ orphans < MaxOrphans
  /\ orphans' = orphans + 1
  /\ UNCHANGED <<mempool, score, phase, pending>>

RecvInvalidTx(p) ==
  /\ phase = "idle"
  /\ score[p] < 2
  /\ score' = [score EXCEPT ![p] = @ + 1]
  /\ UNCHANGED <<mempool, orphans, phase, pending>>

RecvDupProbe(p) ==
  /\ phase = "idle"
  /\ score[p] < 2
  /\ UNCHANGED vars

ResolveStep ==
  /\ phase = "resolving"
  /\ pending > 0
  /\ orphans' = orphans - 1
  /\ pending' = pending - 1
  /\ mempool' = IF mempool < MaxMempool THEN mempool + 1 ELSE mempool
  /\ phase' = IF pending = 1 THEN "idle" ELSE "resolving"
  /\ UNCHANGED score

Next ==
  \/ \E p \in Peers : RecvValidTx(p) \/ RecvOrphan(p) \/ RecvInvalidTx(p) \/ RecvDupProbe(p)
  \/ ResolveStep

NextNoDup ==
  \/ \E p \in Peers : RecvValidTx(p) \/ RecvOrphan(p) \/ RecvInvalidTx(p)
  \/ ResolveStep

PoolSize == mempool + orphans

StepWork ==
  IF phase = "resolving" /\ pending' < pending THEN 2 + mempool + pending
  ELSE IF mempool' > mempool THEN 1 + mempool
  ELSE IF orphans' > orphans THEN 2 + orphans
  ELSE IF score' /= score THEN 3 + 2 * mempool
  ELSE 1 + mempool + orphans

NoopHeavyWork ==
  IF mempool' = mempool /\ orphans' = orphans /\ score' = score /\ phase' = phase /\ pending' = pending
  THEN 20 + 2 * mempool + orphans
  ELSE StepWork

AttackerCost ==
  IF score' /= score THEN 1
  ELSE IF phase = "idle" /\ (mempool' > mempool \/ orphans' > orphans) THEN 1
  ELSE 0

ActDivZero == 1 \div (mempool' - mempool)

Perms == Permutations(Peers)
SmallConstraint == mempool <= MaxMempool - 1
====
