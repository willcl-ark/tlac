---- MODULE CmpctBlockDoS ----
EXTENDS CmpctBlockCost

AdvSendLoop(p) ==
    /\ p \notin Honest
    /\ p \notin punished
    /\ ~have
    /\ Len(toNode[p]) < MaxChan
    /\ \E m \in AdvMsgs : toNode' = [toNode EXCEPT ![p] = Append(@, m)]
    /\ NodeUnch /\ UNCHANGED <<scen, mempool, extra, exIt, hbSent, adv, env, fetches>>

AdvSendLoopAct == \E p \in Peers : AdvSendLoop(p)

NextDoS ==
    \/ RecvCmpctAct
    \/ RecvBlockTxnAct
    \/ RecvBlockAct
    \/ HbAnnounceAct
    \/ ServeAct
    \/ AdvSendLoopAct
    \/ RequestAct

SpecDoS == Init /\ [][NextDoS]_vars
====
