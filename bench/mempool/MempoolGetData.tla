-------------------------- MODULE MempoolGetData --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Peers, MempoolSize, MaxInvBatch, GetDataWorkCap,
          MempoolOnceOn, GetDataCapOn

VARIABLES sendMempool, mempoolServed, gdQueue, pauseSend, pendingMsg

vars == <<sendMempool, mempoolServed, gdQueue, pauseSend, pendingMsg>>

NoMsg == [p |-> "none", kind |-> "none", n |-> 0, known |-> FALSE]

Init ==
    /\ sendMempool = [p \in Peers |-> FALSE]
    /\ mempoolServed = [p \in Peers |-> FALSE]
    /\ gdQueue = [p \in Peers |-> [n |-> 0, known |-> FALSE]]
    /\ pauseSend = [p \in Peers |-> FALSE]
    /\ pendingMsg = NoMsg

SendMempoolReq(p) ==
    /\ pendingMsg.kind = "none"
    /\ pendingMsg' = [p |-> p, kind |-> "mempool", n |-> 0, known |-> FALSE]
    /\ UNCHANGED <<sendMempool, mempoolServed, gdQueue, pauseSend>>

RecvMempoolReq ==
    /\ pendingMsg.kind = "mempool"
    /\ LET p == pendingMsg.p IN
       /\ IF ~(MempoolOnceOn /\ mempoolServed[p])
          THEN sendMempool' = [sendMempool EXCEPT ![p] = TRUE]
          ELSE sendMempool' = sendMempool
       /\ pendingMsg' = NoMsg
    /\ UNCHANGED <<mempoolServed, gdQueue, pauseSend>>

SendTrickle(p) ==
    /\ pendingMsg.kind = "none"
    /\ sendMempool[p]
    /\ sendMempool' = [sendMempool EXCEPT ![p] = FALSE]
    /\ mempoolServed' = [mempoolServed EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<gdQueue, pauseSend, pendingMsg>>

SendGetData(p, n, known) ==
    /\ pendingMsg.kind = "none"
    /\ ~pauseSend[p]
    /\ gdQueue[p].n = 0
    /\ n \in 1..MaxInvBatch
    /\ pendingMsg' = [p |-> p, kind |-> "getdata", n |-> n, known |-> known]
    /\ UNCHANGED <<sendMempool, mempoolServed, gdQueue, pauseSend>>

RecvGetData ==
    /\ pendingMsg.kind = "getdata"
    /\ LET p == pendingMsg.p
           n == pendingMsg.n
           k == pendingMsg.known
           cap == IF GetDataCapOn THEN GetDataWorkCap ELSE MaxInvBatch
           proc == IF k THEN 1 ELSE IF n <= cap THEN n ELSE cap
           rem == n - proc
       IN /\ gdQueue' = [gdQueue EXCEPT ![p] = [n |-> rem, known |-> k]]
          /\ pauseSend' = [pauseSend EXCEPT ![p] = (k /\ rem > 0)]
          /\ pendingMsg' = NoMsg
    /\ UNCHANGED <<sendMempool, mempoolServed>>

DrainGetData(p) ==
    /\ pendingMsg.kind = "none"
    /\ gdQueue[p].n > 0
    /\ ~pauseSend[p]
    /\ LET n == gdQueue[p].n
           k == gdQueue[p].known
           cap == IF GetDataCapOn THEN GetDataWorkCap ELSE MaxInvBatch
           proc == IF k THEN 1 ELSE IF n <= cap THEN n ELSE cap
           rem == n - proc
       IN /\ gdQueue' = [gdQueue EXCEPT ![p] = [n |-> rem, known |-> k]]
          /\ pauseSend' = [pauseSend EXCEPT ![p] = (k /\ rem > 0)]
    /\ UNCHANGED <<sendMempool, mempoolServed, pendingMsg>>

Unpause(p) ==
    /\ pendingMsg.kind = "none"
    /\ pauseSend[p]
    /\ pauseSend' = [pauseSend EXCEPT ![p] = FALSE]
    /\ UNCHANGED <<sendMempool, mempoolServed, gdQueue, pendingMsg>>

SendMempoolReqAct == \E p \in Peers : SendMempoolReq(p)
SendTrickleAct == \E p \in Peers : SendTrickle(p)
SendGetDataAct == \E p \in Peers, n \in 1..MaxInvBatch, k \in BOOLEAN : SendGetData(p, n, k)
DrainGetDataAct == \E p \in Peers : DrainGetData(p)
UnpauseAct == \E p \in Peers : Unpause(p)

Next ==
    \/ SendMempoolReqAct
    \/ RecvMempoolReq
    \/ SendTrickleAct
    \/ SendGetDataAct
    \/ RecvGetData
    \/ DrainGetDataAct
    \/ UnpauseAct

Spec == Init /\ [][Next]_vars

MempoolSortWork ==
    IF \E p \in Peers : sendMempool[p] /\ ~sendMempool'[p]
    THEN MempoolSize ELSE 0

GetDataLookupWork ==
    IF pendingMsg.kind = "getdata" /\ pendingMsg'.kind = "none"
    THEN pendingMsg.n - gdQueue'[pendingMsg.p].n
    ELSE IF \E p \in Peers : gdQueue[p].n > gdQueue'[p].n
    THEN LET p == CHOOSE q \in Peers : gdQueue[q].n > gdQueue'[q].n
         IN gdQueue[p].n - gdQueue'[p].n
    ELSE 0

PunishDelta == 0
ServedOnceCost == IF mempoolServed' # mempoolServed THEN 1 ELSE 0
QueueDepth == Cardinality({p \in Peers : gdQueue[p].n > 0})
=============================================================================
