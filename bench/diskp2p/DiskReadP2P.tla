---------------------------- MODULE DiskReadP2P ----------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS BlockTxs, MaxCFilters, MaxCFHeaders, SendBufLimit,
          FixBlockTxnOn, FixCFilterOn

VARIABLES sendBuf, pauseSend, cfQueue, pending

vars == <<sendBuf, pauseSend, cfQueue, pending>>

NoPend == [kind |-> "none", n |-> 0]

Init ==
    /\ sendBuf = 0
    /\ pauseSend = FALSE
    /\ cfQueue = 0
    /\ pending = NoPend

SendBlockTxn(k) ==
    /\ pending.kind = "none"
    /\ ~pauseSend
    /\ cfQueue = 0
    /\ k \in {"blocktxn0", "blocktxn1", "blocktxn6"}
    /\ pending' = [kind |-> k, n |-> 1]
    /\ UNCHANGED <<sendBuf, pauseSend, cfQueue>>

SendGetCFilters(n) ==
    /\ pending.kind = "none"
    /\ ~pauseSend
    /\ cfQueue = 0
    /\ n \in 1..MaxCFilters
    /\ pending' = [kind |-> "cfilters", n |-> n]
    /\ UNCHANGED <<sendBuf, pauseSend, cfQueue>>

SendGetCFHeaders(n) ==
    /\ pending.kind = "none"
    /\ ~pauseSend
    /\ cfQueue = 0
    /\ n \in 1..MaxCFHeaders
    /\ pending' = [kind |-> "cfheaders", n |-> n]
    /\ UNCHANGED <<sendBuf, pauseSend, cfQueue>>

RecvBlockTxn0 ==
    /\ pending.kind = "blocktxn0"
    /\ LET nb == sendBuf + 1
       IN /\ sendBuf' = nb
          /\ pauseSend' = (nb >= SendBufLimit)
          /\ pending' = NoPend
          /\ UNCHANGED cfQueue

RecvBlockTxn1 ==
    /\ pending.kind = "blocktxn1"
    /\ LET nb == sendBuf + 1
       IN /\ sendBuf' = nb
          /\ pauseSend' = (nb >= SendBufLimit)
          /\ pending' = NoPend
          /\ UNCHANGED cfQueue

RecvBlockTxn6 ==
    /\ pending.kind = "blocktxn6"
    /\ LET nb == sendBuf + BlockTxs
       IN /\ sendBuf' = nb
          /\ pauseSend' = (nb >= SendBufLimit)
          /\ pending' = NoPend
          /\ UNCHANGED cfQueue

RecvGetCFilters ==
    /\ pending.kind = "cfilters"
    /\ IF FixCFilterOn THEN
          LET sent == 1
              rem == pending.n - 1
              nb == sendBuf + sent
          IN /\ sendBuf' = nb
             /\ pauseSend' = (nb >= SendBufLimit)
             /\ cfQueue' = rem
             /\ pending' = NoPend
       ELSE
          LET nb == sendBuf + pending.n
          IN /\ sendBuf' = nb
             /\ pauseSend' = (nb >= SendBufLimit)
             /\ cfQueue' = 0
             /\ pending' = NoPend

DrainCFQueue ==
    /\ pending.kind = "none"
    /\ cfQueue > 0
    /\ ~pauseSend
    /\ LET nb == sendBuf + 1
       IN /\ sendBuf' = nb
          /\ pauseSend' = (nb >= SendBufLimit)
          /\ cfQueue' = cfQueue - 1
          /\ UNCHANGED pending

RecvGetCFHeaders ==
    /\ pending.kind = "cfheaders"
    /\ LET nb == sendBuf + (IF FixCFilterOn THEN pending.n ELSE 1)
       IN /\ sendBuf' = nb
          /\ pauseSend' = (nb >= SendBufLimit)
          /\ pending' = NoPend
          /\ UNCHANGED cfQueue

DrainSend ==
    /\ pending.kind = "none"
    /\ sendBuf > 0
    /\ sendBuf' = 0
    /\ pauseSend' = FALSE
    /\ UNCHANGED <<cfQueue, pending>>

SendBlockTxnAct == \E k \in {"blocktxn0", "blocktxn1", "blocktxn6"} : SendBlockTxn(k)
SendGetCFiltersAct == \E n \in 1..MaxCFilters : SendGetCFilters(n)
SendGetCFHeadersAct == \E n \in 1..MaxCFHeaders : SendGetCFHeaders(n)

Next ==
    \/ SendBlockTxnAct
    \/ SendGetCFiltersAct
    \/ SendGetCFHeadersAct
    \/ RecvBlockTxn0
    \/ RecvBlockTxn1
    \/ RecvBlockTxn6
    \/ RecvGetCFilters
    \/ DrainCFQueue
    \/ RecvGetCFHeaders
    \/ DrainSend

Spec == Init /\ [][Next]_vars

DiskOpenOps ==
    IF pending.kind = "blocktxn1" /\ pending'.kind = "none" THEN
        IF FixBlockTxnOn THEN 0 ELSE 1
    ELSE IF pending.kind = "blocktxn6" /\ pending'.kind = "none" THEN 1
    ELSE IF pending.kind = "cfilters" /\ pending'.kind = "none" THEN
        IF FixCFilterOn THEN 1 ELSE pending.n
    ELSE IF pending.kind = "none" /\ cfQueue > cfQueue' THEN 1
    ELSE 0

DiskReadUnits ==
    IF pending.kind = "blocktxn1" /\ pending'.kind = "none" THEN
        IF FixBlockTxnOn THEN 0 ELSE BlockTxs
    ELSE IF pending.kind = "blocktxn6" /\ pending'.kind = "none" THEN BlockTxs
    ELSE IF pending.kind = "cfilters" /\ pending'.kind = "none" THEN
        IF FixCFilterOn THEN 1 ELSE pending.n
    ELSE IF pending.kind = "none" /\ cfQueue > cfQueue' THEN 1
    ELSE IF pending.kind = "cfheaders" /\ pending'.kind = "none" THEN pending.n
    ELSE 0

BlockTxnDiskUnits ==
    IF pending.kind = "blocktxn1" /\ pending'.kind = "none" THEN
        IF FixBlockTxnOn THEN 0 ELSE BlockTxs
    ELSE IF pending.kind = "blocktxn6" /\ pending'.kind = "none" THEN BlockTxs
    ELSE 0

ReplyUnits ==
    IF sendBuf' > sendBuf THEN sendBuf' - sendBuf ELSE 0

SendBufOverflow ==
    IF sendBuf' > SendBufLimit THEN sendBuf' - SendBufLimit ELSE 0

MaxSendBuf == sendBuf
=============================================================================
