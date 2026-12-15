---- MODULE CmpctBlockCost ----
EXTENDS CmpctBlock

RECURSIVE ScanC(_, _, _, _, _)
ScanC(m, st, seq, fromEx, acc) ==
    IF seq = <<>> THEN [st |-> st, steps |-> acc]
    ELSE LET st2 == Step(m, st, Head(seq), fromEx)
         IN IF EarlyExitOn /\ st2.cnt = Cardinality(SidSet(m))
            THEN [st |-> st2, steps |-> acc + 1]
            ELSE ScanC(m, st2, Tail(seq), fromEx, acc + 1)

WillInit(p) ==
    /\ ~have
    /\ ~(UnsolDropOn /\ entry[p] = "none" /\ p \notin HB)
    /\ ~((Len(inflight) < MaxInflight \/ entry[p] /= "none" \/ ~CapOn) /\ SyncGuardOn /\ entry[p] = "pb")

InitWork(m, p) ==
    IF ~WillInit(p) THEN [mp |-> 0, ex |-> 0, map |-> 0, fill |-> 0, hdr |-> 0]
    ELSE IF Invalid(m) THEN [mp |-> 0, ex |-> 0, map |-> 0, fill |-> 0, hdr |-> 1]
    ELSE IF DupCheckOn /\ Cardinality(SidSet(m)) < Len(m.sids)
         THEN [mp |-> 0, ex |-> 0, map |-> Len(m.sids), fill |-> 0, hdr |-> 1]
    ELSE LET s0 == [src |-> [q \in 1..NPos(m) |-> "none"], tx |-> Avail0(m), cnt |-> 0,
                    seen |-> [q \in 1..NPos(m) |-> {}]]
             r1 == ScanC(m, s0, mempool, FALSE, 0)
             r2 == ScanC(m, r1.st, extra, TRUE, 0)
             miss == Missing(r2.st.tx)
             optBranch == ~(Len(inflight) < MaxInflight \/ entry[p] /= "none" \/ ~CapOn)
             fill == IF miss = <<>> THEN Len(r2.st.tx)
                     ELSE IF optBranch THEN 1
                     ELSE 0
         IN [mp |-> r1.steps, ex |-> r2.steps, map |-> Len(m.sids), fill |-> fill, hdr |-> 1]

PoppedPeers == {p \in Peers : Len(toNode'[p]) < Len(toNode[p])}

MsgWork ==
    IF PoppedPeers = {} THEN [mp |-> 0, ex |-> 0, map |-> 0, fill |-> 0, hdr |-> 0]
    ELSE LET p == CHOOSE q \in PoppedPeers : TRUE
             m == Head(toNode[p])
         IN IF m.type = "cmpct" THEN InitWork(m, p)
            ELSE IF m.type = "blocktxn" THEN
                IF entry[p] = "pb" /\ pb[p].hdr THEN
                    IF Len(m.txs) = Len(Missing(pb[p].av))
                    THEN [mp |-> 0, ex |-> 0, map |-> 0, fill |-> Len(pb[p].av), hdr |-> 0]
                    ELSE [mp |-> 0, ex |-> 0, map |-> 0, fill |-> 1, hdr |-> 0]
                ELSE [mp |-> 0, ex |-> 0, map |-> 0, fill |-> 0, hdr |-> 0]
            ELSE IF m.type = "block" THEN
                [mp |-> 0, ex |-> 0, map |-> 0, fill |-> Len(m.txs), hdr |-> 1]
            ELSE [mp |-> 0, ex |-> 0, map |-> 0, fill |-> 0, hdr |-> 0]

MpScanWork == MsgWork.mp
ExScanWork == MsgWork.ex
FillWork == MsgWork.fill
CsMainWork == MsgWork.hdr + MsgWork.map + MsgWork.mp + MsgWork.ex + MsgWork.fill
UnpunishedWork == IF punished' = punished THEN CsMainWork ELSE 0
PunishDelta == Cardinality(punished') - Cardinality(punished)
InflightSize == Len(inflight)

RecvCmpctAct == \E p \in Peers : RecvCmpct(p)
RecvBlockTxnAct == \E p \in Peers : RecvBlockTxn(p)
RecvBlockAct == \E p \in Peers : RecvBlock(p)
HbAnnounceAct == \E p \in Peers : HbAnnounce(p)
ServeAct == \E p \in Peers : Serve(p)
AdvSendAct == \E p \in Peers : AdvSend(p)
FetchBlockAct == \E p \in Peers : FetchBlock(p)
RequestAct == \E p \in Peers, k \in {"cmpct", "block"} : Request(p, k)
MpAddAct == \E t \in PoolTxs : MpAdd(t)
MpDelAct == \E t \in PoolTxs : MpDel(t)
ExAddAct == \E t \in PoolTxs : ExAdd(t)

NextCost ==
    \/ RecvCmpctAct
    \/ RecvBlockTxnAct
    \/ RecvBlockAct
    \/ HbAnnounceAct
    \/ ServeAct
    \/ AdvSendAct
    \/ FetchBlockAct
    \/ RequestAct
    \/ MpAddAct
    \/ MpDelAct
    \/ ExAddAct

SpecCost == Init /\ [][NextCost]_vars
====
