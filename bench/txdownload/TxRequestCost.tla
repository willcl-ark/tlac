---------------------------- MODULE TxRequestCost ----------------------------
EXTENDS TxRequest

TotalAnn == Cardinality({k \in Keys : ann[k].st # "-"})
WaitingAnn == Cardinality({k \in Keys : ann[k].st \in {"D", "Q"}})

ChangedKeys == {k \in Keys : ann[k].st # ann'[k].st}
Changed == Cardinality(ChangedKeys)
Erased == Cardinality({k \in Keys : ann[k].st # "-" /\ ann'[k].st = "-"})
Added == Cardinality({k \in Keys : ann[k].st = "-" /\ ann'[k].st # "-"})

ExtraDiscMod == Cardinality({k \in Keys :
    /\ ann[k].st \in {"D", "R", "B", "Q"}
    /\ ann'[k].st = "-"
    /\ \E q \in Peers : ann'[<<q, k[2]>>].st # "-"})

ExtraPromoteMod == IF phase = "fwd" /\ \E k \in Keys : ann[k].st = "D" /\ ann'[k].st = "B"
                   THEN 1 ELSE 0

IdxOps == Changed + ExtraDiscMod + ExtraPromoteMod

DelAllOps == IF Erased > 0 /\ \E h \in Hashes :
                    (\E p \in Peers : ann[<<p, h>>].st # "-") /\ (\A p \in Peers : ann'[<<p, h>>].st = "-")
             THEN Erased ELSE 0

PeerMsg == IF phase = "idle" /\ phase' = "idle" /\ (Added > 0 \/ Erased > 0 \/ (Changed > 0 /\ ~\E k \in Keys : ann'[k].st = "Q" /\ ann[k].st # "Q"))
           THEN 1 ELSE 0

InvAct == \E p \in Peers, h \in Hashes, pref \in BOOLEAN, d \in Delays : Inv(p, h, pref, d)
DiscAct == \E p \in Peers : Disc(p)
GetReqAct == \E p \in Peers : GetReq(p)
ForgetAct == \E h \in Hashes : Forget(h)
RespAct == \E p \in Peers, h \in Hashes : Resp(p, h)
ArbReqAct == \E p \in Peers, h \in Hashes : ArbReq(p, h)

NextCost ==
    \/ InvAct
    \/ DiscAct
    \/ GetReqAct
    \/ ForgetAct
    \/ RespAct
    \/ ArbReqAct
    \/ Tick
    \/ Back
    \/ Fwd
    \/ BackStep
    \/ Pick

SpecCost == Init /\ [][NextCost]_vars
=============================================================================
