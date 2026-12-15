---------------------------- MODULE InvOrphan ----------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Peers, Orphans, ParentTxs, RegularTxs, MaxTxReq, MaxOrphLat,
          HaveTxEarlyOn, CapEarlyMode, SkipEmptyOn, VinPerOrphan

VARIABLES orphAnn, txreq, haveParent, pending

vars == <<orphAnn, txreq, haveParent, pending>>

AllTxs == ParentTxs \cup RegularTxs \cup Orphans
NoPending == [p |-> "none", invs |-> {}]

Parents(o) ==
    IF o = "o1" THEN {a \in ParentTxs : a \in {"a1", "a2", "a3", "a4"} /\
        ((VinPerOrphan >= 1 /\ a = "a1") \/ (VinPerOrphan >= 2 /\ a = "a2") \/
         (VinPerOrphan >= 3 /\ a = "a3") \/ (VinPerOrphan >= 4 /\ a = "a4"))}
    ELSE {a \in ParentTxs : a \in {"b1", "b2", "b3", "b4"} /\
        ((VinPerOrphan >= 1 /\ a = "b1") \/ (VinPerOrphan >= 2 /\ a = "b2") \/
         (VinPerOrphan >= 3 /\ a = "b3") \/ (VinPerOrphan >= 4 /\ a = "b4"))}

LatScore(o) == 1 + Cardinality(Parents(o))
TotalOrphLat(oa) ==
    LET active == {o \in Orphans : oa[o] # {}}
    IN Cardinality({<<o, p>> \in Orphans \X Peers : p \in oa[o]})
       + Cardinality({<<o, a>> \in Orphans \X ParentTxs : o \in active /\ a \in Parents(o)})

SkipOrphanEarly(oa, tr, hp, p, o) ==
    \/ (HaveTxEarlyOn /\ p \in oa[o])
    \/ (CapEarlyMode = "full_only" /\ Cardinality(tr[p]) >= MaxTxReq)
    \/ (CapEarlyMode = "conservative" /\ Cardinality(tr[p]) + Cardinality(Parents(o)) > MaxTxReq)
    \/ (SkipEmptyOn /\ Parents(o) \subseteq hp)

ProcessOne(st, p, x) ==
    IF x \in Orphans /\ st.oa[x] # {} THEN
        IF SkipOrphanEarly(st.oa, st.tr, st.hp, p, x) THEN st
        ELSE LET w == Cardinality(Parents(x))
                 miss == Parents(x) \ st.hp
             IN IF miss = {} \/ p \in st.oa[x] \/ Cardinality(st.tr[p]) + Cardinality(miss) > MaxTxReq
                THEN [st EXCEPT !.pw = @ + w, !.iw = @ + w]
                ELSE [st EXCEPT !.oa[x] = @ \cup {p},
                                !.tr[p] = @ \cup miss,
                                !.pw = @ + w,
                                !.iw = @ + w]
    ELSE IF x \notin st.tr[p] /\ Cardinality(st.tr[p]) < MaxTxReq
         THEN [st EXCEPT !.tr[p] = @ \cup {x}, !.iw = @ + 1]
         ELSE [st EXCEPT !.iw = @ + 1]

RECURSIVE ProcessInv(_, _, _)
ProcessInv(st, p, S) ==
    IF S = {} THEN st
    ELSE LET x == CHOOSE y \in S : TRUE
         IN ProcessInv(ProcessOne(st, p, x), p, S \ {x})

Init ==
    /\ orphAnn = [o \in Orphans |-> {}]
    /\ txreq = [p \in Peers |-> {}]
    /\ haveParent = {}
    /\ pending = NoPending

RecvOrphanTx(p, o) ==
    /\ pending.invs = {}
    /\ p \notin orphAnn[o]
    /\ LET miss == Parents(o) \ haveParent
           cands == {p} \cup {q \in Peers : o \in txreq[q]}
           added == {q \in cands : q \notin orphAnn[o] /\ Cardinality(txreq[q]) + Cardinality(miss) <= MaxTxReq}
           oa2 == [orphAnn EXCEPT ![o] = @ \cup added]
       IN /\ miss # {}
          /\ added # {}
          /\ TotalOrphLat(oa2) <= MaxOrphLat
          /\ orphAnn' = oa2
          /\ txreq' = [q \in Peers |-> (IF q \in added THEN txreq[q] \cup miss ELSE txreq[q]) \ {o}]
    /\ UNCHANGED <<haveParent, pending>>

SendInv(p, S) ==
    /\ pending.invs = {}
    /\ S # {}
    /\ pending' = [p |-> p, invs |-> S]
    /\ UNCHANGED <<orphAnn, txreq, haveParent>>

RecvInv ==
    /\ pending.invs # {}
    /\ LET r == ProcessInv([oa |-> orphAnn, tr |-> txreq, hp |-> haveParent, pw |-> 0, iw |-> 0],
                           pending.p, pending.invs)
       IN /\ orphAnn' = r.oa
          /\ txreq' = r.tr
          /\ pending' = NoPending
    /\ UNCHANGED haveParent

ParentArrives(a) ==
    /\ pending.invs = {}
    /\ a \notin haveParent
    /\ haveParent' = haveParent \cup {a}
    /\ txreq' = [p \in Peers |-> txreq[p] \ {a}]
    /\ UNCHANGED <<orphAnn, pending>>

OrphanConsumed(o) ==
    /\ pending.invs = {}
    /\ orphAnn[o] # {}
    /\ Parents(o) \subseteq haveParent
    /\ orphAnn' = [orphAnn EXCEPT ![o] = {}]
    /\ UNCHANGED <<txreq, haveParent, pending>>

DiscPeer(p) ==
    /\ pending.invs = {}
    /\ (txreq[p] # {} \/ \E o \in Orphans : p \in orphAnn[o])
    /\ orphAnn' = [o \in Orphans |-> orphAnn[o] \ {p}]
    /\ txreq' = [txreq EXCEPT ![p] = {}]
    /\ UNCHANGED <<haveParent, pending>>

ForgetReg(r) ==
    /\ pending.invs = {}
    /\ \E p \in Peers : r \in txreq[p]
    /\ txreq' = [p \in Peers |-> txreq[p] \ {r}]
    /\ UNCHANGED <<orphAnn, haveParent, pending>>

RecvOrphanTxAct == \E p \in Peers, o \in Orphans : RecvOrphanTx(p, o)
SendInvAct == \E p \in Peers, S \in (SUBSET (Orphans \cup RegularTxs)) \ {{}} : SendInv(p, S)
ParentArrivesAct == \E a \in ParentTxs : ParentArrives(a)
OrphanConsumedAct == \E o \in Orphans : OrphanConsumed(o)
DiscPeerAct == \E p \in Peers : DiscPeer(p)
ForgetRegAct == \E r \in RegularTxs : ForgetReg(r)

Next ==
    \/ RecvOrphanTxAct
    \/ SendInvAct
    \/ RecvInv
    \/ ParentArrivesAct
    \/ OrphanConsumedAct
    \/ DiscPeerAct
    \/ ForgetRegAct

Spec == Init /\ [][Next]_vars

InvRes ==
    IF pending.invs # {} /\ pending'.invs = {}
    THEN ProcessInv([oa |-> orphAnn, tr |-> txreq, hp |-> haveParent, pw |-> 0, iw |-> 0],
                    pending.p, pending.invs)
    ELSE [oa |-> orphAnn, tr |-> txreq, hp |-> haveParent, pw |-> 0, iw |-> 0]

ParentWork == InvRes.pw
InvScanWork == InvRes.iw
WastedParentWork == IF pending.invs # {} /\ pending'.invs = {} /\ orphAnn' = orphAnn /\ txreq' = txreq
                    THEN InvRes.pw ELSE 0
NetStateChange == IF orphAnn' # orphAnn \/ txreq' # txreq \/ haveParent' # haveParent THEN 1 ELSE 0
PunishDelta == 0
OrphanInputs == Cardinality({<<o, a>> \in Orphans \X ParentTxs : orphAnn[o] # {} /\ a \in Parents(o)})

TxReqBound == \A p \in Peers : Cardinality(txreq[p]) <= MaxTxReq
=============================================================================
