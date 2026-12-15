-------------------------- MODULE TxOrphanage1P1C --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Peers, Parents, Children, NonChildren, VinPerOrph, MaxOrph,
          SkipScannedParentOn

VARIABLES orphAnn, reconsParent, triedPkg, scannedParent, pendingTx

vars == <<orphAnn, reconsParent, triedPkg, scannedParent, pendingTx>>

AllOrphs == Children \cup NonChildren
NoPending == [p |-> "none", tx |-> "none"]

OrphVin(o) == IF o \in Children THEN 1 ELSE VinPerOrph

Init ==
    /\ orphAnn = [p \in Peers |-> {}]
    /\ reconsParent = {}
    /\ triedPkg = {}
    /\ scannedParent = [p \in Peers |-> {}]
    /\ pendingTx = NoPending

AddOrphan(p, o) ==
    /\ pendingTx.tx = "none"
    /\ o \notin orphAnn[p]
    /\ Cardinality(orphAnn[p]) < MaxOrph
    /\ orphAnn' = [orphAnn EXCEPT ![p] = @ \cup {o}]
    /\ scannedParent' = [scannedParent EXCEPT ![p] = {}]
    /\ UNCHANGED <<reconsParent, triedPkg, pendingTx>>

SendParentTx(p, a) ==
    /\ pendingTx.tx = "none"
    /\ pendingTx' = [p |-> p, tx |-> a]
    /\ UNCHANGED <<orphAnn, reconsParent, triedPkg, scannedParent>>

FindMatch(p, a) ==
    {c \in orphAnn[p] \cap Children : <<a, c>> \notin triedPkg}

WillScan(p, a) ==
    ~(SkipScannedParentOn /\ a \in scannedParent[p])

RecvParentTx ==
    /\ pendingTx.tx # "none"
    /\ LET p == pendingTx.p
           a == pendingTx.tx
       IN /\ reconsParent' = reconsParent \cup {a}
          /\ IF a \in reconsParent /\ ~WillScan(p, a) THEN
                /\ UNCHANGED <<orphAnn, triedPkg, scannedParent>>
             ELSE LET matches == FindMatch(p, a)
                  IN IF matches # {} THEN
                        LET c == CHOOSE x \in matches : TRUE
                        IN /\ triedPkg' = triedPkg \cup {<<a, c>>}
                           /\ scannedParent' = scannedParent
                           /\ UNCHANGED orphAnn
                     ELSE
                        /\ triedPkg' = triedPkg
                        /\ scannedParent' = [scannedParent EXCEPT ![p] = @ \cup {a}]
                        /\ UNCHANGED orphAnn
          /\ pendingTx' = NoPending

DiscPeer(p) ==
    /\ pendingTx.tx = "none"
    /\ orphAnn[p] # {}
    /\ orphAnn' = [orphAnn EXCEPT ![p] = {}]
    /\ scannedParent' = [scannedParent EXCEPT ![p] = {}]
    /\ UNCHANGED <<reconsParent, triedPkg, pendingTx>>

AddOrphanAct == \E p \in Peers, o \in AllOrphs : AddOrphan(p, o)
SendParentTxAct == \E p \in Peers, a \in Parents : SendParentTx(p, a)
DiscPeerAct == \E p \in Peers : DiscPeer(p)

Next ==
    \/ AddOrphanAct
    \/ SendParentTxAct
    \/ RecvParentTx
    \/ DiscPeerAct

Spec == Init /\ [][Next]_vars

DidScan ==
    pendingTx.tx # "none" /\ pendingTx'.tx = "none" /\ WillScan(pendingTx.p, pendingTx.tx)

VinScanWork ==
    IF ~DidScan THEN 0
    ELSE LET p == pendingTx.p
             nCh == Cardinality(orphAnn[p] \cap Children)
             nNon == Cardinality(orphAnn[p] \cap NonChildren)
         IN nCh + nNon * VinPerOrph

PkgHashWork ==
    IF ~DidScan THEN 0
    ELSE LET p == pendingTx.p
             a == pendingTx.tx
             ch == orphAnn[p] \cap Children
             triedCh == {c \in ch : <<a, c>> \in triedPkg}
             untried == ch \ triedCh
         IN Cardinality(triedCh) + (IF untried # {} THEN 1 ELSE 0)

Total1P1CWork == VinScanWork + PkgHashWork
Wasted1P1CWork == IF DidScan /\ triedPkg' = triedPkg /\ reconsParent' = reconsParent
                  THEN Total1P1CWork ELSE 0
NetStateChange == IF orphAnn' # orphAnn \/ reconsParent' # reconsParent \/ triedPkg' # triedPkg THEN 1 ELSE 0
OrphCount == Cardinality(UNION {orphAnn[p] : p \in Peers})
=============================================================================
