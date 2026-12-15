--------------------------- MODULE TxRequestScaleH ---------------------------
EXTENDS TxRequestCost

InitFixedRank ==
    /\ ann = [k \in Keys |-> None]
    /\ now = 0
    /\ rank = [h \in Hashes |-> [p \in Peers |-> IF p = CHOOSE q \in Peers : TRUE THEN 1 ELSE 2]]
    /\ phase = "idle" /\ gp = CHOOSE p \in Peers : TRUE
    /\ everReq = {}
    /\ bad = FALSE

InvNoPref == \E p \in Peers, h \in Hashes, d \in Delays : Inv(p, h, FALSE, d)

NextScaleH ==
    \/ InvNoPref
    \/ DiscAct
    \/ GetReqAct
    \/ ForgetAct
    \/ RespAct
    \/ Tick
    \/ Fwd
    \/ BackStep
    \/ Pick

SpecScaleH == InitFixedRank /\ [][NextScaleH]_vars
=============================================================================
