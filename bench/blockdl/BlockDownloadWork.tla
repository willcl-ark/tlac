-------------------------- MODULE BlockDownloadWork --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS WindowSize, BlockTxs, SkipDupCheckOn, SkipStalledScanOn

VARIABLES tip, inFlight, downloaded, stalled, stallPeerDisc, pendingDup

vars == <<tip, inFlight, downloaded, stalled, stallPeerDisc, pendingDup>>

Heights == 1..WindowSize

Init ==
    /\ tip = 0
    /\ inFlight = {}
    /\ downloaded = {}
    /\ stalled = FALSE
    /\ stallPeerDisc = FALSE
    /\ pendingDup = FALSE

RequestBlock(h) ==
    /\ ~pendingDup
    /\ ~stallPeerDisc
    /\ h \in Heights
    /\ h > tip
    /\ h <= tip + WindowSize
    /\ h \notin inFlight
    /\ h \notin downloaded
    /\ inFlight' = inFlight \cup {h}
    /\ UNCHANGED <<tip, downloaded, stalled, stallPeerDisc, pendingDup>>

DeliverBlock(h) ==
    /\ ~pendingDup
    /\ h \in inFlight
    /\ inFlight' = inFlight \ {h}
    /\ LET nd == downloaded \cup {h}
       IN IF h = tip + 1 THEN
             /\ tip' = tip + 1
             /\ downloaded' = nd \ {h}
             /\ stalled' = FALSE
          ELSE
             /\ downloaded' = nd
             /\ UNCHANGED <<tip, stalled>>
    /\ UNCHANGED <<stallPeerDisc, pendingDup>>

ScanWindow ==
    /\ ~pendingDup
    /\ ~stallPeerDisc
    /\ (tip + 1) \in inFlight
    /\ \A k \in (tip + 1)..WindowSize : k \in inFlight \/ k \in downloaded
    /\ ~(SkipStalledScanOn /\ stalled)
    /\ stalled' = TRUE
    /\ UNCHANGED <<tip, inFlight, downloaded, stallPeerDisc, pendingDup>>

TimeoutStaller ==
    /\ ~pendingDup
    /\ stalled
    /\ ~stallPeerDisc
    /\ stallPeerDisc' = TRUE
    /\ inFlight' = inFlight \ {tip + 1}
    /\ stalled' = FALSE
    /\ UNCHANGED <<tip, downloaded, pendingDup>>

SendDupBlock ==
    /\ ~pendingDup
    /\ tip > 0
    /\ pendingDup' = TRUE
    /\ UNCHANGED <<tip, inFlight, downloaded, stalled, stallPeerDisc>>

RecvDupBlock ==
    /\ pendingDup
    /\ pendingDup' = FALSE
    /\ UNCHANGED <<tip, inFlight, downloaded, stalled, stallPeerDisc>>

RequestBlockAct == \E h \in Heights : RequestBlock(h)
DeliverBlockAct == \E h \in Heights : DeliverBlock(h)

Next ==
    \/ RequestBlockAct
    \/ DeliverBlockAct
    \/ ScanWindow
    \/ TimeoutStaller
    \/ SendDupBlock
    \/ RecvDupBlock

Spec == Init /\ [][Next]_vars

DupCheckBlockWork ==
    IF pendingDup /\ ~pendingDup' THEN
        IF SkipDupCheckOn THEN 1 ELSE BlockTxs
    ELSE 0

WindowScanWork ==
    IF ~pendingDup /\ ~pendingDup' /\ tip' = tip /\ inFlight' = inFlight
       /\ downloaded' = downloaded /\ stallPeerDisc' = stallPeerDisc /\ stalled' = TRUE
    THEN WindowSize - tip ELSE 0

WastedCsMainWork ==
    (IF pendingDup /\ ~pendingDup' /\ ~SkipDupCheckOn THEN BlockTxs ELSE 0)
    + (IF ~pendingDup /\ ~pendingDup' /\ stalled /\ stalled' /\ tip' = tip
          /\ inFlight' = inFlight /\ downloaded' = downloaded /\ ~stallPeerDisc'
       THEN WindowSize - tip ELSE 0)

CsMainBlockWork == DupCheckBlockWork + WindowScanWork

ProgressOrDisc ==
    IF tip' > tip \/ (~stallPeerDisc /\ stallPeerDisc') THEN 1 ELSE 0

InFlightCount == Cardinality(inFlight)
=============================================================================
