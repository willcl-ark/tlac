-------------------------- MODULE HeadersSyncWork --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS BatchSize, MinWork, RedownloadBuf, PunishAbortOn, SkipKnownCsMainOn

VARIABLES syncState, presyncWork, redlWork, bufLen, punished, seenKnown, pending

vars == <<syncState, presyncWork, redlWork, bufLen, punished, seenKnown, pending>>

NoPend == [kind |-> "none", full |-> FALSE, bad |-> FALSE]

Init ==
    /\ syncState = "none"
    /\ presyncWork = 0
    /\ redlWork = 0
    /\ bufLen = 0
    /\ punished = FALSE
    /\ seenKnown = FALSE
    /\ pending = NoPend

SendHeaders(kind, full, bad) ==
    /\ pending.kind = "none"
    /\ ~punished
    /\ kind \in {"known", "lowwork"}
    /\ (kind = "known" => ~bad)
    /\ pending' = [kind |-> kind, full |-> full, bad |-> bad]
    /\ UNCHANGED <<syncState, presyncWork, redlWork, bufLen, punished, seenKnown>>

RecvKnown ==
    /\ pending.kind = "known"
    /\ seenKnown' = TRUE
    /\ pending' = NoPend
    /\ UNCHANGED <<syncState, presyncWork, redlWork, bufLen, punished>>

RecvLowWork ==
    /\ pending.kind = "lowwork"
    /\ IF syncState = "none" THEN
          IF ~pending.full THEN
             /\ punished' = PunishAbortOn
             /\ UNCHANGED <<syncState, presyncWork, redlWork, bufLen>>
          ELSE IF pending.bad THEN
             /\ punished' = PunishAbortOn
             /\ UNCHANGED <<syncState, presyncWork, redlWork, bufLen>>
          ELSE IF BatchSize >= MinWork THEN
             /\ syncState' = "redownload"
             /\ presyncWork' = BatchSize
             /\ redlWork' = 0
             /\ bufLen' = 0
             /\ UNCHANGED punished
          ELSE
             /\ syncState' = "presync"
             /\ presyncWork' = BatchSize
             /\ UNCHANGED <<redlWork, bufLen, punished>>
       ELSE IF syncState = "presync" THEN
          IF pending.bad THEN
             /\ syncState' = "none"
             /\ presyncWork' = 0
             /\ punished' = PunishAbortOn
             /\ UNCHANGED <<redlWork, bufLen>>
          ELSE LET nw == presyncWork + BatchSize
               IN IF nw >= MinWork THEN
                     /\ syncState' = "redownload"
                     /\ presyncWork' = nw
                     /\ redlWork' = 0
                     /\ bufLen' = 0
                     /\ UNCHANGED punished
                  ELSE IF ~pending.full THEN
                     /\ syncState' = "none"
                     /\ presyncWork' = 0
                     /\ punished' = PunishAbortOn
                     /\ UNCHANGED <<redlWork, bufLen>>
                  ELSE
                     /\ presyncWork' = nw
                     /\ UNCHANGED <<syncState, redlWork, bufLen, punished>>
       ELSE
          IF pending.bad THEN
             /\ syncState' = "none"
             /\ presyncWork' = 0
             /\ redlWork' = 0
             /\ bufLen' = 0
             /\ punished' = PunishAbortOn
          ELSE LET nr == redlWork + BatchSize
                   nb == bufLen + BatchSize
               IN IF nr >= presyncWork THEN
                     /\ syncState' = "none"
                     /\ presyncWork' = 0
                     /\ redlWork' = 0
                     /\ bufLen' = 0
                     /\ UNCHANGED punished
                  ELSE IF ~pending.full THEN
                     /\ syncState' = "none"
                     /\ presyncWork' = 0
                     /\ redlWork' = 0
                     /\ bufLen' = 0
                     /\ punished' = PunishAbortOn
                  ELSE
                     /\ redlWork' = nr
                     /\ bufLen' = IF nb > RedownloadBuf THEN RedownloadBuf ELSE nb
                     /\ UNCHANGED <<syncState, presyncWork, punished>>
    /\ pending' = NoPend
    /\ UNCHANGED seenKnown

SendHeadersAct == \E k \in {"known", "lowwork"}, f \in BOOLEAN, b \in BOOLEAN : SendHeaders(k, f, b)

Next ==
    \/ SendHeadersAct
    \/ RecvKnown
    \/ RecvLowWork

Spec == Init /\ [][Next]_vars

HeaderHashWork ==
    IF pending.kind = "none" \/ pending'.kind # "none" THEN 0
    ELSE IF pending.kind = "known" THEN
        IF SkipKnownCsMainOn /\ seenKnown THEN 2 * BatchSize ELSE 3 * BatchSize
    ELSE IF pending.full THEN 2 * BatchSize ELSE BatchSize

CsMainHdrWork ==
    IF pending.kind = "none" \/ pending'.kind # "none" THEN 0
    ELSE IF pending.kind = "known" THEN
        IF SkipKnownCsMainOn /\ seenKnown THEN 1 ELSE BatchSize
    ELSE IF syncState = "redownload" /\ ~pending.bad /\ (redlWork + BatchSize >= presyncWork) THEN
        bufLen + BatchSize
    ELSE IF syncState = "redownload" /\ ~pending.bad /\ pending.full /\ (bufLen + BatchSize > RedownloadBuf) THEN
        (bufLen + BatchSize) - RedownloadBuf
    ELSE 0

SyncWork ==
    IF pending.kind = "lowwork" /\ pending'.kind = "none" /\ (syncState # "none" \/ pending.full)
    THEN BatchSize ELSE 0

TotalHdrWork == HeaderHashWork + SyncWork

WastedHdrWork ==
    IF pending.kind = "none" \/ pending'.kind # "none" THEN 0
    ELSE IF pending.kind = "known" THEN
        IF SkipKnownCsMainOn /\ seenKnown THEN 0 ELSE BatchSize
    ELSE IF pending.bad THEN
        BatchSize
    ELSE IF ~pending.full /\ ~(syncState = "presync" /\ presyncWork + BatchSize >= MinWork)
            /\ ~(syncState = "redownload" /\ redlWork + BatchSize >= presyncWork) THEN
        BatchSize
    ELSE 0

PunishDelta == IF ~punished /\ punished' THEN 1 ELSE 0
SyncCompleteDelta ==
    IF syncState = "redownload" /\ syncState' = "none" /\ ~pending.bad /\ (redlWork + BatchSize >= presyncWork)
    THEN 1 ELSE 0
ProgressOrPunish == PunishDelta + SyncCompleteDelta
SyncBuf == bufLen
=============================================================================
