---- MODULE m_work_graph ----
EXTENDS Integers
VARIABLES s

Init == s = 0

ToA == s = 0 /\ s' = 1
ToB == s = 0 /\ s' = 3
ToZ == s = 0 /\ s' = 6

A1 == s = 1 /\ s' = 2
A2 == s = 2 /\ s' = 1

B1 == s = 3 /\ s' = 4
B2 == s = 4 /\ s' = 5
B3 == s = 5 /\ s' = 3

Z1 == s = 6 /\ s' = 7
Z2 == s = 7 /\ s' = 6

Next == ToA \/ ToB \/ ToZ \/ A1 \/ A2 \/ B1 \/ B2 \/ B3 \/ Z1 \/ Z2

NextLoop == ToA \/ A1 \/ A2

W ==
  CASE s = 1 /\ s' = 2 -> 3
    [] s = 2 /\ s' = 1 -> 5
    [] s = 3 /\ s' = 4 -> 1
    [] s = 4 /\ s' = 5 -> 2
    [] s = 5 /\ s' = 3 -> 10
    [] OTHER -> 0

C ==
  CASE s = 1 /\ s' = 2 -> 1
    [] s = 2 /\ s' = 1 -> 1
    [] s = 3 /\ s' = 4 -> 0
    [] s = 4 /\ s' = 5 -> 1
    [] s = 5 /\ s' = 3 -> 1
    [] OTHER -> 0
====
