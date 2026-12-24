-------------------- MODULE LifecycleWitness --------------------
EXTENDS OnlineRename
CONSTANTS A, B, P, Q, Scenario
VARIABLE step
wvars == <<vars, step>>
WInit == Init /\ step = 0
CleanupNext == CASE step = 0 -> Begin(A, "start", P)
 [] step = 1 -> Acquire(A) [] step = 2 -> Stage(A) [] step = 3 -> Commit(A)
 [] step = 4 -> Acknowledge(A) [] step = 5 -> Begin(A, "complete", P)
 [] step = 6 -> Acquire(A) [] step = 7 -> Stage(A) [] step = 8 -> Commit(A)
 [] step = 9 -> Acknowledge(A) [] step = 10 -> Begin(A, "cleanup", P)
 [] step = 11 -> Acquire(A) [] step = 12 -> Stage(A) [] step = 13 -> Commit(A)
 [] step = 14 -> Begin(B, "start", Q) [] step = 15 -> Acquire(B)
 [] step = 16 -> Stage(B) [] step = 17 -> Commit(B)
RollbackNext == CASE step = 0 -> Begin(A, "start", P)
 [] step = 1 -> Acquire(A) [] step = 2 -> Stage(A) [] step = 3 -> Commit(A)
 [] step = 4 -> Acknowledge(A) [] step = 5 -> Begin(B, "rollback", P)
 [] step = 6 -> Acquire(B) [] step = 7 -> Stage(B) [] step = 8 -> Commit(B)
 [] step = 9 -> LoseAck(B) [] step = 10 -> Begin(A, "cleanup", P)
 [] step = 11 -> Acquire(A) [] step = 12 -> Stage(A) [] step = 13 -> Commit(A)
 [] step = 14 -> Retry(B)
WNext == /\ IF Scenario = "cleanup" THEN CleanupNext ELSE RollbackNext
         /\ step' = step + 1
WSpec == WInit /\ [][WNext]_wvars
NotReached == IF Scenario = "cleanup"
 THEN ~(step = 18 /\ phase[P] = "cleaned" /\ catalog[P] = "renamed"
        /\ phase[Q] = "active" /\ catalog[Q] = "view")
 ELSE ~(step = 15 /\ phase[P] = "cleaned" /\ catalog[P] = "old"
        /\ P \in everRolledBack /\ pc[B] = "idle")
=================================================================
