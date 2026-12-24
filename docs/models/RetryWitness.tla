---------------------- MODULE RetryWitness ----------------------
EXTENDS OnlineRename
CONSTANTS A, B, P
VARIABLE step
wvars == <<vars, step>>
WInit == Init /\ step = 0
WNext ==
 /\ CASE step = 0 -> Begin(A, "start", P)
       [] step = 1 -> Acquire(A)
       [] step = 2 -> Stage(A)
       [] step = 3 -> Begin(B, "start", P)
       [] step = 4 -> Disconnect(B)
       [] step = 5 -> Disconnect(A)
       [] step = 6 -> Retry(B)
       [] step = 7 -> Acquire(B)
       [] step = 8 -> Stage(B)
       [] step = 9 -> Commit(B)
       [] step = 10 -> LoseAck(B)
       [] step = 11 -> Retry(B)
 /\ step' = step + 1
WSpec == WInit /\ [][WNext]_wvars
NotReached == ~(step = 12 /\ pc[B] = "idle" /\ phase[P] = "active" /\ catalog[P] = "view")
=================================================================
