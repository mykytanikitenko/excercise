# Notes

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | | | |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

## Part 2: Performance

Machine (CPU and core count): 11th Gen Intel(R) Core(TM) i9-11950H @ 2.60GHz, 16 logical cores

| Bench | Before | After |
|-------|--------|-------|
| acquire_release/1  | 779 ns · 1.28 Melem/s | 694 ns · 1.44 Melem/s |
| acquire_release/4  | 1.44 µs · 2.77 Melem/s | 3.04 µs · 1.32 Melem/s |
| acquire_release/16 | 4.78 µs · 3.35 Melem/s | 10.79 µs · 1.48 Melem/s |

Changes, and why each one helps (or didn't):

-

Selection policy, and why:

## Part 3: Waiting for a slot

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

## Before shipping, I would still want

-
