# Multithreaded Bank Simulator

A C program that simulates concurrent account transfers with POSIX threads. It records the order in which transfers ran, replays that order on one thread, and checks that both runs agree on balances and transaction outcomes.

## Run on Linux

Use GCC with pthread support. The test target also requires GNU Make, coreutils and diff.

```sh
make
./build/bank examples/transfers.txt 4
make test
```

The second argument is the number of worker threads. The test runs the [sample](examples/transfers.txt) with 1, 2 and 4 workers and checks the [expected balances and aborted transfers](examples/expected.txt). Timings vary across runs.

## What the sample demonstrates

The first line gives the account count, followed by opening balances and the number of transfers. Each transfer specifies a zero-based source account, destination account and amount. A CHECKPOINT separates groups of transfers and does not count toward the transfer total. The final line gives the fixed credit per account at each intermediate checkpoint.

| Stage | Account 0 | Account 1 | Account 2 | Account 3 |
| --- | ---: | ---: | ---: | ---: |
| Opening balances | 100 | 0 | 50 | 0 |
| First group, before credit | 60 | 40 | 50 | 0 |
| After credit | 70 | 50 | 60 | 10 |
| Final balances | 90 | 30 | 0 | 70 |

The transfer of 60 from account 2 initially fails because only 50 is available. The checkpoint credits 10, so a later retry succeeds. Transfer 3 requests 999 from account 3 and remains unfunded. The simulator reports its zero-based index as aborted.

## Synchronization

- Workers split each group of transfers in round-robin order. They acquire account mutexes in ascending account ID order to prevent circular waits. Transfers involving different accounts can run concurrently.
- A global mutex protects updates to shared bookkeeping. Workers join before the checkpoint routine retries pending transfers until a pass makes no progress.
- The final checkpoint marks unresolved transfers as aborted. It does not issue another credit.
- Serial replay uses the recorded timeline because competing transfers can produce different valid outcomes depending on scheduling. The reported speedup is serial replay time divided by parallel execution time. Thread creation and synchronization can dominate small inputs.

## Files

[bank.c](src/bank.c) contains the simulation and replay logic. [bank.h](src/bank.h) is the supplied coursework header. Its checker and logger are stubs. The simulator performs its own comparison.

Private coursework archive. The assignment prohibits code sharing.
