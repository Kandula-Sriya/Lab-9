# Lab 9 – Multi-threading with Go

A banking simulation in Go that uses goroutines, channels, `sync.Mutex` and `sync.WaitGroup`.

## How to run

```bash
go run bank.go              # run every part in order
go run bank.go sequential   # Part 1 – plain functions
go run bank.go race         # Part 2 – goroutines without mutex (race condition)
go run bank.go channel      # Part 3 – channel + single transaction processor
go run bank.go mutex        # Part 4 – goroutines with mutex + WaitGroup
go run bank.go bonus        # Part 5 – deposit() + third transaction (Online Purchase, Salary Deposit)
go run bank.go compare      # stress test, with vs without mutex

go run -race bank.go race   # Go race detector reports a DATA RACE
go run -race bank.go mutex  # no race reported
```

## Screenshots

| File | Shows |
|---|---|
| `screenshots/1_race_condition.png` | `go run bank.go race`: the balance ends at **-$200** |
| `screenshots/2_mutex.png` | `go run bank.go mutex`: one withdrawal is declined and the balance is never negative |
| `screenshots/3_channel.png` | `go run bank.go channel`: the processor confirms or declines each request and the ledger balances |
| `screenshots/4_bonus.png` | `go run bank.go bonus`: deposit plus three withdrawals |
| `screenshots/5_compare.png` | `go run bank.go compare`: lost updates without the mutex |
| `screenshots/6_race_detector.png` | `go run -race bank.go race`: the `WARNING: DATA RACE` output |

## Observations: with and without the mutex

**Without the mutex**, the Phone Transfer ($700) and ATM Withdrawal ($500) goroutines both read the balance of $1000 before either one writes. Both pass the `balance >= amount` check, so both withdrawals go through and the account ends at **-$200**. That is an overdraft that should never happen. The bug is a *check-then-act* race: the check and the update are two separate steps, and the other goroutine can run in between them. The stress test shows a second kind of race, the *lost update*. In that test, 1000 deposits and 1000 withdrawals of $1 should leave the balance at $1000. Instead it ends at a different number on each run, because `balance = balance ± 1` is a read-modify-write and concurrent writes overwrite each other. Running `go run -race` flags the unsafe code with `WARNING: DATA RACE`.

**With the mutex**, only one goroutine at a time can be inside the check-and-update section. Whichever transaction gets the lock first completes. The second one sees the updated balance and is declined for insufficient funds. The final balance is always correct ($300 or $500, depending on which goroutine wins), and the race detector reports nothing. The `WaitGroup` makes `main` wait until every goroutine has finished, so the final balance is printed only after all transactions are done.

**With channels**, goroutines never touch the balances. They only send `Transaction{Amount, Source, CustomerID}` requests. A single processor goroutine owns the ledger and applies every double entry (`customerBalance -= amount; bankBalance += amount`). Because only one goroutine ever writes, no lock is needed, and customer + bank always adds up to the starting total. Real banking systems work the same way: ledger updates go through one central place. This fits Go's motto: *"Don't communicate by sharing memory; share memory by communicating."*

The order of transactions changes from run to run in every concurrent version, because the scheduler decides which goroutine runs first. Correctness should never depend on that order. The mutex and the channel both make sure it doesn't.

## Connection to lecture (Topic K – Multi-Threaded Programming)

The lecture's `Account.withdraw` example (slides 24–25) has the same bug as `withdrawUnsafe`. Two threads both pass `amount <= balance` before either one updates the balance. The slides fix it by making `withdraw` a `synchronized` method so that it runs atomically (slides 26–28). Here is how the Java ideas carry over to Go:

| Java (lecture) | Go (this lab) |
|---|---|
| `Thread` / `Runnable`, `start()` | `go func()`, a goroutine (managed by the Go runtime rather than the JVM) |
| `join()`, waiting for a thread to finish | `sync.WaitGroup`: `Add()`, `Done()`, `Wait()` |
| `synchronized` method or block (object lock) | `mu.Lock()` / `defer mu.Unlock()` around the check-then-act section |
| `sleep()`, the non-runnable state | `time.Sleep()`, used here to widen the race window |
| Threads communicating through shared variables | Goroutines communicating through a **channel** (`chan Transaction`) to a single ledger processor |
| Nondeterministic order of thread execution | The order of transactions changes on every run |
