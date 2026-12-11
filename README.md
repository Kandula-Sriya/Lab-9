# Lab 9 – Multi-threading with Go

A banking simulation showing goroutines, channels, `sync.Mutex` and `sync.WaitGroup`.

## Run

```bash
go version
go run bank.go basic      # Part 1 – plain functions, no concurrency
go run bank.go race       # Part 2 – goroutines without Mutex (race condition)
go run bank.go channel    # Part 3 – channel + single transaction processor
go run bank.go mutex      # Part 4 – goroutines with Mutex + WaitGroup
go run bank.go bonus      # Part 5 – deposit() + third transaction
go run bank.go            # all parts

go run -race bank.go race    # race detector reports WARNING: DATA RACE
go run -race bank.go mutex   # race detector reports nothing
```

## Screenshots

| File | Shows |
|------|-------|
| `screenshots/1-race-condition.png` | `go run bank.go race`: incorrect balance |
| `screenshots/2-mutex.png` | `go run bank.go mutex`: correct balance |
| `screenshots/3-channel.png` | `go run bank.go channel`: processor output |
| `screenshots/4-bonus.png` | `go run bank.go bonus`: deposit + third transaction |
| `screenshots/5-race-detector.png` | `go run -race bank.go race`: data race warnings |

## Observations: with vs. without Mutex

**Without a Mutex**, `withdraw()` reads the balance, waits while it "processes", and then writes the new value. When the Phone Transfer (700) and the ATM Withdrawal (500) run at the same time, both goroutines read 1000 before either one writes. Both pass the funds check, so the bank pays out 1200 from a 1000 account, and whichever goroutine writes last overwrites the other's update (a *lost update*). The final balance changes from run to run. In the stress test, 100 goroutines each withdraw 10 and the balance should end at 0, but it ends at 990 because 99 updates are lost. `go run -race` flags these as `DATA RACE`.

**With a Mutex**, the check and the update happen as one locked step, so only one goroutine can touch the balance at a time. One withdrawal is approved and the other is correctly declined. The stress test always ends at exactly 0, and the race detector reports nothing. `WaitGroup.Wait()` makes `main` wait for every goroutine to finish before it prints the result. Without it, the program could exit or read the balance before the transactions complete.

**With channels**, no goroutine touches the balances directly. Each one sends a `Transaction{Amount, Source, CustomerID}` to a channel, and a single processor goroutine applies every double-entry update (`customerBalance -= amount`, `bankBalance += amount`). Only one goroutine owns the data, so no lock is needed, and customer + bank always adds up to 1000. Real banking systems centralize ledger updates in the same way.

**Trade-off:** the Mutex runs the transactions one after another, so it is slightly slower, but the results are always correct.
