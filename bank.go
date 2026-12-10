// Lab 9 - Multi-threading with Go
// Banking simulation: goroutines, channels, sync.Mutex, sync.WaitGroup.
//
// Run one part at a time (handy for screenshots):
//
//	go run bank.go sequential   // Part 1: plain functions, no concurrency
//	go run bank.go race         // Part 2: goroutines WITHOUT mutex  -> Screenshot #1
//	go run bank.go mutex        // Part 4: goroutines WITH mutex     -> Screenshot #2
//	go run bank.go channel      // Part 3: channel + ledger processor -> Screenshot #3
//	go run bank.go bonus        // Part 5: deposit() + third transaction
//	go run bank.go compare      // Part 5: stress test, with vs without mutex
//	go run bank.go              // runs everything in order
//
// Race detector: go run -race bank.go race
package main

import (
	"fmt"
	"os"
	"sync"
	"time"
)

const startingBalance = 1000

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

var (
	balance     int        // customer account balance (shared resource)
	bankBalance int        // bank's cash/ledger account (other side of double entry)
	mu          sync.Mutex // protects balance and bankBalance
)

func resetBalances() {
	balance = startingBalance
	bankBalance = 0
}

// ---------------------------------------------------------------------------
// Part 1 - Basic functions (no concurrency)
// ---------------------------------------------------------------------------

// withdraw reduces the user's balance by amount if funds are available.
func withdraw(amount int, source string) {
	if balance >= amount {
		balance -= amount
		fmt.Printf("  [%s] withdrew $%d -> balance: $%d\n", source, amount, balance)
	} else {
		fmt.Printf("  [%s] DECLINED $%d (insufficient funds, balance: $%d)\n", source, amount, balance)
	}
}

func runSequential() {
	header("PART 1: Sequential withdrawals (no goroutines)")
	resetBalances()
	fmt.Printf("  Starting balance: $%d\n", balance)
	withdraw(700, "Phone Transfer")
	withdraw(500, "ATM Withdrawal")
	fmt.Printf("  Final balance: $%d  (correct: one transaction declined)\n", balance)
}

// ---------------------------------------------------------------------------
// Part 2 - Goroutines WITHOUT synchronization (race condition)
// ---------------------------------------------------------------------------

// withdrawUnsafe is a check-then-act withdrawal with no lock.
// The short sleep models real-world latency (fraud check, network call)
// between reading the balance and writing it, which widens the race window.
func withdrawUnsafe(amount int, source string, wg *sync.WaitGroup) {
	defer wg.Done()
	if balance >= amount { // both goroutines see $1000 here
		fmt.Printf("  [%s] sees balance $%d, approving $%d...\n", source, balance, amount)
		time.Sleep(50 * time.Millisecond) // processing delay
		balance -= amount
		fmt.Printf("  [%s] withdrew $%d -> balance: $%d\n", source, amount, balance)
	} else {
		fmt.Printf("  [%s] DECLINED $%d (balance: $%d)\n", source, amount, balance)
	}
}

func runRace() {
	header("PART 2: Concurrent withdrawals WITHOUT mutex (race condition)")
	resetBalances()
	fmt.Printf("  Starting balance: $%d\n", balance)

	var wg sync.WaitGroup
	wg.Add(2)
	go withdrawUnsafe(700, "Phone Transfer", &wg)
	go withdrawUnsafe(500, "ATM Withdrawal", &wg)
	wg.Wait()

	fmt.Printf("  Final balance: $%d", balance)
	if balance < 0 {
		fmt.Printf("  <-- INCORRECT! Account overdrawn: both withdrawals were approved.\n")
	} else {
		fmt.Println()
	}
}

// ---------------------------------------------------------------------------
// Part 3 - Channels: centralized double-entry transaction processor
// ---------------------------------------------------------------------------

// Transaction is a request sent to the processor instead of touching balances directly.
type Transaction struct {
	Amount     int
	Source     string // ATM, Phone, Online, Payroll...
	CustomerID string
	Type       string // "withdraw" or "deposit"
}

// processor is the ONLY goroutine that modifies the ledger, so no lock is needed.
// Double entry: every withdrawal debits the customer and credits the bank (and
// the reverse for deposits), so customer + bank always equals the starting total.
func processor(txns <-chan Transaction, done chan<- struct{}) {
	for t := range txns {
		switch t.Type {
		case "withdraw":
			if balance >= t.Amount {
				balance -= t.Amount     // debit customer
				bankBalance += t.Amount // credit bank
				fmt.Printf("  CONFIRMED  %-15s cust=%s  withdraw $%-4d | customer: $%-5d bank: $%-5d\n",
					t.Source, t.CustomerID, t.Amount, balance, bankBalance)
			} else {
				fmt.Printf("  DECLINED   %-15s cust=%s  withdraw $%-4d | insufficient funds (customer: $%d)\n",
					t.Source, t.CustomerID, t.Amount, balance)
			}
		case "deposit":
			balance += t.Amount
			bankBalance -= t.Amount
			fmt.Printf("  CONFIRMED  %-15s cust=%s  deposit  $%-4d | customer: $%-5d bank: $%-5d\n",
				t.Source, t.CustomerID, t.Amount, balance, bankBalance)
		}
	}
	close(done)
}

func runChannel() {
	header("PART 3: Channels - single transaction processor (double-entry ledger)")
	resetBalances()
	fmt.Printf("  Starting -> customer: $%d, bank: $%d\n", balance, bankBalance)

	txns := make(chan Transaction)
	done := make(chan struct{})
	go processor(txns, done)

	// Each "client" goroutine just submits a request to the channel.
	var wg sync.WaitGroup
	requests := []Transaction{
		{700, "Phone Transfer", "C1001", "withdraw"},
		{500, "ATM Withdrawal", "C1001", "withdraw"},
	}
	for _, r := range requests {
		wg.Add(1)
		go func(t Transaction) {
			defer wg.Done()
			txns <- t
		}(r)
	}
	wg.Wait()
	close(txns) // no more requests
	<-done      // wait for processor to finish

	fmt.Printf("  Final -> customer: $%d, bank: $%d, total: $%d (ledger balanced)\n",
		balance, bankBalance, balance+bankBalance)
}

// ---------------------------------------------------------------------------
// Part 4 - Fix with sync.Mutex + sync.WaitGroup
// ---------------------------------------------------------------------------

// withdrawSafe holds the lock for the whole check-then-act sequence.
func withdrawSafe(amount int, source string, wg *sync.WaitGroup) {
	defer wg.Done()
	mu.Lock()
	defer mu.Unlock()

	if balance >= amount {
		fmt.Printf("  [%s] sees balance $%d, approving $%d...\n", source, balance, amount)
		time.Sleep(50 * time.Millisecond) // same delay as the unsafe version
		balance -= amount
		bankBalance += amount
		fmt.Printf("  [%s] withdrew $%d -> balance: $%d\n", source, amount, balance)
	} else {
		fmt.Printf("  [%s] DECLINED $%d (insufficient funds, balance: $%d)\n", source, amount, balance)
	}
}

func runMutex() {
	header("PART 4: Concurrent withdrawals WITH mutex + WaitGroup")
	resetBalances()
	fmt.Printf("  Starting balance: $%d\n", balance)

	var wg sync.WaitGroup
	wg.Add(2)
	go withdrawSafe(700, "Phone Transfer", &wg)
	go withdrawSafe(500, "ATM Withdrawal", &wg)
	wg.Wait() // make sure both goroutines finish before printing

	fmt.Printf("  Final balance: $%d  <-- CORRECT: never overdrawn\n", balance)
}

// ---------------------------------------------------------------------------
// Part 5 - Bonus: deposit() + third transaction
// ---------------------------------------------------------------------------

// deposit adds money to the account; safe to run as a goroutine.
func deposit(amount int, source string, wg *sync.WaitGroup) {
	defer wg.Done()
	mu.Lock()
	defer mu.Unlock()
	balance += amount
	bankBalance -= amount
	fmt.Printf("  [%s] deposited $%d -> balance: $%d\n", source, amount, balance)
}

func runBonus() {
	header("PART 5 (Bonus): deposit() + third transaction, all concurrent with mutex")
	resetBalances()
	fmt.Printf("  Starting balance: $%d\n", balance)

	var wg sync.WaitGroup
	wg.Add(4)
	go withdrawSafe(700, "Phone Transfer", &wg)
	go withdrawSafe(500, "ATM Withdrawal", &wg)
	go withdrawSafe(300, "Online Purchase", &wg)
	go deposit(1200, "Salary Deposit", &wg)
	wg.Wait()

	fmt.Printf("  Final balance: $%d (order varies run to run; balance never goes negative)\n", balance)

	// Same four transactions through the channel processor.
	fmt.Println()
	fmt.Println("  -- Same transactions via the channel processor --")
	resetBalances()
	txns := make(chan Transaction)
	done := make(chan struct{})
	go processor(txns, done)
	var wg2 sync.WaitGroup
	for _, t := range []Transaction{
		{700, "Phone Transfer", "C1001", "withdraw"},
		{500, "ATM Withdrawal", "C1001", "withdraw"},
		{300, "Online Purchase", "C1001", "withdraw"},
		{1200, "Salary Deposit", "C1001", "deposit"},
	} {
		wg2.Add(1)
		go func(t Transaction) { defer wg2.Done(); txns <- t }(t)
	}
	wg2.Wait()
	close(txns)
	<-done
	fmt.Printf("  Final -> customer: $%d, bank: $%d, total: $%d\n",
		balance, bankBalance, balance+bankBalance)
}

// ---------------------------------------------------------------------------
// Part 5 - Compare with and without mutex (lost updates under load)
// ---------------------------------------------------------------------------

func runCompare() {
	header("COMPARISON: 1000 deposits + 1000 withdrawals of $1, with vs without mutex")
	const n = 1000

	// Without mutex: balance += / -= are read-modify-write, so updates get lost.
	balance = startingBalance
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); b := balance; time.Sleep(time.Microsecond); balance = b + 1 }()
		go func() { defer wg.Done(); b := balance; time.Sleep(time.Microsecond); balance = b - 1 }()
	}
	wg.Wait()
	fmt.Printf("  Without mutex: expected $%d, got $%d", startingBalance, balance)
	if balance != startingBalance {
		fmt.Printf("  <-- WRONG (lost updates)\n")
	} else {
		fmt.Println("  (got lucky this run - try again)")
	}

	// With mutex: each read-modify-write is atomic.
	balance = startingBalance
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); mu.Lock(); b := balance; time.Sleep(time.Microsecond); balance = b + 1; mu.Unlock() }()
		go func() { defer wg.Done(); mu.Lock(); b := balance; time.Sleep(time.Microsecond); balance = b - 1; mu.Unlock() }()
	}
	wg.Wait()
	fmt.Printf("  With mutex:    expected $%d, got $%d  <-- CORRECT\n", startingBalance, balance)
}

// ---------------------------------------------------------------------------

func header(title string) {
	fmt.Println()
	fmt.Println("==============================================================")
	fmt.Println(" " + title)
	fmt.Println("==============================================================")
}

func main() {
	mode := "all"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}

	switch mode {
	case "sequential":
		runSequential()
	case "race":
		runRace()
	case "mutex":
		runMutex()
	case "channel":
		runChannel()
	case "bonus":
		runBonus()
	case "compare":
		runCompare()
	case "all":
		runSequential()
		runRace()
		runChannel()
		runMutex()
		runBonus()
		runCompare()
	default:
		fmt.Println("usage: go run bank.go [sequential|race|mutex|channel|bonus|compare|all]")
	}
}
