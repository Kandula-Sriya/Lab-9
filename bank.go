// Lab 9 - Multi-threading with Go
// Banking simulation: goroutines, channels, sync.Mutex and sync.WaitGroup.
//
// Usage:
//   go run bank.go basic     # Part 1: plain functions, no concurrency
//   go run bank.go race      # Part 2: goroutines WITHOUT a mutex  -> Screenshot #1 (wrong balance)
//   go run bank.go mutex     # Part 4: goroutines WITH a mutex     -> Screenshot #2 (correct balance)
//   go run bank.go channel   # Part 3: channel + single processor  -> Screenshot #3
//   go run bank.go bonus     # Part 5: deposit() + third transaction
//   go run bank.go           # runs every part in order
//
// Race detector:  go run -race bank.go race   (reports "WARNING: DATA RACE")
//                 go run -race bank.go mutex  (no warnings)

package main

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const startingBalance = 1000

// processingDelay simulates the time a real bank takes between checking a
// balance and writing the new one (network call, fraud check, etc.).
// It widens the window in which a race condition can happen.
const processingDelay = 10 * time.Millisecond

// ---------------------------------------------------------------------------
// Part 1 - Basic Go functions (no concurrency)
// ---------------------------------------------------------------------------

var balance = startingBalance

// paidOut counts money actually handed to the customer (atomic, so the
// counter itself is accurate even while balance is racing).
var paidOut int64

// withdraw reduces the user's balance by amount. It has NO protection, so it
// is only safe when called from one goroutine at a time.
func withdraw(amount int, source string) {
	current := balance // read
	if current < amount {
		fmt.Printf("  [%-15s] DECLINED withdraw %4d (balance %d)\n", source, amount, current)
		return
	}
	time.Sleep(processingDelay) // simulate processing
	balance = current - amount  // write
	atomic.AddInt64(&paidOut, int64(amount))
	fmt.Printf("  [%-15s] withdrew %4d -> balance %d\n", source, amount, balance)
}

func runBasic() {
	header("PART 1: Basic functions (sequential, no concurrency)")
	balance = startingBalance
	fmt.Printf("Starting balance: %d\n", balance)
	withdraw(700, "Phone Transfer")
	withdraw(500, "ATM Withdrawal")
	fmt.Printf("Final balance: %d  (expected 300: ATM declined because only 300 was left)\n", balance)
}

// ---------------------------------------------------------------------------
// Part 2 - Goroutines WITHOUT synchronization (race condition)
// ---------------------------------------------------------------------------

func runRace() {
	header("PART 2: Goroutines WITHOUT Mutex (race condition)")

	// Scenario A: the two required transactions at the same time.
	balance = startingBalance
	atomic.StoreInt64(&paidOut, 0)
	fmt.Printf("Scenario A - Phone 700 + ATM 500 at the same time, starting balance %d\n", balance)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); withdraw(700, "Phone Transfer") }()
	go func() { defer wg.Done(); withdraw(500, "ATM Withdrawal") }()
	wg.Wait()
	paid := int(atomic.LoadInt64(&paidOut))
	fmt.Printf("Final balance: %d, but money paid out: %d\n", balance, paid)
	fmt.Printf("Balance + paid out = %d (should always be %d)  <-- INCORRECT\n", balance+paid, startingBalance)
	fmt.Println("Both goroutines read 1000 before either wrote, so BOTH were approved")
	fmt.Println("(1200 paid from a 1000 account) and one write overwrote the other.")

	// Scenario B: many small concurrent withdrawals make the lost updates obvious.
	balance = startingBalance
	n, amt := 100, 10
	fmt.Printf("\nScenario B - %d goroutines each withdraw %d, starting balance %d\n", n, amt, balance)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() { defer wg.Done(); withdrawQuiet(amt) }()
	}
	wg.Wait()
	fmt.Printf("Final balance: %d   (expected 0)  <-- INCORRECT: %d withdrawals were lost\n",
		balance, balance/amt)
}

// withdrawQuiet is the same unsafe logic without printing (used for the stress test).
func withdrawQuiet(amount int) {
	current := balance
	if current < amount {
		return
	}
	time.Sleep(processingDelay)
	balance = current - amount
}

// ---------------------------------------------------------------------------
// Part 3 - Channels: one processor goroutine owns the ledger (double entry)
// ---------------------------------------------------------------------------

// Transaction is a request sent to the processor instead of touching balances directly.
type Transaction struct {
	Amount     int
	Source     string // ATM, Phone, Online, ...
	CustomerID string
}

func runChannel() {
	header("PART 3: Channels - centralized double-entry ledger")

	customerBalance := startingBalance
	bankBalance := 0

	requests := make(chan Transaction)
	done := make(chan struct{})

	// The single transaction processor. Only this goroutine reads or writes
	// customerBalance and bankBalance, so no lock is needed.
	go func() {
		for tx := range requests {
			if customerBalance < tx.Amount {
				fmt.Printf("  [processor] DECLINED %-15s %4d for %s (balance %d)\n",
					tx.Source, tx.Amount, tx.CustomerID, customerBalance)
				continue
			}
			time.Sleep(processingDelay)
			customerBalance -= tx.Amount // debit customer
			bankBalance += tx.Amount     // credit bank
			fmt.Printf("  [processor] CONFIRMED %-15s %4d for %s | customer=%4d bank=%4d\n",
				tx.Source, tx.Amount, tx.CustomerID, customerBalance, bankBalance)
		}
		close(done)
	}()

	fmt.Printf("Starting: customer=%d bank=%d\n", customerBalance, bankBalance)

	// Transactions are submitted concurrently by separate goroutines.
	var wg sync.WaitGroup
	txs := []Transaction{
		{700, "Phone Transfer", "CUST-001"},
		{500, "ATM Withdrawal", "CUST-001"},
	}
	for _, tx := range txs {
		wg.Add(1)
		go func(t Transaction) {
			defer wg.Done()
			fmt.Printf("  [%-15s] sent request for %d\n", t.Source, t.Amount)
			requests <- t
		}(tx)
	}
	wg.Wait()       // all requests sent
	close(requests) // no more transactions
	<-done          // processor finished

	fmt.Printf("Final: customer=%d bank=%d total=%d (money is conserved: total stays %d)\n",
		customerBalance, bankBalance, customerBalance+bankBalance, startingBalance)
}

// ---------------------------------------------------------------------------
// Part 4 - Fix the race with sync.Mutex + sync.WaitGroup
// ---------------------------------------------------------------------------

// Account protects its balance with a mutex.
type Account struct {
	mu      sync.Mutex
	balance int
}

// Withdraw locks the account so the check and the update happen as one step.
func (a *Account) Withdraw(amount int, source string, verbose bool) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.balance < amount {
		if verbose {
			fmt.Printf("  [%-15s] DECLINED withdraw %4d (balance %d)\n", source, amount, a.balance)
		}
		return false
	}
	time.Sleep(processingDelay)
	a.balance -= amount
	if verbose {
		fmt.Printf("  [%-15s] withdrew %4d -> balance %d\n", source, amount, a.balance)
	}
	return true
}

// Deposit locks the account and adds money.
func (a *Account) Deposit(amount int, source string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	time.Sleep(processingDelay)
	a.balance += amount
	fmt.Printf("  [%-15s] deposited %4d -> balance %d\n", source, amount, a.balance)
}

func (a *Account) Balance() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.balance
}

func runMutex() {
	header("PART 4: Goroutines WITH Mutex + WaitGroup (correct)")

	acct := &Account{balance: startingBalance}
	fmt.Printf("Scenario A - Phone 700 + ATM 500 at the same time, starting balance %d\n", acct.Balance())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); acct.Withdraw(700, "Phone Transfer", true) }()
	go func() { defer wg.Done(); acct.Withdraw(500, "ATM Withdrawal", true) }()
	wg.Wait() // make sure both goroutines finish before reading the result
	fmt.Printf("Final balance: %d  <-- CORRECT (exactly one withdrawal declined)\n", acct.Balance())

	acct = &Account{balance: startingBalance}
	n, amt := 100, 10
	fmt.Printf("\nScenario B - %d goroutines each withdraw %d, starting balance %d\n", n, amt, acct.Balance())
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() { defer wg.Done(); acct.Withdraw(amt, "worker", false) }()
	}
	wg.Wait()
	fmt.Printf("Final balance: %d   (expected 0)  <-- CORRECT, no lost updates\n", acct.Balance())
}

// ---------------------------------------------------------------------------
// Part 5 - Additions: deposit() with goroutines + a third transaction
// ---------------------------------------------------------------------------

// deposit runs a deposit in its own goroutine and signals the WaitGroup when done.
func deposit(acct *Account, amount int, source string, wg *sync.WaitGroup) {
	go func() {
		defer wg.Done()
		acct.Deposit(amount, source)
	}()
}

func runBonus() {
	header("PART 5: deposit() + third transaction (all concurrent, with Mutex)")

	acct := &Account{balance: startingBalance}
	fmt.Printf("Starting balance: %d\n", acct.Balance())

	var wg sync.WaitGroup
	wg.Add(4)
	go func() { defer wg.Done(); acct.Withdraw(700, "Phone Transfer", true) }()
	go func() { defer wg.Done(); acct.Withdraw(500, "ATM Withdrawal", true) }()
	go func() { defer wg.Done(); acct.Withdraw(250, "Online Purchase", true) }()
	deposit(acct, 2000, "Salary Deposit", &wg)
	wg.Wait()

	fmt.Printf("Final balance: %d\n", acct.Balance())
	fmt.Println("The order changes between runs (goroutines are scheduled freely), so which")
	fmt.Println("withdrawals get declined depends on whether the salary lands first. But the")
	fmt.Println("final balance always equals 1000 + 2000 - (sum of APPROVED withdrawals).")
}

// ---------------------------------------------------------------------------

func header(title string) {
	fmt.Println()
	fmt.Println("==================================================================")
	fmt.Println(" " + title)
	fmt.Println("==================================================================")
}

func main() {
	mode := "all"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	switch mode {
	case "basic":
		runBasic()
	case "race":
		runRace()
	case "channel":
		runChannel()
	case "mutex":
		runMutex()
	case "bonus":
		runBonus()
	case "all":
		runBasic()
		runRace()
		runChannel()
		runMutex()
		runBonus()
	default:
		fmt.Println("usage: go run bank.go [basic|race|channel|mutex|bonus|all]")
	}
}
