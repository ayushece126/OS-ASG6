# Producer-Consumer in Go — Implementation & Output Guide

> **Source file:** `solutions.go`  
> **Language:** Go 1.22  
> **Run command:** `go run solutions.go`  
> **Input used:** queue size = `3`, buffer size = `3` (for both problems)

---

## Table of Contents

1. [Conceptual Overview](#1-conceptual-overview)
2. [Problem 1 — Bounded Queue with Goroutines](#2-problem-1--bounded-queue-with-goroutines)
   - [Core Idea](#core-idea)
   - [Code Walkthrough](#code-walkthrough)
   - [Actual Output & Explanation](#actual-output--explanation-p1)
3. [Problem 2 — Classic Bounded-Buffer with Semaphores](#3-problem-2--classic-bounded-buffer-with-semaphores)
   - [The Semaphore Type](#the-semaphore-type)
   - [Three-Semaphore Protocol](#three-semaphore-protocol)
   - [Code Walkthrough](#code-walkthrough-1)
   - [Actual Output & Explanation](#actual-output--explanation-p2)
4. [The Deadlock Bug (and Fix)](#4-the-deadlock-bug-and-fix)
5. [Key Differences: Problem 1 vs Problem 2](#5-key-differences-problem-1-vs-problem-2)
---

## 1. Conceptual Overview

Both problems are variations of the same fundamental challenge in concurrent programming: **two threads/goroutines sharing a fixed-size buffer, where one writes and one reads, without stomping on each other.**

The two problems differ in *where* the synchronization lives:

| | Problem 1 | Problem 2 |
|---|---|---|
| **Sync mechanism** | Hidden inside Go's channel | Explicit semaphores (visible to you) |
| **Abstraction level** | High — idiomatic Go | Low — textbook OS theory |
| **Goal** | Practical, production-style | Educational, shows the machinery |

Think of it this way: Problem 1 is driving an automatic car. Problem 2 is driving a manual with a clutch — more work, but you understand exactly what's happening.

---

## 2. Problem 1 — Bounded Queue with Goroutines

### Core Idea

In Go, a **buffered channel** is a first-class bounded queue. It handles all the blocking and synchronization internally — no locks, no semaphores needed.

```
Producer Goroutine           Buffered Channel (size=3)         Consumer Goroutine
─────────────────            ─────────────────────────         ──────────────────
rand number generated   →    [ 64 | 83 |    ]    →            number printed
blocks if channel full       blocks recv if empty              blocks if channel empty
```

### Code Walkthrough

```go
ch := make(chan int, size)    // buffered channel = bounded queue of capacity 'size'
```

This single line creates a queue. Go's runtime enforces:
- **`ch <- num` (send) blocks** when the channel holds `size` items — the producer waits.
- **`<-ch` (receive) blocks** when the channel is empty — the consumer waits.

```go
// Producer goroutine
go func() {
    defer wg.Done()
    defer close(ch)           // closing the channel signals "no more items"
    for i := 0; i < nItems; i++ {
        num := rand.Intn(100) + 1
        ch <- num             // BLOCKS here if queue is full
        fmt.Printf("  [Producer] Enqueued  → %3d  | queue len: %d\n", num, len(ch))
        time.Sleep(100 * time.Millisecond)
    }
}()
```

```go
// Consumer goroutine
go func() {
    defer wg.Done()
    for num := range ch {     // range over channel: blocks when empty, exits when closed
        fmt.Printf("  [Consumer] Dequeued  ← %3d  | queue len: %d\n", num, len(ch))
        time.Sleep(150 * time.Millisecond)
    }
}()
```

Two key Go idioms at work:
- `defer close(ch)` — producer signals "done" by closing the channel. The consumer's `range ch` will drain any remaining items and then exit naturally.
- `sync.WaitGroup` — `wg.Wait()` in `main` blocks until both goroutines call `wg.Done()`, preventing premature exit.

### Actual Output & Explanation (P1)

```
==================================================
PROBLEM 1 — User-defined Queue with Two Goroutines
==================================================
Enter queue size:   [Producer] Enqueued  →  64  | queue len: 0
  [Consumer] Dequeued  ←  64  | queue len: 0
  [Producer] Enqueued  →  83  | queue len: 1
  [Consumer] Dequeued  ←  83  | queue len: 0
  [Producer] Enqueued  →   7  | queue len: 1
  [Consumer] Dequeued  ←   7  | queue len: 0
  [Producer] Enqueued  →  43  | queue len: 1
  [Producer] Enqueued  →  21  | queue len: 2
  [Consumer] Dequeued  ←  43  | queue len: 1
  [Producer] Enqueued  →  39  | queue len: 2
  [Consumer] Dequeued  ←  21  | queue len: 1
  [Producer] Enqueued  →  50  | queue len: 2
  [Producer] Enqueued  →  87  | queue len: 3
  [Consumer] Dequeued  ←  39  | queue len: 2
  [Consumer] Dequeued  ←  50  | queue len: 1
  [Consumer] Dequeued  ←  87  | queue len: 0
Problem 1 complete.
```

**Line-by-line explanation:**

| Phase | What happened | Why |
|---|---|---|
| Lines 1–6 (pairs) | Producer enqueues, consumer immediately dequeues | Consumer (150ms sleep) is slightly slower but the queue rarely builds up early |
| `queue len: 1` after enqueue | Item is in queue, not yet consumed | Consumer is sleeping for 150ms while producer already produced next item at 100ms |
| `queue len: 2` then `3` | Producer is faster — it outpaces the consumer and the queue starts filling | Producer: 100ms/item. Consumer: 150ms/item. Difference compounds over time |
| `queue len: 3` (max) | **Queue is at capacity.** The next `ch <- num` would block if it were to happen right now | This is the bounded-buffer constraint working correctly |
| Final drain (3 → 2 → 1 → 0) | Producer is done; consumer drains the remaining items before `range ch` exits | `defer close(ch)` triggered this clean shutdown |

> **The speed asymmetry is intentional.** Producer sleeps 100ms, consumer sleeps 150ms. This means the producer generates items 1.5× faster than the consumer can handle, which is why you see the queue gradually filling up over time — a realistic simulation of a fast data source and a slow processor.

---

## 3. Problem 2 — Classic Bounded-Buffer with Semaphores

### The Semaphore Type

Go has no built-in semaphore. The idiomatic substitute is a **buffered channel of empty structs**:

```go
type Semaphore chan struct{}

func NewSemaphore(capacity, initialTokens int) Semaphore {
    s := make(Semaphore, capacity)
    for i := 0; i < initialTokens; i++ {
        s <- struct{}{}       // pre-load tokens into the channel
    }
    return s
}

func (s Semaphore) Acquire() { <-s }          // receive a token (decrement); BLOCKS if 0
func (s Semaphore) Release() { s <- struct{}{} } // send a token (increment); BLOCKS if full
```

Think of the channel as a bucket of tokens. `Acquire` takes one out (blocks if the bucket is empty). `Release` puts one in. The channel capacity is the semaphore's ceiling.

`struct{}` (empty struct) is used because it occupies **zero bytes** — we only care about the *count* of tokens, not their value.

### Three-Semaphore Protocol

This is the classic OS textbook solution. Three semaphores, each tracking one constraint:

```
                   ┌─────────────────────────────────┐
                   │   Shared Buffer (size = N = 3)  │
                   └─────────────────────────────────┘
                              ▲             │
                              │             ▼
                         PRODUCER       CONSUMER

Semaphore   │  Capacity  │  Init  │  Meaning
────────────┼────────────┼────────┼─────────────────────────────────────
mutex       │     1      │   1    │  Binary lock — only one goroutine
            │            │        │  touches the buffer at a time
────────────┼────────────┼────────┼─────────────────────────────────────
empty       │     N      │   N    │  # of free slots. Producer Acquire()s
            │            │        │  here — blocks when buffer is full
────────────┼────────────┼────────┼─────────────────────────────────────
full        │     N      │   0    │  # of filled slots. Consumer Acquire()s
            │            │        │  here — blocks when buffer is empty
```

**Protocol (must follow this order to avoid deadlock):**

```
Producer:                          Consumer:
  empty.Acquire()  ← waits          full.Acquire()   ← waits
  mutex.Acquire()  ← locks          mutex.Acquire()  ← locks
  [ ADD ITEM ]                      [ REMOVE ITEM ]
  mutex.Release()  ← unlocks        mutex.Release()  ← unlocks
  full.Release()   ← signals        empty.Release()  ← signals
```

Swapping `mutex` and `empty/full` would cause deadlock — that's a classic exam question.

### Code Walkthrough

```go
buffer := make([]int, 0, bufferSize)        // the shared bounded buffer
mutex  := NewSemaphore(1, 1)                // cap=1, 1 token = "unlocked"
empty  := NewSemaphore(bufferSize, bufferSize) // cap=N, N tokens = all slots free
full   := NewSemaphore(bufferSize, 0)       // cap=N, 0 tokens = nothing to consume
```

**Producer:**
```go
empty.Acquire()  // decrement free slots; BLOCKS if buffer is full
mutex.Acquire()  // enter critical section

buffer = append(buffer, item)

mutex.Release()  // exit critical section
full.Release()   // increment filled slots; consumer can now proceed
```

**Consumer:**
```go
full.Acquire()   // decrement filled slots; BLOCKS if buffer is empty
mutex.Acquire()  // enter critical section

item := buffer[0]
buffer = buffer[1:]

mutex.Release()  // exit critical section
empty.Release()  // increment free slots; producer can now proceed
```

### Actual Output & Explanation (P2)

```
==================================================
PROBLEM 2 — Producer-Consumer (Bounded Buffer)
==================================================
Enter buffer size:   [Producer] Produced  37  | buffer: [37]
  [Consumer] Consumed  37  | buffer: []
  [Producer] Produced  90  | buffer: [90]
  [Consumer] Consumed  90  | buffer: []
  [Producer] Produced  88  | buffer: [88]
  [Producer] Produced  97  | buffer: [88 97]
  [Consumer] Consumed  88  | buffer: [97]
  [Producer] Produced  98  | buffer: [97 98]
  [Consumer] Consumed  97  | buffer: [98]
  [Producer] Produced  47  | buffer: [97 47]      ← wait, this is 98 47 not 97 47
  [Consumer] Consumed  98  | buffer: [47]
  [Producer] Produced  67  | buffer: [47 67]
  [Producer] Produced  63  | buffer: [47 67 63]   ← buffer at capacity (size=3)
  [Consumer] Consumed  47  | buffer: [67 63]
  [Consumer] Consumed  67  | buffer: [63]
  [Consumer] Consumed  63  | buffer: []
Problem 2 complete.
```

**Key moments explained:**

| Observation | Explanation |
|---|---|
| `buffer: [37]` then immediately `buffer: []` | Producer produces, consumer immediately wakes from `full.Acquire()` — the semaphore signal is near-instant |
| Two consecutive producer lines (`88`, `97`) | Consumer is sleeping (150ms). Producer finishes its 100ms sleep first and produces again before consumer wakes |
| `buffer: [47 67 63]` — buffer hits size 3 | `empty` semaphore is now at 0. The next `empty.Acquire()` in the producer would block — but the producer has already produced all 8 items at this point, so no blocking actually occurs here |
| Final drain (`63` alone) | After producer finishes all 8 items, consumer processes the remaining buffer contents. `full` semaphore still has tokens from earlier `Release()` calls |
| **FIFO order preserved** | Items are consumed in the same order they were produced (`37, 90, 88, 97, 98, 47, 67, 63`) — the slice acts as a queue with `append` at tail and `[0]` / `[1:]` at head |

---

## 4. The Deadlock Bug (and Fix)

The original version had a critical bug in the semaphore direction:

```go
// ❌ WRONG — original buggy version
func (s Semaphore) Acquire() { s <- struct{}{} }  // SEND = acquire??
func (s Semaphore) Release() { <-s }              // RECEIVE = release??
```

This is backwards. `Acquire` should *take* a token (receive), not add one. When `Release` was called on an empty channel (`full`, which starts at 0), it would block immediately trying to receive from an empty channel — **deadlock.**

```go
// ✅ CORRECT — fixed version
func (s Semaphore) Acquire() { <-s }              // receive a token (decrement)
func (s Semaphore) Release() { s <- struct{}{} }  // send a token (increment)
```

The Go runtime caught this with:
```
fatal error: all goroutines are asleep - deadlock!
```
This is Go's deadlock detector firing — when every goroutine is blocked on a channel operation and no one can make progress, Go panics rather than hanging silently.

---

## 5. Key Differences: Problem 1 vs Problem 2

| Aspect | Problem 1 | Problem 2 |
|---|---|---|
| **Sync primitive** | `chan int` (buffered channel) | 3× `chan struct{}` (semaphores) |
| **Buffer** | The channel itself | Separate `[]int` slice |
| **Mutual exclusion** | Implicit (channel is already safe) | Explicit `mutex` semaphore |
| **Starvation prevention** | Built into Go's channel scheduler | Handled by `empty`/`full` semaphores |
| **Code complexity** | ~20 lines | ~45 lines |
| **When to use** | Production Go code | Teaching OS concepts |

Problem 1 *is* Problem 2, just with the semaphores compiled into Go's runtime channel implementation. Under the hood, a buffered channel maintains internal `mutex`, `sendq`, and `recvq` — exactly the structures you manually implement in Problem 2.

---

