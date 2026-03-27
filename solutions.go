package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func problem1() {
	fmt.Println("\n==================================================")
	fmt.Println("PROBLEM 1 — User-defined Queue with Two Goroutines")
	fmt.Println("==================================================")

	var size int
	fmt.Print("Enter queue size: ")
	fmt.Scan(&size)

	const nItems = 8
	ch := make(chan int, size)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		defer close(ch)
		for i := 0; i < nItems; i++ {
			num := rand.Intn(100) + 1
			ch <- num
			fmt.Printf("  [Producer] Enqueued  → %3d  | queue len: %d\n", num, len(ch))
			time.Sleep(100 * time.Millisecond)
		}
	}()

	go func() {
		defer wg.Done()
		for num := range ch {
			fmt.Printf("  [Consumer] Dequeued  ← %3d  | queue len: %d\n", num, len(ch))
			time.Sleep(150 * time.Millisecond)
		}
	}()

	wg.Wait()
	fmt.Println("Problem 1 complete.")
}

type Semaphore chan struct{}

func NewSemaphore(capacity, initialTokens int) Semaphore {
	s := make(Semaphore, capacity)
	for i := 0; i < initialTokens; i++ {
		s <- struct{}{}
	}
	return s
}

func (s Semaphore) Acquire() { <-s }
func (s Semaphore) Release() { s <- struct{}{} }

func problem2() {
	fmt.Println("\n==================================================")
	fmt.Println("PROBLEM 2 — Producer-Consumer (Bounded Buffer)")
	fmt.Println("==================================================")

	var bufferSize int
	fmt.Print("Enter buffer size: ")
	fmt.Scan(&bufferSize)

	const nItems = 8

	buffer := make([]int, 0, bufferSize)
	mutex := NewSemaphore(1, 1)
	empty := NewSemaphore(bufferSize, bufferSize)
	full := NewSemaphore(bufferSize, 0)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < nItems; i++ {
			item := rand.Intn(100) + 1
			empty.Acquire()
			mutex.Acquire()
			buffer = append(buffer, item)
			fmt.Printf("  [Producer] Produced %3d  | buffer: %v\n", item, buffer)
			mutex.Release()
			full.Release()
			time.Sleep(100 * time.Millisecond)
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < nItems; i++ {
			full.Acquire()
			mutex.Acquire()
			item := buffer[0]
			buffer = buffer[1:]
			fmt.Printf("  [Consumer] Consumed %3d  | buffer: %v\n", item, buffer)
			mutex.Release()
			empty.Release()
			time.Sleep(150 * time.Millisecond)
		}
	}()

	wg.Wait()
	fmt.Println("Problem 2 complete.")
}

func main() {
	rand.Seed(time.Now().UnixNano())
	problem1()
	problem2()
}
