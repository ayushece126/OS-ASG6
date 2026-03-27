
import queue
import random
import time

# =============================================================================
# PROBLEM 1 — Bounded Queue with Producer/Consumer Threads
# =============================================================================
# One thread enqueues random numbers; another dequeues and prints them.
# queue.Queue handles all the locking internally — safe by design.

def problem1():
    print("\n" + "=" * 55)
    print("PROBLEM 1 — User-defined Queue with Two Threads")
    print("=" * 55)

    size    = int(input("Enter queue size: "))
    n_items = 8                        

    q = queue.Queue(maxsize=size)      

    def producer():
        for _ in range(n_items):
            num = random.randint(1, 100)
            q.put(num)                 
            print(f"  [Producer] Enqueued  → {num:3d}  | queue size: {q.qsize()}")
            time.sleep(0.1)

    def consumer():
        for _ in range(n_items):
            num = q.get()              
            print(f"  [Consumer] Dequeued  ← {num:3d}  | queue size: {q.qsize()}")
            q.task_done()
            time.sleep(0.15)

    t_prod = threading.Thread(target=producer, name="Producer")
    t_cons = threading.Thread(target=consumer, name="Consumer")

    t_prod.start()
    t_cons.start()
    t_prod.join()
    t_cons.join()

    print("Problem 1 complete.\n")


# =============================================================================
# PROBLEM 2 — Classic Producer-Consumer (Bounded-Buffer) with Semaphores
# =============================================================================
# Textbook solution using three semaphores:
#   mutex  — mutual exclusion for the shared buffer (binary semaphore)
#   empty  — counts empty slots  (init = buffer_size)
#   full   — counts filled slots (init = 0)
#
# Producer:  acquire(empty) → acquire(mutex) → add item → release(mutex) → release(full)
# Consumer:  acquire(full)  → acquire(mutex) → remove    → release(mutex) → release(empty)

def problem2():
    print("=" * 55)
    print("PROBLEM 2 — Producer-Consumer (Bounded Buffer)")
    print("=" * 55)

    buffer_size = int(input("Enter buffer size: "))
    n_items     = 8

    buffer = []                                    
    mutex  = threading.Semaphore(1)                
    empty  = threading.Semaphore(buffer_size)      
    full   = threading.Semaphore(0)                

    def producer():
        for _ in range(n_items):
            item = random.randint(1, 100)

            empty.acquire()            
            mutex.acquire()           

            buffer.append(item)
            print(f"  [Producer] Produced {item:3d}  | buffer: {buffer}")

            mutex.release()            
            full.release()             

            time.sleep(0.1)

    def consumer():
        for _ in range(n_items):
            full.acquire()             
            mutex.acquire()            

            item = buffer.pop(0)
            print(f"  [Consumer] Consumed {item:3d}  | buffer: {buffer}")

            mutex.release()            
            empty.release()            

            time.sleep(0.15)

    t_prod = threading.Thread(target=producer, name="Producer")
    t_cons = threading.Thread(target=consumer, name="Consumer")

    t_prod.start()
    t_cons.start()
    t_prod.join()
    t_cons.join()

    print("Problem 2 complete.\n")


if __name__ == "__main__":
    problem1()
    problem2()
