# Fork-Join Framework — CS3214 Project 2 (Spring 2023)

IMPORTANT NOTICE:
This project was created for academic purposes as part of CS3214 at Virginia Tech (Spring 2023).  
Please do not copy this code for use in your own coursework. Doing so may violate your university's academic integrity policies.

Team Members
- Kevin Chen (`kchen03`)
- Shayne Perryman (`srperryman`)

Project Description
This project implements a **fork-join thread pool framework** in C, designed to support parallel task execution using:
- **Work stealing** and **work sharing**
- **POSIX mutexes and condition variables**
- A shared **task queue** and per-thread **deques** for dynamic load balancing

The system uses a pool of worker threads to minimize idle time and maximize concurrency. Workers attempt to pull tasks from others when idle (stealing), and can also push tasks to other queues (sharing) to help balance load dynamically.

Tasks can be submitted by clients and executed in parallel, with the framework ensuring proper synchronization and coordination between threads.

Technologies Used
- C
- POSIX threads (pthreads)
- Mutexes and condition variables
- Custom task and worker thread management logic

My Role
- Helped implement the work-stealing algorithm and synchronization primitives
- Assisted in debugging race conditions and deadlock scenarios
- Wrote and maintained comments, assertions, and basic test cases

