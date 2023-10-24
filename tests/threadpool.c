#define _GNU_SOURCE
#define thread_local _Thread_local
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <errno.h>
#include <threads.h>
#include <sys/sysinfo.h>
#include <assert.h>
// #include <semaphore.h>

#include "threadpool.h"
#include "list.h"
#include <signal.h>

enum future_status {NOT_STARTED, IN_PROGRESS, COMPLETED};

struct thread_pool {
    int num_workers;                /* To keep track of number of workers. */
    pthread_mutex_t global_lock;    /* Global lock: Locks when accessing threadpool information. */
    struct worker ** pool_workers;  /* The array of pointers to the worker struct. */
    char pad[8];
    bool shutting_down;             /* Signal for setting in threadpool_shutdown_and_destroy. */
    struct list global_queue;       /* The global queue of futures. */
    pthread_cond_t global_cond;     /* Global cond: Used to signal when more tasks are ready and for shutting down. */
};

struct future {
    struct thread_pool * pool;      /* The pool that this future is added to. Used to access everything else from within the future. */
    void * func_args;               /* The arguments to be provided to the function. */
    fork_join_task_t function;      /* The function to be performed within this future. */
    struct worker * executor;       /* The thread that takes this future and attempts to execute it. Can be set when working, stealing, or helping. */
    struct worker * creator;        /* The thread that created this future in thread_pool_submit. Will be NULL if submitted externally. */
    char pad[12];
    void * result;                  /* The result of performing the function on the data. */
    enum future_status status;      /* The status of the progress of the future: not started, in progress, or completed. Paired with the condition. */
    pthread_cond_t task_complete;   /* The condition to signal when the future's execution is complete. Paired with the enum future_status COMPLETE. */
    struct list_elem elem;          /* Used to add the future to a queue. Used for all queues (global and worker local). */
};

struct worker {
    pthread_mutex_t worker_lock;        /* Local lock for this worker struct. Used when accessing local_queue. */
    pthread_cond_t worker_cond;         /* Local condition. Potentially used for work helping in case other worker tries to help? */
    int position;                       /* For work stealing/helping? Can either be checked here or randomly generated elsewhere. */
    pthread_t thread_id;                /* The thread_id. Used for joining the threads at shutdown. */
    struct thread_pool * pool;          /* The pool that the thread holding this worker struct belongs to. */
    struct list local_queue;            /* The local queue of the thread. Used only when generating internal futures. */
    char pad[48];
};

static thread_local struct worker * local;
// static sem_t external_future_get;

/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/

static struct worker * create_worker(struct thread_pool * pool);
static void * worker_func(void * arg);
static void execute_external_future(struct thread_pool * pool);
static void execute_steal(struct worker * victim);
static void execute_self(struct future * future);
// static void print_offsets(void);

/*------------------------------------------------------------------------S*/

static struct worker *
create_worker(struct thread_pool * pool) {
    struct worker * worker = (struct worker *) malloc(sizeof(struct worker));
    pthread_mutex_init(&worker->worker_lock, NULL);
    pthread_cond_init(&worker->worker_cond, NULL);
    worker->pool = pool;
    list_init(&worker->local_queue);
    return worker;
}

/*------------------------------------------------------------------------*/

static void *
worker_func(void * arg) {
    local = (struct worker *) arg;
    bool worked_task = false;
    /* While the shutdown flag has not been set: */
    pthread_mutex_lock(&local->pool->global_lock);
    while (!local->pool->shutting_down) {
        /* We want to check if we did any tasks per loop, whether it's a global future or a stolen future. */
        worked_task = false;
        if (!list_empty(&local->pool->global_queue)) {
            execute_external_future(local->pool);
            worked_task = true;
        }
        pthread_mutex_unlock(&local->pool->global_lock);
        /* If global queue is empty, attempt stealing. From (Discord) Colin: steal as
           long as possible, then wait. We can maximize this by looping through
           the worker structs for a few loops and then waiting. Circular array here */
        if (!worked_task && (local->pool->num_workers != 1)) {
            int position = (local->position + 1) % local->pool->num_workers;
            bool looped = false;
            while (!looped) {
                /* Look into the position's worker struct and check if their list is non-empty: */
                pthread_mutex_lock(&local->pool->pool_workers[position]->worker_lock);
                /* If we can steal a future: */
                if (!list_empty(&local->pool->pool_workers[position]->local_queue)) {
                    execute_steal(local->pool->pool_workers[position]);
                    worked_task = true;
                    break;
                }
                /* Otherwise, move onto the next worker struct and try again.*/
                pthread_mutex_unlock(&local->pool->pool_workers[position]->worker_lock);
                position = (position + 1) % local->pool->num_workers;
                /* If we've fully looped through all workers, quit. */
                looped = (position == local->position);
            }
        }
        pthread_mutex_lock(&local->pool->global_lock);
        /* If we've failed to get execute any futures, the global queue is still empty, and the pool is not yet shutting down: */
        if (list_empty(&local->pool->global_queue) && !worked_task && !local->pool->shutting_down) {
            pthread_cond_wait(&local->pool->global_cond, &local->pool->global_lock);
        }
    }
    pthread_mutex_unlock(&local->pool->global_lock);
    return NULL;
}

/*------------------------------------------------------------------------*/

static void 
execute_external_future(struct thread_pool * pool) {
    struct future * future = list_entry(list_pop_front(&pool->global_queue), struct future, elem);
    future->status = IN_PROGRESS;
    future->executor = local;
    pthread_mutex_unlock(&pool->global_lock);
    future->result = future->function(pool, future->func_args);
    pthread_mutex_lock(&pool->global_lock);
    future->status = COMPLETED;
    pthread_cond_broadcast(&future->task_complete);
    // sem_post(&external_future_get);
    pthread_cond_broadcast(&local->worker_cond);
}

static void 
execute_steal(struct worker * victim) {
    struct future * future = list_entry(list_pop_front(&victim->local_queue), struct future, elem);
    future->status = IN_PROGRESS;
    future->executor = local;
    pthread_mutex_unlock(&victim->worker_lock);
    future->result = future->function(future->pool, future->func_args);
    pthread_mutex_lock(&victim->worker_lock);
    future->status = COMPLETED;
    pthread_mutex_unlock(&victim->worker_lock);
    pthread_cond_broadcast(&future->task_complete);
    pthread_cond_broadcast(&local->worker_cond);
    pthread_cond_broadcast(&victim->worker_cond);
}

static void 
execute_self(struct future * future) {
    list_remove(&future->elem);
    future->status = IN_PROGRESS;
    future->executor = local;
    pthread_mutex_unlock(&local->worker_lock);
    future->result = future->function(future->pool, future->func_args);
    pthread_mutex_lock(&local->worker_lock);
    future->status = COMPLETED;
    pthread_cond_broadcast(&future->task_complete);
    pthread_cond_broadcast(&local->worker_cond);
}

/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/

/* May need optimization, but this should set everything up. CPU pinning maybe? */
struct thread_pool * 
thread_pool_new(int nthreads) {
    /* Test offsets, comment when done. */
    // print_offsets();

    /* Creating the pool and everything in it. */
    struct thread_pool * pool = (struct thread_pool *) malloc(sizeof(struct thread_pool));
    pthread_mutex_init(&pool->global_lock, NULL);
    pthread_cond_init(&pool->global_cond, NULL);
    pool->num_workers = nthreads;
    list_init(&pool->global_queue);
    pool->shutting_down = false;
    pool->pool_workers = (struct worker **) malloc(nthreads * sizeof(struct worker));
    for (int i = 0; i < nthreads; i++) {
        pool->pool_workers[i] = create_worker(pool);
        pool->pool_workers[i]->position = i;
    }

    /* Set up thread local variable: */
    local = NULL;
    // sem_init(&external_future_get, 0, 0);

    /* Optimization: Setting Stack Size */
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setstacksize(&attr, 1<<21); /* 2 MB */

    /* Optimization: CPU Pinning */
    cpu_set_t cpus;
    int num_procs_avail = get_nprocs();

    /* Creating threads: */
    pthread_t t_ids[nthreads];
    pthread_mutex_lock(&pool->global_lock);
    for (int i = 0; i < nthreads; i++) {
        struct worker * curr_worker = pool->pool_workers[i];
        curr_worker->thread_id = t_ids[i];

        /* CPU Pinning Continued: */
        CPU_ZERO(&cpus);
        CPU_SET(i % num_procs_avail, &cpus); 

        /* Finally, set the attributes: */
        pthread_attr_setaffinity_np(&attr, sizeof(cpus), &cpus);

        /* Thread Creation: */
        int rc = pthread_create(&curr_worker->thread_id, &attr, worker_func, curr_worker);
        if (rc != 0) {
            errno = rc;
            perror("pthread_create");
        }
    }
    pthread_mutex_unlock(&pool->global_lock);

    /* Clean up: Attributes */
    pthread_attr_destroy(&attr);

    /* And return: */
    return pool;
}

/*------------------------------------------------------------------------------*/

struct future * 
thread_pool_submit(struct thread_pool *pool, fork_join_task_t task, void * data) {
    /* Crerates and sets up a future with the pool, function pointer, and arguments: */
    struct future * future = (struct future *) malloc(sizeof(struct future));
    future->pool = pool;
    future->function = task;
    future->func_args = data;
    future->status = NOT_STARTED;
    pthread_cond_init(&future->task_complete, NULL);

    /* If the task is an external submission: */
    if (local == NULL) {
        future->creator = NULL;
        pthread_mutex_lock(&pool->global_lock);
        list_push_back(&pool->global_queue, &future->elem);
        pthread_cond_signal(&pool->global_cond);
        pthread_mutex_unlock(&pool->global_lock);
    } else { /* If the task is an internal submission: */
        future->creator = local;
        pthread_mutex_lock(&local->worker_lock);
        list_push_back(&local->local_queue, &future->elem);
        pthread_mutex_unlock(&local->worker_lock);
        pthread_cond_signal(&pool->global_cond);
    }
    /* Wake up a single thread (to avoid racing) to restart main loop: */
    return future;
}

/*------------------------------------------------------------------------------*/

void *
future_get(struct future * future) {
    /* If the external worker is attempting to claim the result of the future: */
    if (local == NULL) {
        /* Lock the global lock to avoid races. */
        pthread_mutex_lock(&future->pool->global_lock);
        while (future->status != COMPLETED) { /* While the future is incomplete, */
            /* Let other threads run and try to complete the future. */
            pthread_cond_wait(&future->task_complete, &future->pool->global_lock);
        }
        /* Unlock the lock for the final time and claim the result. */
        pthread_mutex_unlock(&future->pool->global_lock);
        return future->result;
    } else { /* If a worker thread is attempting to claim the result of an internal submission: */
        pthread_mutex_lock(&future->creator->worker_lock);
        /* Check all three cases of the future's progress: */
        if (future->status == NOT_STARTED) {    /* If not yet started, have the thread work on the future itself. */
            execute_self(future);
        } else if (future->status == IN_PROGRESS) { /* If started, start work helping. */
            /* Keep attempting to take futures from the thief worker to shorten their queue: */
            while (future->status != COMPLETED) {
                /* Switch to the thief's lock since we're now accessing their queue: */
                pthread_mutex_unlock(&future->creator->worker_lock);
                pthread_mutex_lock(&future->executor->worker_lock); /* If in progress, then executor worker must have been set. */
                while (!list_empty(&future->executor->local_queue)) {
                    struct future * help_future = list_entry(list_pop_back(&future->executor->local_queue), struct future, elem);
                    help_future->status = IN_PROGRESS;
                    help_future->executor = future->executor;
                    pthread_mutex_unlock(&future->executor->worker_lock);
                    help_future->result = help_future->function(help_future->pool, help_future->func_args);
                    pthread_mutex_lock(&future->executor->worker_lock);
                    help_future->status = COMPLETED;
                    pthread_cond_broadcast(&help_future->task_complete);
                    pthread_cond_broadcast(&future->executor->worker_cond);

                    if (future->status == COMPLETED) {
                        break;
                    }
                }
                /* After checking that the list is empty, switch locks back to the original lock. */
                pthread_mutex_unlock(&future->executor->worker_lock);
                pthread_mutex_lock(&future->creator->worker_lock);
                /* And if the future is still not done, wait. */
                if (future->status != COMPLETED) {
                    pthread_cond_wait(&future->task_complete, &future->creator->worker_lock);
                }
            }
        } 
        /* Includes the else case: if the task is complete, unlock and claim the result. */
        pthread_mutex_unlock(&future->creator->worker_lock);
    }
    return future->result;
}

/*------------------------------------------------------------------------------*/

void
future_free(struct future * future) {
    pthread_cond_destroy(&future->task_complete);
    future->pool = NULL;
    future->creator = NULL;
    future->executor = NULL;
    free(future);
}

/*------------------------------------------------------------------------------*/

void 
thread_pool_shutdown_and_destroy(struct thread_pool * pool) {
    
    /* Set the shut down variables atomically and broadcast to all threads in the pool. */
    pthread_mutex_lock(&pool->global_lock);
    pool->shutting_down = true;
    pthread_mutex_unlock(&pool->global_lock);
    pthread_cond_broadcast(&pool->global_cond);
    // sem_destroy(&external_future_get);

    /* Join all the threads first (they'll auto stop due to the shutdown flag). */
    for (int i = 0; i < pool->num_workers; i++) {
        pthread_join(pool->pool_workers[i]->thread_id, NULL);
    }
    /* Free and destroy everything in each worker. */
    for (int i = 0; i < pool->num_workers; i++) {
        pthread_mutex_destroy(&pool->pool_workers[i]->worker_lock);
        pthread_cond_destroy(&pool->pool_workers[i]->worker_cond);
        free(pool->pool_workers[i]);
    }

    /* Free and destroy everything in the pool, then free the pool itself. */
    pthread_mutex_destroy(&pool->global_lock);
    pthread_cond_destroy(&pool->global_cond);
    free(pool->pool_workers);
    free(pool);
}

// static void
// print_offsets(void) {
//     printf("Threadpool Offsets:\n-------------------\n");
//     printf("num_workers:       %zu\n", offsetof(struct thread_pool, num_workers));
//     printf("global_lock:       %zu\n", offsetof(struct thread_pool, global_lock));
//     printf("pool_workers:      %zu\n", offsetof(struct thread_pool, pool_workers));
//     printf("shutting_down:     %zu\n", offsetof(struct thread_pool, shutting_down));
//     printf("global_queue:      %zu\n", offsetof(struct thread_pool, global_queue));
//     printf("global_cond:       %zu\n", offsetof(struct thread_pool, global_cond));

//     printf("\n");

//     printf("Future Offsets:\n---------------\n");
//     printf("pool:           %zu\n", offsetof(struct future, pool));
//     printf("func_args:      %zu\n", offsetof(struct future, func_args));
//     printf("function:       %zu\n", offsetof(struct future, function));
//     printf("executor:       %zu\n", offsetof(struct future, executor));
//     printf("creator:        %zu\n", offsetof(struct future, creator));
//     printf("result:         %zu\n", offsetof(struct future, result));
//     printf("status:         %zu\n", offsetof(struct future, status));
//     printf("task_complete:  %zu\n", offsetof(struct future, task_complete));
//     printf("elem:           %zu\n", offsetof(struct future, elem));

//     printf("\n");

//     printf("Worker Offsets:\n---------------\n");
//     printf("worker_lock: %zu\n", offsetof(struct worker, worker_lock));
//     printf("worker_cond: %zu\n", offsetof(struct worker, worker_cond));
//     printf("position:    %zu\n", offsetof(struct worker, position));
//     printf("thread_id:   %zu\n", offsetof(struct worker, thread_id));
//     printf("pool:        %zu\n", offsetof(struct worker, pool));
//     printf("local_queue: %zu\n", offsetof(struct worker, local_queue));
//     printf("a:           %zu\n", offsetof(struct worker, pad));
// }

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/