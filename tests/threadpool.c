#define _GNU_SOURCE
#define thread_local _Thread_local
#include <pthread.h>
#include <stdio.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/sysinfo.h> /* For get_nprocs() */

#include "threadpool.h"
#include "list.h"

/*------------------------------------------------------------------*/
/*               STRUCTS, ENUMS, AND THE THREAD_LOCAL               */
/*------------------------------------------------------------------*/

struct thread_pool {
    pthread_mutex_t global_lock;    /* Global lock: Locks when accessing threadpool information. */
    pthread_cond_t global_cond;     /* Global cond: Used to signal when more tasks are ready and for shutting down. */
    int num_workers;                /* To keep track of number of workers. */
    struct worker ** pool_workers;  /* The array of pointers to the worker struct. */
    struct list global_queue;       /* The global queue of futures. */
    bool shutting_down;             /* Signal for setting in threadpool_shutdown_and_destroy. */
};

enum future_status {
    NOT_STARTED, 
    IN_PROGRESS, 
    COMPLETED
};

struct future {
    struct thread_pool * pool;      /* The pool that this future is added to. Used to access everything else from within the future. */
    fork_join_task_t function;      /* The function to be performed within this future. */
    void * func_args;               /* The arguments to be provided to the function. */
    void * result;                  /* The result of performing the function on the data. */
    enum future_status status;      /* The status of the progress of the future: not started, in progress, or completed. Paired with the condition. */
    pthread_cond_t task_complete;   /* The condition to signal when the future's execution is complete. Paired with the enum future_status COMPLETE. */
    struct worker * executor;       /* The thread that takes this future and attempts to execute it. Can be set when working, stealing, or helping. */
    struct worker * creator;        /* The thread that created this future in thread_pool_submit. Will be NULL if submitted externally. */
    struct list_elem elem;          /* Used to add the future to a queue. Used for all queues (global and worker local). */
};

struct worker {
    pthread_mutex_t worker_lock;        /* Local lock for this worker struct. Used when accessing local_queue. */
    pthread_cond_t worker_cond;         /* Local condition. Potentially used for work helping in case other worker tries to help? */
    int worker_position;                /* For work stealing/helping? Can either be checked here or randomly generated elsewhere. */
    pthread_t thread_id;                /* The thread_id. Used for joining the threads at shutdown. */
    struct thread_pool * pool;          /* The pool that the thread holding this worker struct belongs to. */
    struct list local_queue;            /* The local queue of the thread. Used only when generating internal futures. */
};

static thread_local struct worker * local;
/*------------------------------------------------------------------*/
/*               STRUCTS, ENUMS, AND THE THREAD_LOCAL               */
/*------------------------------------------------------------------*/

/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/

static struct future * create_future(struct thread_pool * pool, fork_join_task_t task, void * data);
static void * worker_func(void * arg);

/*------------------------------------------------------------------------*/

static struct future * 
create_future(struct thread_pool * pool, fork_join_task_t task, void * data) {
    struct future * future = (struct future *) malloc(sizeof(struct future));
    future->pool = pool;
    future->function = task;
    future->func_args = data;
    /* future->result will be set when the future is completed. */
    future->status = NOT_STARTED;
    pthread_cond_init(&future->task_complete, NULL);
    future->executor = NULL;
    /* future->creator will be set in external check for the thread_local. */
    return future;
}

/*------------------------------------------------------------------------*/

static void *
worker_func(void * arg) {
    local = (struct worker *) arg;
    /* While the shutdown flag has not been set: */
    pthread_mutex_lock(&local->pool->global_lock);
    while (!local->pool->shutting_down) {
        /* We want to check if we did any tasks per loop, whether it's a
           global future or a stolen future. */
        bool worked = false;
        if (!list_empty(&local->pool->global_queue)) {
            struct future * future = list_entry(list_pop_front(&local->pool->global_queue), struct future, elem);
            future->status = IN_PROGRESS;
            future->executor = local;
            pthread_mutex_unlock(&local->pool->global_lock);
            future->result = future->function(future->pool, future->func_args);
            pthread_mutex_lock(&local->pool->global_lock);
            future->status = COMPLETED;
            pthread_cond_broadcast(&future->task_complete);
            pthread_cond_broadcast(&local->worker_cond);
            worked = true;
        }
        pthread_mutex_unlock(&local->pool->global_lock);
        /* If global queue is empty, attempt stealing. From Colin: steal as
           long as possible, then wait. We can maximize this by looping through
           the worker structs for a few loops and then waiting. Circular array
           or randomization perhaps? */
        if (!worked) {
            int position = (local->worker_position + 1) % local->pool->num_workers;
            bool full_loop = false;
            while (!full_loop) {
                /* Look into the position's worker struct and check if their list is non-empty: */
                pthread_mutex_lock(&local->pool->pool_workers[position]->worker_lock);
                /* If we can steal a future: */
                if (!list_empty(&local->pool->pool_workers[position]->local_queue)) {
                    struct future * future = list_entry(list_pop_front(&local->pool->pool_workers[position]->local_queue), struct future, elem);
                    future->status = IN_PROGRESS;
                    future->executor = local;
                    pthread_mutex_unlock(&local->pool->pool_workers[position]->worker_lock);
                    future->result = future->function(future->pool, future->func_args);
                    pthread_mutex_unlock(&local->pool->pool_workers[position]->worker_lock);
                    future->status = COMPLETED;
                    pthread_mutex_unlock(&local->pool->pool_workers[position]->worker_lock);
                    pthread_cond_broadcast(&future->task_complete);
                    pthread_cond_broadcast(&local->worker_cond);
                    worked = true;
                    break;
                }
                /* Otherwise, move onto the next worker struct and try again.*/
                pthread_mutex_unlock(&local->pool->pool_workers[position]->worker_lock);
                position = (position + 1) % local->pool->num_workers;
                /* If we've fully looped through all workers, quit. */
                full_loop = (position == local->worker_position);
            }
        }
        pthread_mutex_lock(&local->pool->global_lock);
        /* If we've failed to get execute any futures, the global queue is still empty, and the pool is not yet shutting down: */
        if (!list_empty(&local->pool->global_queue) && !worked && !local->pool->shutting_down) {
            pthread_cond_wait(&local->pool->global_cond, &local->pool->global_lock);
        }
    }
    pthread_mutex_unlock(&local->pool->global_lock);
    return NULL;
}

/*------------------------------------------------------------------------*/

// static void
// execute_future(struct worker * executor /* or thief for helping */, struct future * future, bool internal, bool steal_or_help, pthread_mutex_t curr_lock) {
//     /* If the future is an external submission: */
//     struct future * to_execute;
//     if (!internal) {
//         /* Grab the future from the front of the global queue. */
//         to_execute = list_entry(list_pop_front(&local->pool->global_queue), struct future, elem);
//     } else {
//         if (steal_or_help) { /* If stealing or helping, we will have passed in the thief's or victim's worker struct: */
//             /* Grab the first task off the front of the worker's queue to help it. */
//             to_execute = list_entry(list_pop_front(&executor->local_queue), struct future, elem);
//         }
//         else { /* Otherwise, we will have passed in the future we want to execute from the thread's own internal list: */
//             list_remove(&future->elem); /* Simply remove the future we want to execute from whichever queue it was in. */
//             to_execute = future;
//         }
//     }

//     /* Execute the task and set all necessary values while doing so: */
//     to_execute->executor = local;
//     to_execute->status = IN_PROGRESS;
//     pthread_mutex_unlock(&curr_lock);
//     to_execute->result = to_execute->function(to_execute->pool, to_execute->func_args);
//     pthread_mutex_lock(&curr_lock);
//     to_execute->status = COMPLETED;

//     /* Upon completion, signal the task completion flag so other threads know: */
//     pthread_cond_broadcast(&to_execute->task_complete);
//     /* Additionally, signal the worker (or thief) condition to let other threads know an
//        update has occurred to the local queue and a check is available. */
//     pthread_cond_broadcast(&executor->worker_cond);
// }

/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/

/* May need optimization, but this should set everything up. CPU pinning maybe? */
struct thread_pool * 
thread_pool_new(int nthreads) {
    /* Setting up the threadpool */
    struct thread_pool * pool = (struct thread_pool *) malloc(sizeof(struct thread_pool));  /* Dynamically allocate memory for a threadpool pool. */
    pthread_mutex_init(&pool->global_lock, NULL);                                           /* Initializes the pool lock. */
    pthread_cond_init(&pool->global_cond, NULL);                                            /* Initializes the pool condition. */
    pool->num_workers = nthreads;                                                           /* Stores the number of threads in the threadpool. */
    pool->pool_workers = (struct worker **) malloc(nthreads * sizeof(struct worker));       /* Dynamically allocate memory for nthreads amount of worker structs. */
    list_init(&pool->global_queue);                                                         /* Initializes the global queue. */
    pool->shutting_down = false;                                                            /* Set the initial value of the shutdown "flag" to false. */
    
    /* Setting the thread_local variable */
    local = NULL;

    /* Sets up an array of pthread_t values for each worker */
    pthread_t thread_ids[nthreads];

    /* Sets up the attributes for optimization */
    pthread_attr_t t_attr;
    pthread_attr_init(&t_attr);
    pthread_attr_setstacksize(&t_attr, 1<<20);
    cpu_set_t cpus;
    int num_procs_avail = get_nprocs();

    /* Lock the global lock so that we can start setting up the worker threads and running them */
    pthread_mutex_lock(&pool->global_lock);
    for (int i = 0; i < nthreads; i++) {
        /* Sets up all the worker structs to be passed to the thread function (worker_func) */
        pool->pool_workers[i] = (struct worker *) malloc(sizeof(struct worker));
        pthread_mutex_init(&pool->pool_workers[i]->worker_lock, NULL);
        pthread_cond_init(&pool->pool_workers[i]->worker_cond, NULL);
        pool->pool_workers[i]->worker_position = i;
        pool->pool_workers[i]->thread_id = thread_ids[i];
        pool->pool_workers[i]->pool = pool;
        list_init(&pool->pool_workers[i]->local_queue);

        CPU_ZERO(&cpus);
        CPU_SET(i % num_procs_avail, &cpus);
        pthread_attr_setaffinity_np(&t_attr, sizeof(cpus), &cpus);

        /* Initializes all the threads */
        int rc = pthread_create(&pool->pool_workers[i]->thread_id, NULL, worker_func, pool->pool_workers[i]);
        if (rc != 0) {
            errno = rc;
            perror("pthread_create");
        }
    }
    /* Unlock the global lock and return the pool to the external thread. */
    pthread_mutex_unlock(&pool->global_lock);
    pthread_attr_destroy(&t_attr);  
    return pool;
}

/*------------------------------------------------------------------------------*/

struct future * 
thread_pool_submit(struct thread_pool *pool, fork_join_task_t task, void * data) {
    /* Sets up everything except future->creator  */
    struct future * future = create_future(pool, task, data);
    /* If the task is an external submission: */
    if (local == NULL) {
        future->creator = NULL;
        pthread_mutex_lock(&pool->global_lock);
        list_push_back(&pool->global_queue, &future->elem);
        pthread_mutex_unlock(&pool->global_lock);
    } else { /* If the task is an internal submission: */
        future->creator = local;
        pthread_mutex_lock(&local->worker_lock);
        list_push_back(&local->local_queue, &future->elem);
        pthread_mutex_unlock(&local->worker_lock);
    }
    /* Regardless of internal or external submission, signal the global conditional.
       Logic: 
        - If we try to signal the worker conditional, we'd also have to guarantee
          that there is a worker thread cond_waiting on the worker's conditional,
          which is much harder to guarantee
        - We signal instead of broadcast to ensure that only one thread can take 
          the task. This ensures that we do not have a race to the future, as 
          only one thread will be signaled at the block to try and take the task. */
    pthread_cond_signal(&pool->global_cond);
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
    }
    /* If a worker thread is attempting to claim the result of an internal submission: */
    /* Lock the worker down so that no other threads can access this worker. Search for the future's result. */
    pthread_mutex_lock(&future->creator->worker_lock);
    /* Check all three cases of the future's progress: */
    if (future->status == NOT_STARTED) {    /* If not yet started, have the thread work on the future itself. */
        list_remove(&future->elem);
        future->status = IN_PROGRESS;
        future->executor = local;
        pthread_mutex_unlock(&local->worker_lock);
        future->result = future->function(future->pool, future->func_args);
        pthread_mutex_lock(&local->worker_lock);
        future->status = COMPLETED;
        pthread_cond_broadcast(&future->task_complete);
        pthread_cond_broadcast(&local->worker_cond);
    } else if (future->status == IN_PROGRESS) { /* If started, start work helping. */
        /* Keep attempting to take futures from the thief worker to shorten their queue: */
        while (future->status != COMPLETED) {
            /* Switch to the thief's lock since we're now accessing their queue: */
            pthread_mutex_unlock(&future->creator->worker_lock);
            pthread_mutex_lock(&future->executor->worker_lock); /* If in progress, then executor worker must have been set. */
            while (!list_empty(&future->executor->local_queue)) {
                struct future * help_future = list_entry(list_pop_front(&future->executor->local_queue), struct future, elem);
                help_future->status = IN_PROGRESS;
                help_future->executor = local;
                pthread_mutex_unlock(&future->executor->worker_lock);
                help_future->result = help_future->function(help_future->pool, help_future->func_args);
                pthread_mutex_lock(&future->executor->worker_lock);
                help_future->status = COMPLETED;
                pthread_cond_broadcast(&help_future->task_complete);
                pthread_cond_broadcast(&future->executor->worker_cond);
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

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/