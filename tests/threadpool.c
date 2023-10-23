#define _GNU_SOURCE
#define thread_local _Thread_local
#include <pthread.h>
#include <stdio.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>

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
    // int worker_position;                /* For work stealing/helping? Can either be checked here or randomly generated elsewhere. */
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
static void execute_future(struct future * future);

/*------------------------------------------------------------------------*/

// static struct worker *
// create_worker(struct thread_pool * pool) {
//     struct worker * worker = (struct worker *) malloc(sizeof(struct worker));
//     worker->pool = pool;
//     pthread_mutex_init(&worker->lock, NULL);
//     list_init(&worker->local_queue);
//     worker->working = false;
//     return worker;
// }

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
    // worker = arg;
    // worker->thread_id = pthread_self();
    // while (!worker->pool->shutting_down) {
    //     while (list_empty(&worker->pool->global_queue)) {
    //         /* Attempt work helping */
    //     }
    //     if (!list_empty(&worker->pool->global_queue)) {
    //         pthread_mutex_lock(&worker->pool->global_lock);
    //         list_push_back(&worker->local_queue, list_pop_front(&worker->pool->global_queue));
    //         pthread_mutex_unlock(&worker->pool->global_lock);
    //         execute_future(list_entry(list_pop_front(&worker->local_queue), struct future, elem));
    //     }
    // }

    local = arg;
    struct future* f = NULL;
    struct list_elem* e = NULL;
    pthread_mutex_lock(&local->pool->global_lock);
    pthread_mutex_unlock(&local->pool->global_lock);

    while(!local->pool->shutting_down){                 /* Do while the pool is not shutting down*/

        pthread_mutex_lock(&local->pool->global_lock);         /* Lock the worker pool so we can alter it */
        if(!list_empty(&local->pool->global_queue)){           /* So long as the workers pool is not empty */          

            e = list_pop_back(&local->pool->global_queue);     /* Pop the element from the back of the queue to get the job for the worker */
            pthread_mutex_unlock(&local->pool->global_lock);
            f = list_entry(e, struct future, elem);             /* Set the future task to the elem e we got earlier */
            execute_future(f);
            continue;
        }
        // else{
        //     // Work stealing in here?
        //     continue;
        // }
        pthread_cond_wait(&local->pool->global_cond,&local->pool->global_lock);
        pthread_mutex_unlock(&local->pool->global_lock);

    }
    pthread_mutex_unlock(&local->pool->global_lock);
    free(local);


    return NULL;
}

/*------------------------------------------------------------------------*/

static void
execute_future(struct future * future) {
    future->executor = local;
    future->status = IN_PROGRESS;
    future->result = future->function(future->pool, future->func_args);
    future->status = COMPLETED;
    future->executor = NULL;
    pthread_cond_broadcast(&future->task_complete);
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

    /* Lock the global lock so that we can start setting up the worker threads and running them */
    pthread_mutex_lock(&pool->global_lock);
    for (int i = 0; i < nthreads; i++) {
        /* Sets up all the worker structs to be passed to the thread function (worker_func) */
        pool->pool_workers[i] = (struct worker *) malloc(sizeof(struct worker));
        pthread_mutex_init(&pool->pool_workers[i]->worker_lock, NULL);
        pthread_cond_init(&pool->pool_workers[i]->worker_cond, NULL);
        // pool->pool_workers[i]->worker_position = i;
        pool->pool_workers[i]->thread_id = thread_ids[i];
        pool->pool_workers[i]->pool = pool;
        list_init(&pool->pool_workers[i]->local_queue);

        /* Initializes all the threads */
        int rc = pthread_create(&pool->pool_workers[i]->thread_id, NULL, worker_func, pool->pool_workers[i]);
        if (rc != 0) {
            errno = rc;
            perror("pthread_create");
        }
    }
    /* Unlock the global lock and return the pool to the external thread. */
    pthread_mutex_unlock(&pool->global_lock);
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
    } else { /* If a worker thread is attempting to claim the result of an internal submission: */
        /* Lock the worker down so that no other threads can access this worker. Search for the future's result. */
        pthread_mutex_lock(&future->creator->worker_lock);
        /* Check all three cases of the future's progress: */
        if (future->status == NOT_STARTED) {    /* If not yet started, have the thread work on the future itself. */
            list_remove(&future->elem);         /* Since it's internal and we already have the worker's lock locked, we can remove the future. */
            future->executor = local;           /* Sets the executor to itself (could also use future->creator as it's the same) */
            future->status = IN_PROGRESS;       /* Sets the future's status to IN_PROGRESS here so that access is still protected. */

            /* Temporarily unlocks the lock to execute the future. Locks so final unlocking does not double unlock. */
            pthread_mutex_unlock(&future->creator->worker_lock);
            future->result = future->function(future->pool, future->func_args);
            pthread_mutex_lock(&future->creator->worker_lock);

            future->status = COMPLETED;
            /* This broadcast is in the situation where a future generates more than three internal futures
               and more than three worker threads exist. The original thread finishes a future, one work helper
               is executing a future, and a third thread is waiting. In this case, the broadcast signals to the
               third (and more) threads that there may be a future to steal and execute. */
            pthread_cond_broadcast(&local->worker_cond);
        } else if (future->status == IN_PROGRESS) { /* If started, start work helping. */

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
    
    // Set the sut down variables atomically the broadcast to all threads in the pool
    pthread_mutex_lock(&pool->global_lock);
    pool->shutting_down = true;
    pthread_cond_broadcast(&pool->global_cond);
    pthread_mutex_unlock(&pool->global_lock);

    // Join all the threads
    for (int i = 0; i < pool->num_workers; i++) {
        pthread_join(pool->pool_workers[i]->thread_id, NULL);
    }
}

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/