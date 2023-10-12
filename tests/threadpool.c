#define _GNU_SOURCE
#include <pthread.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>

#include "threadpool.h"
#include "list.h"

struct thread_pool {
    pthread_mutex_t /* global_queue */ global_lock;     /* This lock is for ensuring only one thread accesses the global queue */
    pthread_cond_t /* global_queue */ empty_queue;      /* This condition is to wait such that threads do not access the global queue when it is empty */
    struct list /* struct future */ global_queue;       /* The global queue for external threads to submit futures to */
    struct worker * workers;                            /* The array of worker threads */
    bool shutting_down;                                 /* The boolean flag to check if pool is shutting down. If true, finish all current tasks and quit. */
};

enum Fut_Statuses{      // Enum for the statuses of the Future tasks that are:
    NOTSTARTED,               // waiting in the queue and not started
    INPROGRESS,               // currently being worked on
    COMPLETED                 // Finished
}

struct future {
    struct list_elem elem;                              /* For adding to any list, global, local, or complete */
    struct worker * future_owner;                       /* The first thread to take this task. Will set when the thread starts working on the task */
    pthread_mutex_t /* task and data */ data_lock;      /* The lock on which worker thread can access the data */
    pthread_cond_t data_cond;                           /* The conditional variable for the future tasks */
    enum Fut_Statuses status;                           /* A variable to hold the status of the tasks in the worker queue */
    fork_join_task_t task;                              /* The function pointer, called by future->task(data) */
    void * data;                                        /* The data to pass into the function */
    void * return_data;                                 /* To store the returned data after running the function */
};

struct worker {
    struct list /* struct future */ local_queue;        /* The list of futures local to the thread */
};

static struct thread_pool * pool;

struct thread_pool * 
thread_pool_new(int nthreads) {
    pthread_mutex_init(&pool->global_lock, NULL);
    phtread_cond_init(&pool->empty_queue, NULL);
    struct worker new_threads[nthreads];
    pool->workers = new_threads;
    for (int i = 0; i < nthreads; i++) {
        // int rc = pthread_create()
    }
    return pool;
}

void 
thread_pool_shutdown_and_destroy(struct thread_pool *tpool) {

    // we need to set our shutdown variable and broadcast the condition var and it must be done atomatically
    pthread_mutex_lock(&tpool->global_lock);

    tpool -> shutting_down = true;                  /* Set the shutting down flag to true */
    pthread_cond_broadcast(&tpool -> empty_queue);  /* Broadcast to everyone that the pool is shutting down */

    pthread_mutex_unlock(&tpool->global_lock);


    // join all the threads


    // free everything to prevent memory leaks
    free(tpool);
}


/*
* Submit a fork join task to the thread pool and return a
* future. The returned future can be used in future_get()
* to obtain the result.
* ’pool’ - the pool to which to submit
* ’task’ - the task to be submitted.
* ’data’ - data to be passed to the task’s function
*
* Returns a future representing this computation.
*/

struct future * 
thread_pool_submit(struct thread_pool *pool, fork_join_task_t task, void * data) {

    // Set up the future task that needs to be submitted
    struct future *f;
    f -> status = NOTSTARTED;   /* Enum status of future task */
    f -> task = task;           /* Task being done by the future */
    f -> data = data;           /* Data being passed into future task */
    f -> return_data = NULL;    /* The data being returned, currently set to NULL since no return was made as of yet*/

    // Init lock and conditionals for futures
    pthread_mutex_init(&f->data_lock, NULL);
    pthread_cond_init(&f->data_cond, NULL);

    // We need to check to see if the task submitted is an external or internal submission

    


    return NULL; // Will eventually be return f when finished
}

void * 
future_get(struct future * future) {
    return future->return_data;
}

void 
future_free(struct future * future) {
    pthread_mutex_destroy(&future->data_lock);
    free(future->task);
    free(future->data);
    free(future->return_data);
    free(future);
}