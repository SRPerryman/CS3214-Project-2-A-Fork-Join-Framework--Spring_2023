#define _GNU_SOURCE
#define thread_local _Thread_local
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

/*------------------------------------------------------------------*/
/*               STRUCTS, ENUMS, AND THE THREAD_LOCAL               */
/*------------------------------------------------------------------*/

struct thread_pool {
    pthread_mutex_t global_lock;    /* All data lock */
    pthread_cond_t global_cond;     /* Global queue condition */
    int num_workers;                /* Number of workers in the tp */
    struct worker ** workers;       /* Call to the worker struct */
    struct list global_queue;       /* The global queue of tasks that need to be done */
    bool shutting_down;             /* Threadpool shutdown flag*/
};

enum future_status {
    NOT_STARTED, 
    IN_PROGRESS, 
    COMPLETE
};

struct future {
    struct list_elem elem;
    pthread_cond_t complete;        /* Condition for threads to wait if future is not yet complete. */
    struct thread_pool * pool;      /* For storing the pool. Needed to call future->function(struct pool*, void* data) */
    struct worker * creator;        /* Stores who created the tasks. Will be assigned the thread_local variable in create_future() */
    struct worker * owner;          /* Stores who owns the job. If job is owned (aka in progress), threads attempting to steal will skip */
    enum future_status status;      /* The enum for storing the progress of the future */
    fork_join_task_t function;      /* The function pointer */
    void * args;                    /* The arguments to the function */
    void * retval;                  /* The return value */
};

struct worker {
    pthread_t thread_id;
    struct thread_pool * pool;
    pthread_mutex_t lock;
    struct list local_queue;
    bool working;
};

static thread_local struct worker * worker;
/*------------------------------------------------------------------*/
/*               STRUCTS, ENUMS, AND THE THREAD_LOCAL               */
/*------------------------------------------------------------------*/


/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/

static struct worker * create_worker(struct thread_pool * pool);
static struct future * create_future(void);
static void * worker_func(void * arg);
static void execute_future(struct future * future);

/*------------------------------------------------------------------------*/

static struct worker *
create_worker(struct thread_pool * pool) {
    struct worker * worker = (struct worker *) malloc(sizeof(struct worker));
    worker->pool = pool;
    pthread_mutex_init(&worker->lock, NULL);
    list_init(&worker->local_queue);
    worker->working = false;
    return worker;
}

/*------------------------------------------------------------------------*/

static struct future * 
create_future(void) {
    struct future * future = (struct future *) malloc(sizeof(struct future));
    pthread_cond_init(&future->complete, NULL);
    future->creator = worker;
    future->owner = NULL;
    future->status = NOT_STARTED;
    future->retval = NULL;
    return future;
}

/*------------------------------------------------------------------------*/

static void *
worker_func(void * arg) {
    worker = arg;
    worker->thread_id = pthread_self();
    while (!worker->pool->shutting_down) {
        while (list_empty(&worker->pool->global_queue)) {
            /* Attempt work helping */
        }
        if (!list_empty(&worker->pool->global_queue)) {
            pthread_mutex_lock(&worker->pool->global_lock);
            list_push_back(&worker->local_queue, list_pop_front(&worker->pool->global_queue));
            pthread_mutex_unlock(&worker->pool->global_lock);
            execute_future(list_entry(list_pop_front(&worker->local_queue), struct future, elem));
        }
    }
    return NULL;
}

/*------------------------------------------------------------------------*/

static void
execute_future(struct future * future) {
    future->owner = worker;
    worker->working = true;
    future->status = IN_PROGRESS;
    future->retval = future->function(future->pool, future->args);
    future->status = COMPLETE;
    worker->working = false;
    future->owner = NULL;
    pthread_cond_broadcast(&future->complete);
}

/*------------------------------------------------------------------------*/

static void
worker_destroy(struct worker * worker) {
    pthread_join(worker->thread_id, NULL);
    while (!list_empty(&worker->local_queue)) {
        list_pop_front(&worker->local_queue);
    }
    pthread_mutex_destroy(&worker->lock);
    free(worker);
}

/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/



/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/

struct thread_pool * 
thread_pool_new(int nthreads) {
    worker = NULL;
    struct thread_pool * pool = (struct thread_pool *) malloc(sizeof(struct thread_pool));
    pthread_mutex_init(&pool->global_lock, NULL);
    pthread_cond_init(&pool->global_cond, NULL);
    pool->workers = (struct worker **) malloc(nthreads * sizeof(struct worker *));
    pool->shutting_down = false;
    pthread_t threads[nthreads];
    for (int i = 0; i < nthreads; i++) {
        pool->workers[i] = create_worker(pool);
        int rc = pthread_create(&threads[i], NULL, worker_func, pool->workers[i]);
        if (rc != 0) {
            errno = rc;
            perror("pthread_create");
        } else {
            pool->num_workers++;
        }
    }
    return pool;
}

/*------------------------------------------------------------------------------*/

struct future * 
thread_pool_submit(struct thread_pool *pool, fork_join_task_t task, void * data) {
    /* Will need to add an else-branch for internal queue check later */
    pthread_mutex_lock(&pool->global_lock);
    struct future * future = create_future();
    future->pool = pool;
    future->function = task;
    future->args = data;
    list_push_back(&pool->global_queue, &future->elem);
    pthread_mutex_unlock(&pool->global_lock);
    return future;
}

/*------------------------------------------------------------------------------*/

void *
future_get(struct future * future) {
    pthread_mutex_lock(&future->pool->global_lock);
    while (future->status != COMPLETE) {
        if (worker != NULL) {
            if (future->status == NOT_STARTED) {
                list_remove(&future->elem);
                execute_future(future);
            }
            else {
                /* Attempt to work help/steal */
            }
        } else {
            pthread_cond_wait(&future->complete, &future->pool->global_lock);
        }
    }
    return future->retval;
}

/*------------------------------------------------------------------------------*/

void
future_free(struct future * future) {
    pthread_cond_destroy(&future->complete);
    future->pool = NULL;
    future->creator = NULL;
    future->owner = NULL;
    free(future);
}

/*------------------------------------------------------------------------------*/

void 
thread_pool_shutdown_and_destroy(struct thread_pool * pool) {
    pthread_mutex_lock(&pool->global_lock);
    pool->shutting_down = true;
    for (int i = 0; i < pool->num_workers; i++) {
        worker_destroy(pool->workers[i]);
    }
    while (!list_empty(&pool->global_queue)) {
        list_pop_front(&pool->global_queue);
    }
    pthread_mutex_unlock(&pool->global_lock);

}

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/