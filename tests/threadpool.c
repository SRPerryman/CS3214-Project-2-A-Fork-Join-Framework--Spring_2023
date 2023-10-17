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

//////////////////////////////////////////////////////////////////
/*               STRUCTS, ENUMS, AND THREAD_LOCAL               */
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
    pthread_cond_t complete;
    struct thread_pool * pool;
    struct worker * creator;
    struct worker * owner;
    enum future_status status;
    fork_join_task_t function;
    void * args;
    void * retval;
};

struct worker {
    pthread_t thread_id;
    struct thread_pool * pool;
    pthread_mutex_t lock;
    struct list local_queue;
    bool working;
    bool is_internal;           /* Variable to hold a boolean of whether the task is internal */
};

static thread_local struct worker * worker;
/*               STRUCTS, ENUMS, AND THREAD_LOCAL               */
//////////////////////////////////////////////////////////////////


////////////////////////////////////////////////////////////////////////////
/*                            HELPER FUNCTIONS                            */
static struct worker * create_worker(struct thread_pool * pool);
static void * worker_func(void * arg);
static struct future * create_future(void);



static struct worker *
create_worker(struct thread_pool * pool) {
    struct worker * worker = (struct worker *) malloc(sizeof(struct worker *));
    worker->pool = pool;
    pthread_mutex_init(&worker->lock, NULL);
    list_init(&worker->local_queue);
    worker->working = false;
    return worker;
}

static void *
worker_func(void * arg) {
    worker = arg;
    worker->thread_id = pthread_self();
    while (!worker->pool->shutting_down) {

    }
    return NULL;
}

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
/*                            HELPER FUNCTIONS                            */
////////////////////////////////////////////////////////////////////////////





////////////////////////////////////////////////////////////////////////////
/*                            CREATED FUNCTIONS                           */

/*                            CREATED FUNCTIONS                           */
////////////////////////////////////////////////////////////////////////////






////////////////////////////////////////////////////////////////////////////
/*                              GIVEN FUNCTIONS                           */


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

/*

    This function is suppose to shutdown the threadpool and join all the threads together
    then free the pool, the workers, and the pools variables.

*/
void 
thread_pool_shutdown_and_destroy(struct thread_pool *pool) {

    // we need to set our shutdown variable and broadcast the condition var and it must be done atomatically
    pthread_mutex_lock(&pool->global_lock);
    pool->shutting_down = true;
    pthread_cond_broadcast(&pool->global_cond);
    pthread_mutex_unlock(&pool->global_lock);

    // join all the threads based on how many workers there are
    for(int i = 0; i < pool->num_workers; i++){
        // pthread_join(&pool->workers->thread_id[i], NULL);    
                                                            /*
                                                                This join needs to the thread_ids of the workers
                                                                However it appears not to like this. Should I make a feild in threadpool
                                                                called thread_id? Does workers need it?
                                                            */
    }
    
    // free everything to prevent memory leaks

    free(pool);     /* Freeing the pool */
    free(worker);   /* Freeing the workers */
}

struct future * 
thread_pool_submit(struct thread_pool *pool, fork_join_task_t task, void * data) {
    /* Will need to add an else-branch for internal queue check later */
    pthread_mutex_lock(&pool->global_lock);
    struct future * future = create_future();
    future->pool = pool;
    future->function = task;
    future->args = data;

    // Internal check
    if(future->creator->is_internal){
        pthread_mutex_lock(&worker->lock);                      /* We aquire the worker lock */
        list_push_back(&worker->local_queue, &future ->elem);   /* Push the task onto the local worker queue */
        pthread_mutex_unlock(&worker->lock);                    /* We release the worker lock */
        pthread_cond_broadcast(&pool->global_cond);             /* Do we need to broadcast this? Check to see if this can be removed*/
        return future;
    }

    list_push_back(&pool->global_queue, &future->elem);
    pthread_mutex_unlock(&pool->global_lock);
    return future;
}



void * 
future_get(struct future * future) {
    // return future->return_data;
    return NULL;
}

/*
    This Method is a client side function nver called by the threadpool
    all it needs to do is free the future argument it was given.
*/
void 
future_free(struct future * future) {

    free(future);
}



/*                              GIVEN FUNCTIONS                           */
////////////////////////////////////////////////////////////////////////////

