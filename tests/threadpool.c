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
    pthread_mutex_t /* All data lock */ global_lock;
    pthread_cond_t  /* Global queue condition */ global_cond;
    int num_workers;
    struct worker ** workers;
    struct list global_queue;
    bool shutting_down;
};

static enum future_status {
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

static struct worker {
    pthread_t thread_id;
    struct thread_pool * pool;
    pthread_mutex_t lock;
    struct list local_queue;
    bool working;
};

static thread_local struct worker * worker;
/*               STRUCTS, ENUMS, AND THREAD_LOCAL               */
//////////////////////////////////////////////////////////////////


////////////////////////////////////////////////////////////////////////////
/*                            HELPER FUNCTIONS                            */
static struct worker * create_worker(struct thread_pool * pool);
static void * worker_func(void * arg);
static struct future * create_future(void);
/*                            HELPER FUNCTIONS                            */
////////////////////////////////////////////////////////////////////////////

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
