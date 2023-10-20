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
    pthread_t *thread_id;
    struct list worker_theft_list;
};

enum future_status {
    NOT_STARTED, 
    IN_PROGRESS, 
    COMPLETE
};

struct future {

    struct worker * owner;          /* Stores who owns the job. If job is owned (aka in progress), threads attempting to steal will skip */
    

    struct list_elem elem;
    pthread_cond_t complete;        /* Condition for threads to wait if future is not yet complete. */
    pthread_mutex_t future_lock;
    struct worker * creator;        /* Stores who created the tasks. Will be assigned the thread_local variable in create_future() */
    struct thread_pool * pool;      /* For storing the pool. Needed to call future->function(struct pool*, void* data) */
    enum future_status status;      /* The enum for storing the progress of the future */
    fork_join_task_t function;      /* The function pointer */
    void * args;                    /* The arguments to the function */
    void * retval;                  /* The return value */
};

struct worker {
    pthread_t thread_id;
    bool working;

    bool internal;
    struct thread_pool * pool;
    pthread_mutex_t lock;
    struct list local_queue;
    struct list_elem elem;
    
};

static thread_local struct worker * worker;
/*------------------------------------------------------------------*/
/*               STRUCTS, ENUMS, AND THE THREAD_LOCAL               */
/*------------------------------------------------------------------*/


/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/

// static struct worker * create_worker(struct thread_pool * pool);
static struct future * create_future(void);
static void * worker_func(void * arg);
//static void execute_future(struct future * future);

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
create_future(void) {
    struct future * future = (struct future *) malloc(sizeof(struct future));
    pthread_cond_init(&future->complete, NULL);
    pthread_mutex_init(&future->future_lock, NULL);
    future->creator = worker;
    future->owner = NULL;
    future->status = NOT_STARTED;
    future->retval = NULL;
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

    worker = (struct worker*) malloc(sizeof (struct worker));   /* Give worker dynamically allocated memory */
    worker->pool = arg;                                         /* Set the worker pool to the passed arg */
    worker->internal = true;                                    /* Set internal to true */

    struct future* f = NULL;
    struct list_elem* e = NULL;
    pthread_mutex_lock(&worker->pool->global_lock);
    list_push_front(&worker->pool->worker_theft_list, &worker->elem);
    pthread_mutex_unlock(&worker->pool->global_lock);

    while(worker->pool->shutting_down != true){                 /* Do while the pool is not shutting down*/

        pthread_mutex_lock(&worker->pool->global_lock);         /* Lock the worker pool so we can alter it */
        if(!list_empty(&worker->pool->global_queue)){           /* So long as the workers pool is not empty */          

            e = list_pop_back(&worker->pool->global_queue);     /* Pop the element from the back of the queue to get the job for the worker */
            pthread_mutex_unlock(&worker->pool->global_lock);
            f = list_entry(e, struct future, elem);             /* Set the future task to the elem e we got earlier */
            pthread_mutex_lock(&f->future_lock);
            f->creator = worker;                                /* Set the futures creator to worker */
            f->status = IN_PROGRESS;                            /* Set the futures status to in progress */
            f->creator->working = true;                         /* Set the futures worker workeing to true so it cant be used until finished */
            pthread_mutex_unlock(&f->future_lock);
            f->retval = f->function(worker->pool, f->args);     /* Do the function to get futures retval */
            pthread_mutex_lock(&f->future_lock);
            f->status = COMPLETE;                               /* Set the future task to complete */
            f->creator->working = false;                        /* Set the futures worker workeing to false cause it finished its assigned task */
            pthread_cond_signal(&f->complete);                  /* Signal that the task is complete */
            pthread_mutex_unlock(&f->future_lock);
            continue;
        }
        // else{
        //     // Work stealing in here?
        //     continue;
        // }
        pthread_cond_wait(&worker->pool->global_cond,&worker->pool->global_lock);
        pthread_mutex_unlock(&worker->pool->global_lock);

    }
    pthread_mutex_unlock(&worker->pool->global_lock);
    free(worker);


    return NULL;
}

/*------------------------------------------------------------------------*/

// static void
// execute_future(struct future * future) {
//     future->owner = worker;
//     worker->working = true;
//     future->status = IN_PROGRESS;
//     future->retval = future->function(future->pool, future->args);
//     future->status = COMPLETE;
//     worker->working = false;
//     future->owner = NULL;
//     pthread_cond_broadcast(&future->complete);
// }

/*------------------------------------------------------------------------*/

// static void
// worker_destroy(struct worker * worker) {
//     pthread_join(worker->thread_id, NULL);
//     while (!list_empty(&worker->local_queue)) {
//         list_pop_front(&worker->local_queue);
//     }
//     pthread_mutex_destroy(&worker->lock);
//     free(worker);
// }

/*------------------------------------------------------------------------*/
/*                            HELPER FUNCTIONS                            */
/*------------------------------------------------------------------------*/



/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/

struct thread_pool * 
thread_pool_new(int nthreads) {
    
    // Setting threadpool specs
    struct thread_pool * pool = (struct thread_pool *) malloc(sizeof(struct thread_pool));  /* Dynamically allocate memory for a threadpool pool */
    pool->thread_id = malloc(nthreads * sizeof*pool->thread_id);                            /* Dynamically allocate memory for the thread_ids of the pool */
    pool->shutting_down = false;                                                            /* Set the shutdown variable to the threadpool */
    pool-> num_workers = nthreads;


    // Initialize the worker specs
    worker = (struct worker*) malloc(sizeof (struct worker));                           /* Dynamically allocate memory for the workers */ 
    worker->internal = false;                                                           /* Set the the worker as not being an internal submission */
    pthread_mutex_init(&worker->lock, NULL);                                            /* Initialize the workers lock */

    // Initialize the lists, locks, and condition
    list_init(&pool->global_queue);                                                     /* Initialize the pools global queue */
    list_init(&pool->worker_theft_list);                                                /* Initialize the pools worker theft list */
    pthread_mutex_init(&pool->global_lock, NULL);                                       /* Initialize the pools global lock */
    pthread_cond_init(&pool->global_cond, NULL);                                        /* Initialize the pools condition variable */

    for (int i = 0; i < nthreads; i++) {
        // pool->workers[i] = create_worker(pool);
        int rc = pthread_create(&pool->thread_id[i], NULL, worker_func, pool);
        if (rc != 0) {
            errno = rc;
            perror("pthread_create");
        }
        // else{
        //     pool->num_workers++;
        // }
    }
    return pool;
}

/*------------------------------------------------------------------------------*/

struct future * 
thread_pool_submit(struct thread_pool *pool, fork_join_task_t task, void * data) {
    /* Will need to add an else-branch for internal queue check later */
    struct future * future = create_future();
    future->function = task;
    future->args = data;

    // Internal Check
    if(worker->internal == true){
        
        pthread_mutex_lock(&worker->lock); 
        list_push_back(&worker->local_queue,&future->elem);
        pthread_mutex_unlock(&worker->lock);
        pthread_cond_broadcast(&pool->global_cond);
        return future;
    }

    pthread_mutex_lock(&pool->global_lock);
    list_push_front(&pool->global_queue, &future->elem);
    pthread_cond_broadcast(&pool->global_cond);
    pthread_mutex_unlock(&pool->global_lock);
    return future;
}

/*------------------------------------------------------------------------------*/

void *
future_get(struct future * future) {



    //this is for future workers that are not internal
    // We still need to make that branch
    pthread_mutex_lock(&future->future_lock);
    while (future->status != COMPLETE) {
        // if (worker != NULL) {
            if (future->status == NOT_STARTED) {
                // We need to wait if future is called bvut not started
                pthread_cond_wait(&future-> complete, &future->future_lock);
                break;
            }
            else if(future->status == IN_PROGRESS){
                // Same with if its in progress we have to wait
                pthread_cond_wait(&future-> complete, &future->future_lock); 
                break;
            }
            else{
                // If its done we just dont do anything
                break;
            }
            
    }
    pthread_mutex_unlock(&future->future_lock);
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
    
    // Set the sut down variables atomically the broadcast to all threads in the pool
    pthread_mutex_lock(&pool->global_lock);
    pool->shutting_down = true;
    pthread_cond_broadcast(&pool->global_cond);
    pthread_mutex_unlock(&pool->global_lock);

    // Join all the threads
    for (int i = 0; i < pool->num_workers; i++) {
        pthread_join(pool->thread_id[i], NULL);
    }
}

/*------------------------------------------------------------------------------*/
/*                            THREADPOOL.H FUNCTIONS                            */
/*------------------------------------------------------------------------------*/