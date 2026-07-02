#define _POSIX_C_SOURCE 200809L

#include "thpool/thpool.h"

#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#if defined(_POSIX_CLOCK_SELECTION) && (_POSIX_CLOCK_SELECTION >= 0) && defined(CLOCK_MONOTONIC)
#define THPOOL_HAS_CONDATTR_SETCLOCK 1
#else
#define THPOOL_HAS_CONDATTR_SETCLOCK 0
#endif

typedef enum thpool_future_state {
    THPOOL_FUTURE_PENDING,
    THPOOL_FUTURE_RUNNING,
    THPOOL_FUTURE_FINISHED,
    THPOOL_FUTURE_CANCELLED,
} thpool_future_state;

typedef struct thpool_task {
    void *(*function)(void *);
    void *argument;
    thpool_future *future;
    struct thpool_task *next;
} thpool_task;

struct thpool_future {
    pthread_mutex_t mutex;
    pthread_cond_t finished_or_cancelled;
    clockid_t clock_id;
    thpool_future_state state;
    size_t refs;
    void *result;
};

struct thpool {
    pthread_mutex_t mutex;
    pthread_cond_t new_task_or_shutdown;
    pthread_t *threads;
    size_t num_threads;
    size_t active_threads;
    thpool_task *queue_head;
    thpool_task *queue_tail;
    bool is_shutting_down;
    bool detach_on_shutdown;
};

static int
thpool_cond_init_for_future(pthread_cond_t *cond, clockid_t *clock_id)
{
    pthread_condattr_t attr;
    int rc = pthread_condattr_init(&attr);
    if (rc != 0) {
        return rc;
    }

    *clock_id = CLOCK_REALTIME;
#if THPOOL_HAS_CONDATTR_SETCLOCK
    if (pthread_condattr_setclock(&attr, CLOCK_MONOTONIC) == 0) {
        *clock_id = CLOCK_MONOTONIC;
    }
#endif

    rc = pthread_cond_init(cond, &attr);
    pthread_condattr_destroy(&attr);
    return rc;
}

static thpool_future *
thpool_future_create(void)
{
    thpool_future *future = malloc(sizeof(*future));
    if (future == NULL) {
        return NULL;
    }

    if (pthread_mutex_init(&future->mutex, NULL) != 0) {
        free(future);
        return NULL;
    }

    if (thpool_cond_init_for_future(&future->finished_or_cancelled, &future->clock_id) != 0) {
        pthread_mutex_destroy(&future->mutex);
        free(future);
        return NULL;
    }

    future->state = THPOOL_FUTURE_PENDING;
    future->refs = 2;
    future->result = NULL;
    return future;
}

static void
thpool_future_destroy_storage(thpool_future *future)
{
    pthread_mutex_destroy(&future->mutex);
    pthread_cond_destroy(&future->finished_or_cancelled);
    free(future);
}

static void
thpool_future_release(thpool_future *future)
{
    bool should_destroy = false;

    pthread_mutex_lock(&future->mutex);
    future->refs--;
    should_destroy = (future->refs == 0);
    pthread_mutex_unlock(&future->mutex);

    if (should_destroy) {
        thpool_future_destroy_storage(future);
    }
}

static thpool_task *
thpool_task_create(void *(*function)(void *), void *argument)
{
    thpool_task *task = malloc(sizeof(*task));
    if (task == NULL) {
        return NULL;
    }

    task->future = thpool_future_create();
    if (task->future == NULL) {
        free(task);
        return NULL;
    }

    task->function = function;
    task->argument = argument;
    task->next = NULL;
    return task;
}

static void
thpool_task_release(thpool_task *task)
{
    thpool_future_release(task->future);
    free(task);
}

static void
thpool_task_release_unpublished(thpool_task *task)
{
    thpool_future *future = task->future;

    free(task);
    thpool_future_destroy_storage(future);
}

static void
thpool_queue_push(thpool *pool, thpool_task *task)
{
    if (pool->queue_tail == NULL) {
        pool->queue_head = task;
    } else {
        pool->queue_tail->next = task;
    }
    pool->queue_tail = task;
}

static thpool_task *
thpool_queue_pop(thpool *pool)
{
    thpool_task *task = pool->queue_head;

    pool->queue_head = task->next;
    if (pool->queue_head == NULL) {
        pool->queue_tail = NULL;
    }
    task->next = NULL;
    return task;
}

static void
thpool_cancel_queued_tasks(thpool *pool)
{
    for (thpool_task *task = pool->queue_head; task != NULL; task = task->next) {
        thpool_future *future = task->future;

        pthread_mutex_lock(&future->mutex);
        if (future->state == THPOOL_FUTURE_PENDING) {
            future->state = THPOOL_FUTURE_CANCELLED;
            pthread_cond_broadcast(&future->finished_or_cancelled);
        }
        pthread_mutex_unlock(&future->mutex);
    }
}

static void
thpool_destroy_storage(thpool *pool)
{
    pthread_mutex_destroy(&pool->mutex);
    pthread_cond_destroy(&pool->new_task_or_shutdown);
    free(pool->threads);
    free(pool);
}

static void *
thpool_worker_fn(void *arg)
{
    thpool *pool = arg;

    for (;;) {
        pthread_mutex_lock(&pool->mutex);
        while (pool->queue_head == NULL && !pool->is_shutting_down) {
            pthread_cond_wait(&pool->new_task_or_shutdown, &pool->mutex);
        }

        if (pool->queue_head == NULL && pool->is_shutting_down) {
            bool should_destroy_pool = false;

            pool->active_threads--;
            should_destroy_pool = (pool->active_threads == 0 && pool->detach_on_shutdown);
            pthread_mutex_unlock(&pool->mutex);

            if (should_destroy_pool) {
                thpool_destroy_storage(pool);
            }
            return NULL;
        }

        thpool_task *task = thpool_queue_pop(pool);
        pthread_mutex_unlock(&pool->mutex);

        thpool_future *future = task->future;
        bool should_run = false;

        pthread_mutex_lock(&future->mutex);
        if (future->state == THPOOL_FUTURE_PENDING) {
            future->state = THPOOL_FUTURE_RUNNING;
            should_run = true;
        }
        pthread_mutex_unlock(&future->mutex);

        if (should_run) {
            void *result = task->function(task->argument);

            pthread_mutex_lock(&future->mutex);
            future->result = result;
            future->state = THPOOL_FUTURE_FINISHED;
            pthread_cond_broadcast(&future->finished_or_cancelled);
            pthread_mutex_unlock(&future->mutex);
        }

        thpool_task_release(task);
    }
}

int
thpool_create(size_t num_threads, thpool **poolp)
{
    thpool *pool = NULL;

    if (poolp == NULL) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }
    *poolp = NULL;

    if (num_threads == 0) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }
    if (num_threads > SIZE_MAX / sizeof(pthread_t)) {
        return THPOOL_ERROR_CANNOT_ALLOCATE;
    }

    pool = calloc(1, sizeof(*pool));
    if (pool == NULL) {
        return THPOOL_ERROR_CANNOT_ALLOCATE;
    }

    pool->threads = calloc(num_threads, sizeof(*pool->threads));
    if (pool->threads == NULL) {
        free(pool);
        return THPOOL_ERROR_CANNOT_ALLOCATE;
    }

    if (pthread_mutex_init(&pool->mutex, NULL) != 0) {
        free(pool->threads);
        free(pool);
        return THPOOL_ERROR_CANNOT_ALLOCATE;
    }
    if (pthread_cond_init(&pool->new_task_or_shutdown, NULL) != 0) {
        pthread_mutex_destroy(&pool->mutex);
        free(pool->threads);
        free(pool);
        return THPOOL_ERROR_CANNOT_ALLOCATE;
    }

    pool->num_threads = num_threads;
    pool->active_threads = 0;
    pool->queue_head = NULL;
    pool->queue_tail = NULL;
    pool->is_shutting_down = false;
    pool->detach_on_shutdown = false;

    size_t started_threads = 0;
    for (size_t i = 0; i < num_threads; i++) {
        if (pthread_create(&pool->threads[i], NULL, thpool_worker_fn, pool) != 0) {
            pthread_mutex_lock(&pool->mutex);
            pool->is_shutting_down = true;
            pthread_cond_broadcast(&pool->new_task_or_shutdown);
            pthread_mutex_unlock(&pool->mutex);

            for (size_t j = 0; j < started_threads; j++) {
                pthread_join(pool->threads[j], NULL);
            }
            thpool_destroy_storage(pool);
            return THPOOL_ERROR_CANNOT_ALLOCATE;
        }
        pool->active_threads++;
        started_threads++;
    }

    *poolp = pool;
    return THPOOL_OK;
}

int
thpool_submit(thpool *pool, void *(*function)(void *), void *argument, thpool_future **futurep)
{
    thpool_task *task = NULL;

    if (futurep != NULL) {
        *futurep = NULL;
    }
    if (pool == NULL || function == NULL || futurep == NULL) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }

    task = thpool_task_create(function, argument);
    if (task == NULL) {
        return THPOOL_ERROR_CANNOT_ALLOCATE;
    }

    pthread_mutex_lock(&pool->mutex);
    if (pool->is_shutting_down) {
        pthread_mutex_unlock(&pool->mutex);
        thpool_task_release_unpublished(task);
        return THPOOL_ERROR_SHUTTING_DOWN;
    }

    thpool_queue_push(pool, task);
    *futurep = task->future;
    pthread_cond_signal(&pool->new_task_or_shutdown);
    pthread_mutex_unlock(&pool->mutex);

    return THPOOL_OK;
}

void
thpool_shutdown(thpool *pool, bool wait, bool cancel_pending)
{
    if (pool == NULL) {
        return;
    }

    pthread_mutex_lock(&pool->mutex);
    pool->is_shutting_down = true;
    pool->detach_on_shutdown = !wait;
    if (cancel_pending) {
        thpool_cancel_queued_tasks(pool);
    }

    if (!wait) {
        for (size_t i = 0; i < pool->num_threads; i++) {
            pthread_detach(pool->threads[i]);
        }
    }

    pthread_cond_broadcast(&pool->new_task_or_shutdown);
    pthread_mutex_unlock(&pool->mutex);

    if (wait) {
        for (size_t i = 0; i < pool->num_threads; i++) {
            pthread_join(pool->threads[i], NULL);
        }
        thpool_destroy_storage(pool);
    }
}

int
thpool_future_cancel(thpool_future *future)
{
    int result = THPOOL_OK;

    if (future == NULL) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }

    pthread_mutex_lock(&future->mutex);
    switch (future->state) {
    case THPOOL_FUTURE_PENDING:
        future->state = THPOOL_FUTURE_CANCELLED;
        pthread_cond_broadcast(&future->finished_or_cancelled);
        break;
    case THPOOL_FUTURE_CANCELLED:
        break;
    case THPOOL_FUTURE_RUNNING:
    case THPOOL_FUTURE_FINISHED:
        result = THPOOL_ERROR_CANNOT_CANCEL;
        break;
    }
    pthread_mutex_unlock(&future->mutex);

    return result;
}

static bool
thpool_timeout_is_valid(const struct timeval *timeout)
{
    return timeout->tv_sec >= 0 && timeout->tv_usec >= 0 && timeout->tv_usec < 1000000;
}

static int
thpool_make_deadline(clockid_t clock_id, const struct timeval *timeout, struct timespec *deadline)
{
    if (!thpool_timeout_is_valid(timeout)) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }
    if (clock_gettime(clock_id, deadline) != 0) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }

    deadline->tv_sec += timeout->tv_sec;
    deadline->tv_nsec += timeout->tv_usec * 1000;
    while (deadline->tv_nsec >= 1000000000L) {
        deadline->tv_sec++;
        deadline->tv_nsec -= 1000000000L;
    }

    return THPOOL_OK;
}

int
thpool_future_get_result(thpool_future *future, void **resultp, const struct timeval *timeout)
{
    struct timespec deadline;

    if (future == NULL) {
        return THPOOL_ERROR_INVALID_ARGUMENT;
    }
    if (timeout != NULL) {
        int rc = thpool_make_deadline(future->clock_id, timeout, &deadline);
        if (rc != THPOOL_OK) {
            return rc;
        }
    }

    pthread_mutex_lock(&future->mutex);
    while (future->state != THPOOL_FUTURE_FINISHED && future->state != THPOOL_FUTURE_CANCELLED) {
        if (timeout == NULL) {
            pthread_cond_wait(&future->finished_or_cancelled, &future->mutex);
        } else {
            int rc = pthread_cond_timedwait(&future->finished_or_cancelled, &future->mutex, &deadline);
            if (rc == ETIMEDOUT) {
                pthread_mutex_unlock(&future->mutex);
                return THPOOL_ERROR_TIMED_OUT;
            }
            if (rc != 0) {
                pthread_mutex_unlock(&future->mutex);
                return THPOOL_ERROR_INVALID_ARGUMENT;
            }
        }
    }

    if (future->state == THPOOL_FUTURE_CANCELLED) {
        pthread_mutex_unlock(&future->mutex);
        return THPOOL_ERROR_CANCELLED;
    }

    if (resultp != NULL) {
        *resultp = future->result;
    }
    pthread_mutex_unlock(&future->mutex);

    return THPOOL_OK;
}

static bool
thpool_future_has_state(thpool_future *future, thpool_future_state state)
{
    bool matches = false;

    if (future == NULL) {
        return false;
    }

    pthread_mutex_lock(&future->mutex);
    matches = (future->state == state);
    pthread_mutex_unlock(&future->mutex);

    return matches;
}

bool
thpool_future_is_cancelled(thpool_future *future)
{
    return thpool_future_has_state(future, THPOOL_FUTURE_CANCELLED);
}

bool
thpool_future_is_running(thpool_future *future)
{
    return thpool_future_has_state(future, THPOOL_FUTURE_RUNNING);
}

bool
thpool_future_is_finished(thpool_future *future)
{
    return thpool_future_has_state(future, THPOOL_FUTURE_FINISHED);
}

void
thpool_future_destroy(thpool_future *future)
{
    if (future == NULL) {
        return;
    }

    thpool_future_release(future);
}
