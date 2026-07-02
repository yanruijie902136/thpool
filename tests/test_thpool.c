#define _POSIX_C_SOURCE 200809L

#include "thpool/thpool.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

typedef int (*test_fn)(void);

typedef struct test_case {
    const char *name;
    test_fn function;
} test_case;

typedef struct gate {
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    bool open;
    size_t waiters;
} gate;

typedef struct gate_task_arg {
    gate *sync;
    void *result;
} gate_task_arg;

typedef struct value_task_arg {
    int input;
    int output;
} value_task_arg;

static int
fail_at(const char *file, int line, const char *expr)
{
    fprintf(stderr, "%s:%d: expectation failed: %s\n", file, line, expr);
    return 1;
}

#define EXPECT_TRUE(expr) \
    do { \
        if (!(expr)) { \
            return fail_at(__FILE__, __LINE__, #expr); \
        } \
    } while (0)

#define EXPECT_EQ_INT(actual, expected) \
    do { \
        int actual_value = (actual); \
        int expected_value = (expected); \
        if (actual_value != expected_value) { \
            fprintf(stderr, "%s:%d: expected %s == %s, got %d and %d\n", \
                __FILE__, __LINE__, #actual, #expected, actual_value, expected_value); \
            return 1; \
        } \
    } while (0)

#define EXPECT_EQ_PTR(actual, expected) \
    do { \
        const void *actual_value = (actual); \
        const void *expected_value = (expected); \
        if (actual_value != expected_value) { \
            fprintf(stderr, "%s:%d: expected %s == %s, got %p and %p\n", \
                __FILE__, __LINE__, #actual, #expected, actual_value, expected_value); \
            return 1; \
        } \
    } while (0)

static void
gate_init(gate *sync)
{
    pthread_mutex_init(&sync->mutex, NULL);
    pthread_cond_init(&sync->cond, NULL);
    sync->open = false;
    sync->waiters = 0;
}

static void
gate_destroy(gate *sync)
{
    pthread_mutex_destroy(&sync->mutex);
    pthread_cond_destroy(&sync->cond);
}

static void
gate_wait_until_waiters(gate *sync, size_t waiters)
{
    pthread_mutex_lock(&sync->mutex);
    while (sync->waiters < waiters) {
        pthread_cond_wait(&sync->cond, &sync->mutex);
    }
    pthread_mutex_unlock(&sync->mutex);
}

static void
gate_open(gate *sync)
{
    pthread_mutex_lock(&sync->mutex);
    sync->open = true;
    pthread_cond_broadcast(&sync->cond);
    pthread_mutex_unlock(&sync->mutex);
}

static void *
gate_task(void *arg)
{
    gate_task_arg *task_arg = arg;
    gate *sync = task_arg->sync;

    pthread_mutex_lock(&sync->mutex);
    sync->waiters++;
    pthread_cond_broadcast(&sync->cond);
    while (!sync->open) {
        pthread_cond_wait(&sync->cond, &sync->mutex);
    }
    pthread_mutex_unlock(&sync->mutex);

    return task_arg->result;
}

static void *
return_arg_task(void *arg)
{
    return arg;
}

static void *
value_task(void *arg)
{
    value_task_arg *task_arg = arg;

    task_arg->output = task_arg->input * 2;
    return &task_arg->output;
}

static int
test_invalid_arguments(void)
{
    thpool *pool = NULL;
    thpool_future *future = (thpool_future *)1;
    struct timeval invalid_timeout = { .tv_sec = 0, .tv_usec = 1000000 };

    EXPECT_EQ_INT(thpool_create(0, &pool), THPOOL_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ_PTR(pool, NULL);
    EXPECT_EQ_INT(thpool_create(1, NULL), THPOOL_ERROR_INVALID_ARGUMENT);

    EXPECT_EQ_INT(thpool_submit(NULL, return_arg_task, NULL, &future), THPOOL_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ_PTR(future, NULL);

    EXPECT_EQ_INT(thpool_create(1, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, NULL, NULL, &future), THPOOL_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ_PTR(future, NULL);
    EXPECT_EQ_INT(thpool_submit(pool, return_arg_task, NULL, NULL), THPOOL_ERROR_INVALID_ARGUMENT);

    EXPECT_EQ_INT(thpool_future_cancel(NULL), THPOOL_ERROR_INVALID_ARGUMENT);
    EXPECT_EQ_INT(thpool_future_get_result(NULL, NULL, NULL), THPOOL_ERROR_INVALID_ARGUMENT);
    EXPECT_TRUE(!thpool_future_is_cancelled(NULL));
    EXPECT_TRUE(!thpool_future_is_running(NULL));
    EXPECT_TRUE(!thpool_future_is_finished(NULL));
    thpool_future_destroy(NULL);

    EXPECT_EQ_INT(thpool_submit(pool, return_arg_task, NULL, &future), THPOOL_OK);
    EXPECT_EQ_INT(thpool_future_get_result(future, NULL, &invalid_timeout), THPOOL_ERROR_INVALID_ARGUMENT);
    thpool_future_destroy(future);
    thpool_shutdown(pool, true, false);

    return 0;
}

static int
test_basic_submit_and_result(void)
{
    thpool *pool = NULL;
    thpool_future *future = NULL;
    int value = 42;
    void *result = NULL;

    EXPECT_EQ_INT(thpool_create(2, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, return_arg_task, &value, &future), THPOOL_OK);
    EXPECT_EQ_INT(thpool_future_get_result(future, &result, NULL), THPOOL_OK);
    EXPECT_EQ_PTR(result, &value);
    EXPECT_TRUE(thpool_future_is_finished(future));
    EXPECT_EQ_INT(thpool_future_get_result(future, &result, NULL), THPOOL_OK);
    EXPECT_EQ_PTR(result, &value);

    thpool_future_destroy(future);
    thpool_shutdown(pool, true, false);
    return 0;
}

static int
test_many_queued_tasks(void)
{
    enum { task_count = 128 };
    thpool *pool = NULL;
    thpool_future *futures[task_count];
    value_task_arg args[task_count];

    EXPECT_EQ_INT(thpool_create(4, &pool), THPOOL_OK);
    for (int i = 0; i < task_count; i++) {
        futures[i] = NULL;
        args[i].input = i;
        args[i].output = 0;
        EXPECT_EQ_INT(thpool_submit(pool, value_task, &args[i], &futures[i]), THPOOL_OK);
    }

    for (int i = 0; i < task_count; i++) {
        void *result = NULL;

        EXPECT_EQ_INT(thpool_future_get_result(futures[i], &result, NULL), THPOOL_OK);
        EXPECT_EQ_PTR(result, &args[i].output);
        EXPECT_EQ_INT(args[i].output, args[i].input * 2);
        thpool_future_destroy(futures[i]);
    }

    thpool_shutdown(pool, true, false);
    return 0;
}

static int
test_timed_wait(void)
{
    thpool *pool = NULL;
    thpool_future *future = NULL;
    gate sync;
    int value = 7;
    gate_task_arg arg;
    struct timeval timeout = { .tv_sec = 0, .tv_usec = 10000 };
    void *result = NULL;

    gate_init(&sync);
    arg.sync = &sync;
    arg.result = &value;

    EXPECT_EQ_INT(thpool_create(1, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, gate_task, &arg, &future), THPOOL_OK);
    gate_wait_until_waiters(&sync, 1);
    EXPECT_EQ_INT(thpool_future_get_result(future, &result, &timeout), THPOOL_ERROR_TIMED_OUT);
    EXPECT_TRUE(thpool_future_is_running(future));

    gate_open(&sync);
    EXPECT_EQ_INT(thpool_future_get_result(future, &result, NULL), THPOOL_OK);
    EXPECT_EQ_PTR(result, &value);

    thpool_future_destroy(future);
    thpool_shutdown(pool, true, false);
    gate_destroy(&sync);
    return 0;
}

static int
test_cancel_pending_task(void)
{
    thpool *pool = NULL;
    thpool_future *running = NULL;
    thpool_future *pending = NULL;
    gate sync;
    int running_value = 1;
    int pending_value = 2;
    gate_task_arg running_arg;

    gate_init(&sync);
    running_arg.sync = &sync;
    running_arg.result = &running_value;

    EXPECT_EQ_INT(thpool_create(1, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, gate_task, &running_arg, &running), THPOOL_OK);
    gate_wait_until_waiters(&sync, 1);
    EXPECT_EQ_INT(thpool_submit(pool, return_arg_task, &pending_value, &pending), THPOOL_OK);
    EXPECT_EQ_INT(thpool_future_cancel(pending), THPOOL_OK);
    EXPECT_TRUE(thpool_future_is_cancelled(pending));
    EXPECT_EQ_INT(thpool_future_get_result(pending, NULL, NULL), THPOOL_ERROR_CANCELLED);

    gate_open(&sync);
    EXPECT_EQ_INT(thpool_future_get_result(running, NULL, NULL), THPOOL_OK);

    thpool_future_destroy(running);
    thpool_future_destroy(pending);
    thpool_shutdown(pool, true, false);
    gate_destroy(&sync);
    return 0;
}

static int
test_cancel_running_task(void)
{
    thpool *pool = NULL;
    thpool_future *future = NULL;
    gate sync;
    int value = 11;
    gate_task_arg arg;

    gate_init(&sync);
    arg.sync = &sync;
    arg.result = &value;

    EXPECT_EQ_INT(thpool_create(1, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, gate_task, &arg, &future), THPOOL_OK);
    gate_wait_until_waiters(&sync, 1);
    EXPECT_TRUE(thpool_future_is_running(future));
    EXPECT_EQ_INT(thpool_future_cancel(future), THPOOL_ERROR_CANNOT_CANCEL);

    gate_open(&sync);
    EXPECT_EQ_INT(thpool_future_get_result(future, NULL, NULL), THPOOL_OK);

    thpool_future_destroy(future);
    thpool_shutdown(pool, true, false);
    gate_destroy(&sync);
    return 0;
}

static int
test_shutdown_wait_drains_work(void)
{
    enum { task_count = 32 };
    thpool *pool = NULL;
    thpool_future *futures[task_count];
    value_task_arg args[task_count];

    EXPECT_EQ_INT(thpool_create(3, &pool), THPOOL_OK);
    for (int i = 0; i < task_count; i++) {
        args[i].input = i + 10;
        args[i].output = 0;
        EXPECT_EQ_INT(thpool_submit(pool, value_task, &args[i], &futures[i]), THPOOL_OK);
    }

    thpool_shutdown(pool, true, false);

    for (int i = 0; i < task_count; i++) {
        EXPECT_EQ_INT(thpool_future_get_result(futures[i], NULL, NULL), THPOOL_OK);
        EXPECT_EQ_INT(args[i].output, args[i].input * 2);
        thpool_future_destroy(futures[i]);
    }

    return 0;
}

static int
test_async_shutdown_keeps_futures_valid(void)
{
    thpool *pool = NULL;
    thpool_future *future = NULL;
    gate sync;
    int value = 19;
    gate_task_arg arg;
    void *result = NULL;

    gate_init(&sync);
    arg.sync = &sync;
    arg.result = &value;

    EXPECT_EQ_INT(thpool_create(1, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, gate_task, &arg, &future), THPOOL_OK);
    gate_wait_until_waiters(&sync, 1);
    thpool_shutdown(pool, false, false);

    gate_open(&sync);
    EXPECT_EQ_INT(thpool_future_get_result(future, &result, NULL), THPOOL_OK);
    EXPECT_EQ_PTR(result, &value);
    thpool_future_destroy(future);
    gate_destroy(&sync);
    return 0;
}

static int
test_shutdown_cancel_pending(void)
{
    thpool *pool = NULL;
    thpool_future *running = NULL;
    thpool_future *pending = NULL;
    gate sync;
    int running_value = 23;
    int pending_value = 24;
    gate_task_arg running_arg;
    void *result = NULL;

    gate_init(&sync);
    running_arg.sync = &sync;
    running_arg.result = &running_value;

    EXPECT_EQ_INT(thpool_create(1, &pool), THPOOL_OK);
    EXPECT_EQ_INT(thpool_submit(pool, gate_task, &running_arg, &running), THPOOL_OK);
    gate_wait_until_waiters(&sync, 1);
    EXPECT_EQ_INT(thpool_submit(pool, return_arg_task, &pending_value, &pending), THPOOL_OK);

    thpool_shutdown(pool, false, true);
    EXPECT_EQ_INT(thpool_future_get_result(pending, NULL, NULL), THPOOL_ERROR_CANCELLED);

    gate_open(&sync);
    EXPECT_EQ_INT(thpool_future_get_result(running, &result, NULL), THPOOL_OK);
    EXPECT_EQ_PTR(result, &running_value);

    thpool_future_destroy(running);
    thpool_future_destroy(pending);
    gate_destroy(&sync);
    return 0;
}

static int
test_destroy_future_before_completion(void)
{
    enum { task_count = 8 };
    thpool *pool = NULL;
    thpool_future *future = NULL;
    gate sync;
    gate_task_arg args[task_count];

    gate_init(&sync);
    EXPECT_EQ_INT(thpool_create(2, &pool), THPOOL_OK);

    for (int i = 0; i < task_count; i++) {
        args[i].sync = &sync;
        args[i].result = NULL;
        EXPECT_EQ_INT(thpool_submit(pool, gate_task, &args[i], &future), THPOOL_OK);
        thpool_future_destroy(future);
        future = NULL;
    }

    gate_wait_until_waiters(&sync, 2);
    gate_open(&sync);
    thpool_shutdown(pool, true, false);
    gate_destroy(&sync);
    return 0;
}

int
main(void)
{
    const test_case tests[] = {
        { "invalid arguments", test_invalid_arguments },
        { "basic submit and result", test_basic_submit_and_result },
        { "many queued tasks", test_many_queued_tasks },
        { "timed wait", test_timed_wait },
        { "cancel pending task", test_cancel_pending_task },
        { "cancel running task", test_cancel_running_task },
        { "shutdown wait drains work", test_shutdown_wait_drains_work },
        { "async shutdown keeps futures valid", test_async_shutdown_keeps_futures_valid },
        { "shutdown cancel pending", test_shutdown_cancel_pending },
        { "destroy future before completion", test_destroy_future_before_completion },
    };
    const size_t count = sizeof(tests) / sizeof(tests[0]);

    for (size_t i = 0; i < count; i++) {
        int rc = tests[i].function();
        if (rc != 0) {
            fprintf(stderr, "FAIL: %s\n", tests[i].name);
            return rc;
        }
        printf("PASS: %s\n", tests[i].name);
    }

    return 0;
}
