#ifndef THPOOL_THPOOL_H_INCLUDED
#define THPOOL_THPOOL_H_INCLUDED

#include <stdbool.h>
#include <stddef.h>
#include <sys/time.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct thpool thpool;
typedef struct thpool_future thpool_future;

typedef enum thpool_error {
    THPOOL_OK,
    THPOOL_ERROR_CANCELLED,
    THPOOL_ERROR_CANNOT_ALLOCATE,
    THPOOL_ERROR_CANNOT_CANCEL,
    THPOOL_ERROR_INVALID_ARGUMENT,
    THPOOL_ERROR_TIMED_OUT,
    THPOOL_ERROR_SHUTTING_DOWN,
} thpool_error;

/**
 * @brief Create a thread pool with @p num_threads worker threads.
 *
 * On success, stores the new pool in @p poolp and returns THPOOL_OK. The
 * caller must eventually pass the returned pool to thpool_shutdown().
 *
 * @return THPOOL_OK on success.
 * @return THPOOL_ERROR_INVALID_ARGUMENT if @p num_threads is 0 or @p poolp is
 *         NULL.
 * @return THPOOL_ERROR_CANNOT_ALLOCATE if memory, mutex, condition variable,
 *         or worker-thread creation fails.
 */
int thpool_create(size_t num_threads, thpool **poolp);

/**
 * @brief Schedule @p function to run with @p argument.
 *
 * On success, stores a future in @p futurep. The caller owns that future handle
 * and must release it with thpool_future_destroy(). On failure, if @p futurep is
 * not NULL, *futurep is set to NULL.
 *
 * Submissions are accepted until shutdown begins. Once thpool_shutdown() has
 * been called, this function returns THPOOL_ERROR_SHUTTING_DOWN.
 *
 * @return THPOOL_OK on success.
 * @return THPOOL_ERROR_INVALID_ARGUMENT if @p pool, @p function, or @p futurep
 *         is NULL.
 * @return THPOOL_ERROR_CANNOT_ALLOCATE if the task or future cannot be
 *         allocated.
 * @return THPOOL_ERROR_SHUTTING_DOWN if the pool is shutting down.
 */
int thpool_submit(thpool *pool, void *(*function)(void *), void *argument, thpool_future **futurep);

/**
 * @brief Shut down a thread pool and release pool-owned resources.
 *
 * This call is final: after calling it, the pool pointer must not be used
 * again. Passing NULL is allowed and has no effect.
 *
 * If @p wait is true, this function joins all workers and frees the pool before
 * returning. If @p wait is false, workers are detached, the function returns
 * quickly, and the last worker to exit frees the pool.
 *
 * If @p cancel_pending is true, tasks that have not started are marked
 * cancelled. Running tasks are allowed to finish. If @p cancel_pending is false,
 * queued tasks are drained before workers exit.
 */
void thpool_shutdown(thpool *pool, bool wait, bool cancel_pending);

/**
 * @brief Attempt to cancel a task that has not started.
 *
 * Cancellation is cooperative only for pending tasks. Running and finished tasks
 * cannot be cancelled.
 *
 * @return THPOOL_OK if the future was pending and is now cancelled, or if it was
 *         already cancelled.
 * @return THPOOL_ERROR_CANNOT_CANCEL if the task is running or finished.
 * @return THPOOL_ERROR_INVALID_ARGUMENT if @p future is NULL.
 */
int thpool_future_cancel(thpool_future *future);

/**
 * @brief Wait for a future and optionally read its result.
 *
 * If @p timeout is NULL, waits indefinitely. Otherwise, @p timeout is a relative
 * timeout. Negative values or tv_usec values outside [0, 1000000) are invalid.
 *
 * The returned result pointer is the value returned by the task function. The
 * library never frees or otherwise manages that result pointer. A finished
 * future may be queried multiple times before it is destroyed.
 *
 * @return THPOOL_OK if the task finished.
 * @return THPOOL_ERROR_CANCELLED if the task was cancelled before running.
 * @return THPOOL_ERROR_TIMED_OUT if the timeout expired before completion.
 * @return THPOOL_ERROR_INVALID_ARGUMENT if @p future is NULL or @p timeout is
 *         invalid.
 */
int thpool_future_get_result(thpool_future *future, void **resultp, const struct timeval *timeout);

/**
 * @brief Check whether a future has been cancelled.
 *
 * @return true if @p future is non-NULL and cancelled; otherwise false.
 */
bool thpool_future_is_cancelled(thpool_future *future);

/**
 * @brief Check whether a future's task is currently running.
 *
 * @return true if @p future is non-NULL and running; otherwise false.
 */
bool thpool_future_is_running(thpool_future *future);

/**
 * @brief Check whether a future's task has finished.
 *
 * @return true if @p future is non-NULL and finished; otherwise false.
 */
bool thpool_future_is_finished(thpool_future *future);

/**
 * @brief Release the caller's future handle.
 *
 * This may be called before the associated task completes; the task keeps its
 * own internal reference until it finishes or is skipped because it was
 * cancelled. Passing NULL is allowed and has no effect.
 *
 * Do not call this concurrently with other operations on the same future.
 */
void thpool_future_destroy(thpool_future *future);

#ifdef __cplusplus
}
#endif

#endif /* THPOOL_THPOOL_H_INCLUDED */
