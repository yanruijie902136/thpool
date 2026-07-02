# thpool

A small C11 thread pool built on POSIX threads.

`thpool` lets you create a fixed-size worker pool, submit `void *(*)(void *)`
tasks, wait for task results through futures, cancel tasks that have not started,
and shut the pool down either synchronously or asynchronously.

## Features

- Fixed-size pthread-backed worker pool
- Future handles for submitted tasks
- Blocking and timed waits for task completion
- Pending-task cancellation
- Synchronous shutdown that drains queued work
- Optional asynchronous shutdown with detached workers
- CMake static library target: `thpool::thpool`

## Requirements

- CMake 3.16 or newer
- A C11 compiler
- POSIX threads

## Build

```sh
cmake -S . -B build
cmake --build build
```

## Run Tests

```sh
ctest --test-dir build --output-on-failure
```

Tests are enabled through CMake's standard `BUILD_TESTING` option.

## Usage

```c
#include "thpool/thpool.h"

#include <stdio.h>

static void *double_value(void *arg)
{
    int *value = arg;
    *value *= 2;
    return value;
}

int main(void)
{
    thpool *pool = NULL;
    thpool_future *future = NULL;
    int value = 21;
    void *result = NULL;

    if (thpool_create(4, &pool) != THPOOL_OK) {
        return 1;
    }

    if (thpool_submit(pool, double_value, &value, &future) != THPOOL_OK) {
        thpool_shutdown(pool, true, true);
        return 1;
    }

    if (thpool_future_get_result(future, &result, NULL) == THPOOL_OK) {
        printf("%d\n", *(int *)result);
    }

    thpool_future_destroy(future);
    thpool_shutdown(pool, true, false);
    return 0;
}
```

When using CMake, link against the exported target from this project:

```cmake
target_link_libraries(my_program PRIVATE thpool::thpool)
```

## API Overview

- `thpool_create(num_threads, &pool)` creates a pool with a fixed number of workers.
- `thpool_submit(pool, function, argument, &future)` queues a task and returns a future.
- `thpool_future_get_result(future, &result, timeout)` waits for completion. Pass
  `NULL` as the timeout to wait indefinitely.
- `thpool_future_cancel(future)` cancels a task only if it is still pending.
- `thpool_future_destroy(future)` releases the caller's future handle.
- `thpool_shutdown(pool, wait, cancel_pending)` starts shutdown and releases pool
  resources.

Submitted task functions return a raw `void *` result. The library stores and
returns that pointer, but it does not allocate, free, or otherwise manage the
pointed-to object.

## Shutdown Behavior

`thpool_shutdown(pool, true, false)` waits for workers to finish and drains queued
tasks before freeing the pool.

`thpool_shutdown(pool, true, true)` waits for running tasks, cancels queued tasks,
and then frees the pool.

`thpool_shutdown(pool, false, cancel_pending)` detaches workers and returns
quickly. Existing futures remain valid until the caller releases them with
`thpool_future_destroy()`.

After shutdown begins, new submissions fail with `THPOOL_ERROR_SHUTTING_DOWN`.

## Project Layout

```text
include/thpool/thpool.h  Public API
src/thpool.c             Implementation
tests/test_thpool.c      CTest test executable
CMakeLists.txt           Build configuration
```
