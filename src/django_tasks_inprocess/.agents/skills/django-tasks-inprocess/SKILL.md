---
name: django-tasks-inprocess
description: Official django-tasks-inprocess usage guidance. Use when integrating or troubleshooting django-tasks-inprocess in a Django project, including configuring InProcessTaskBackend in TASKS, enqueuing sync and async django.tasks tasks that run after the response is sent, reading their TaskResult, the features the backend does not support, and tasks that never run.
---

# django-tasks-inprocess

Official django-tasks-inprocess skill for using the library's current APIs and
conventions in Django projects.

Use this skill when changing a Django application where `django-tasks-inprocess`
is already installed. It describes consumer-side integration and usage; do not
modify the django-tasks-inprocess library itself unless the user asks to change
the library.

## Quick Reference

- Set `"BACKEND": "django_tasks_inprocess.InProcessTaskBackend"` in `TASKS`; see
  [Configure the backend](#configure-the-backend).
- Define tasks with Django's `@task` and enqueue them with `enqueue` or
  `aenqueue`, during a request; see [Enqueue tasks](#enqueue-tasks).
- Tasks run in the same process, after the response is sent, when Django sends
  `request_finished`. Nothing runs them outside a request.
- No `run_after`, no priority other than the default, and no `get_result`; see
  [Unsupported features](#unsupported-features).
- Like Starlette's background tasks, there is no persistence or retry: a task
  lost with the process is gone.

## Configure the backend

Requires Django 6.0 or newer (`django.tasks`) and Python 3.12 or newer. The
package has no extras, models or migrations, and does not need to be in
`INSTALLED_APPS`.

```python
TASKS = {
    "default": {
        "BACKEND": "django_tasks_inprocess.InProcessTaskBackend",
        "QUEUES": ["default", "emails"],  # optional
    }
}
```

- `QUEUES` lists the accepted queue names, `["default"]` when omitted; enqueuing
  a task whose `queue_name` is not listed raises `InvalidTask`. Every queue runs
  the same way: the name only passes validation.
- `OPTIONS` is accepted, as by every Django backend, but no option is read.
- The backend is also importable as
  `django_tasks_inprocess.backend.InProcessTaskBackend`.

## Enqueue tasks

Tasks are regular `django.tasks` tasks: module-level functions, sync or async.

```python
from django.tasks import task


@task
def send_welcome_email(user_id: int) -> None: ...


@task(queue_name="emails", takes_context=True)
async def notify(context, user_id: int) -> str:
    return f"attempt {context.attempt}"
```

In a view, enqueue them; they run once the response has been sent:

```python
def signup(request):
    user = create_user(request)
    send_welcome_email.enqueue(user.pk)
    return redirect("home")


async def asignup(request):
    user = await acreate_user(request)
    await notify.aenqueue(user.pk)
    return redirect("home")
```

- `enqueue` and `aenqueue` return a `TaskResult` with status `READY`. The backend
  mutates that same object as the task runs: `RUNNING`, then `SUCCESSFUL` with
  `return_value`, or `FAILED` with the exception path and traceback in `errors`.
- A failing task does not affect the response or the other queued tasks, and
  nothing is raised to the caller; log or handle failures in the task itself,
  or connect to `django.tasks.signals.task_finished`. `KeyboardInterrupt` is
  the only exception that propagates.
- The return value must be JSON-serializable (`normalize_json`); otherwise the
  task ends `FAILED`.
- `task_enqueued`, `task_started` and `task_finished` are sent with the backend
  class as sender.
- After running the queued tasks, the backend calls `close_old_connections`.
- Enqueue inside `transaction.on_commit` when the task reads rows written by the
  same request.

## How tasks run

- The queue lives in a `ContextVar`, so each request has its own. It is drained
  by a receiver of `django.core.signals.request_finished`, connected on the first
  `enqueue` or `aenqueue`.
- If that receiver came from `enqueue`, it runs the tasks one after the other in
  the worker thread, async tasks through `async_to_sync`. If it came from
  `aenqueue`, it runs them concurrently in an `asyncio.TaskGroup`, sync tasks
  through `sync_to_async`. The receiver connected first is kept for the life of
  the process.
- Queued tasks run in reverse enqueue order (last in, first out). Do not rely
  on the order: make tasks independent of each other.
- The worker that served the request stays busy until its tasks finish. Keep
  tasks short; use a queue-backed backend for long or critical work.
- Django's test `Client` closes the response, so tasks enqueued during a test
  request run before the client returns.

## Unsupported features

`InProcessTaskBackend` sets `supports_async_task = True` and `supports_defer`,
`supports_priority` and `supports_get_result` to `False`:

- `task.using(run_after=...)` raises `InvalidTask` on enqueue.
- A `priority` other than the default raises `InvalidTask` on enqueue.
- `task.get_result(id)`, `backend.get_result(id)` and `TaskResult.refresh()`
  raise `NotImplementedError`. Keep the `TaskResult` returned by `enqueue` if
  the request needs it.

## Troubleshooting

- **Tasks never run**: they were enqueued outside a request (management command,
  shell, a thread or async task of your own), where `request_finished` is never
  sent in that context. Call the function directly there, or use another backend.
- **Some tasks stay `READY` under a multi-threaded server or several aliases**:
  every backend instance connects its receiver with the same `dispatch_uid`, so
  while one instance's receiver is connected, another instance (one per thread,
  and one per alias) cannot connect its own, and its queue is not drained. Use a
  single alias for this backend and check behavior with the server's threading
  model.
- **`InvalidTask`**: check the task is defined at module level, its `queue_name`
  is in `QUEUES`, and it sets neither `run_after` nor a non-default `priority`.
