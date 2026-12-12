# Contributing to django-tasks-inprocess

## Setup

Install [Hatch](https://hatch.pypa.io/) 1.18 or newer. It manages every environment,
so there is no virtual environment to create or activate. The default environment has
the `dev` dependency group, including `pre-commit`; install the hooks with
`hatch run pre-commit install`.

Changes must work on every Python and Django version declared in `pyproject.toml`
(currently Python 3.12 to 3.14 and Django 6.0, which introduced `django.tasks`).

## Project structure

- Application code lives in `src/django_tasks_inprocess/`. `backend.py` holds
  `InProcessTaskBackend`, a `django.tasks` backend that queues tasks in a `ContextVar`
  and runs them when `django.core.signals.request_finished` is sent;
  `__init__.py` re-exports it.
- The package has no models, migrations, settings of its own or optional extras.
- Tests live in `tests/`. `tests/settings.py` is the Django project used by the tests
  and by `manage.py`, and `tests/tasks.py` holds the module-level tasks they enqueue.

## Checks

CI runs `hatch fmt --check` and the tests on Linux, macOS and Windows. Run all of
these:

```console
hatch test                            # current Python
hatch test tests/test_backend.py      # a single file
hatch test --all                      # the full Python/Django matrix
hatch check code                      # Ruff lint
hatch check fmt                       # Ruff formatting
hatch check types                     # Pyrefly
```

## Tests

Every behavior change needs tests:

- Group the tests for a class in one `Test<Name>` class, with methods named
  `test_<method>_<scenario>`, in the same order as the source file.
- Cover both the synchronous and the asynchronous variant of an API (`enqueue` and
  `aenqueue`, `execute_tasks` and `aexecute_tasks`), with sync and async tasks.
- Define the tasks a test enqueues at module level in `tests/tasks.py`.
- Trigger execution by sending `request_finished` (`send` or `asend`), and disconnect
  the receiver with `dispatch_uid="_in_process_task_backend"` in a `finally` block so
  it does not leak into other tests.

## Conventions

- Follow the Ruff configuration, including the 120-character line limit, and keep the
  existing type annotations and `@override` on overridden methods.
- Keep synchronous and asynchronous variants of a paired API behaviorally equivalent.
- Follow Django's own task backends (`django.tasks.backends.immediate`) for how a
  `TaskResult` is built, mutated and reported through the `task_enqueued`,
  `task_started` and `task_finished` signals.
- Keep the `supports_*` flags in line with what the backend really does.
- Close database connections with `close_old_connections` after running queued tasks.

## GitHub Actions

- Every action used in `.github/workflows/` (and local `action.yml` files) is pinned by
  `.github/workflows/actions.lock`, managed by the `gh actions-lock` extension.
- After editing a workflow or `action.yml`, run `gh actions-lock` and commit the lockfile in
  the same change. Never edit `actions.lock` by hand.
- Check with `gh actions-lock --verify` (read-only). If a tag moved upstream, investigate
  before running `gh actions-lock --relock`; never use `--accept-moved` without confirming
  why the commit disappeared.
- New workflows must declare minimal `permissions` and use `persist-credentials: false` on
  `actions/checkout`.

## Documentation

- Update `README.md` when a change affects documented behavior, public APIs,
  configuration, installation, or usage.
- Add user-visible changes to the `[Unreleased]` section of `CHANGELOG.md`.

## Pull requests

Keep them small and focused. Describe what changed and why, how it was tested, and any
breaking changes or actions required from users.

## Issues

Include the django-tasks-inprocess, Python and Django versions, the server running the
project (WSGI or ASGI, and which one), steps to reproduce, the expected and observed
behavior, and any traceback. Leave out tokens, credentials, and private data.
