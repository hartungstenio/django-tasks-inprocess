# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- This CHANGELOG file.
- A `django-tasks-inprocess` Agent Skill, following the [Library Skills](https://library-skills.io/) project, bundled with the package for integrating and using the library in Django projects.

## [0.0.1] - 2026-02-25

### Fixed

- Close database connections after running the queued tasks.

## [0.0.1a1] - 2026-02-21

### Added

- `InProcessTaskBackend`, a Django Tasks backend that runs the tasks enqueued during a request after the response has been sent.

[unreleased]: https://github.com/hartungstenio/django-tasks-inprocess/compare/0.0.1...HEAD
[0.0.1]: https://github.com/hartungstenio/django-tasks-inprocess/compare/0.0.1a1...0.0.1
[0.0.1a1]: https://github.com/hartungstenio/django-tasks-inprocess/releases/tag/0.0.1a1
