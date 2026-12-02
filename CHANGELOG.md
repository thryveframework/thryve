# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-01

Thryve builds and runs on Linux and macOS too, with the same API, and the release page has Linux
downloads next to Windows'.

### Added

- Examples, in `examples/`: one program, a report on a web server's access log, written in
  Rust, C, C++ and Python. Each prints the same report from the same sample log. They use a
  plugin, an observer, a split, two joins and a fan-out.
- `examples/python/thryve.py`: the C API for Python, through `ctypes`. It runs on the C
  library from a release download, or from this repository's build.
- A guide for Python developers, `crates/thryve_ffi/docs/python-dev-guide.md`: plugins,
  observers and typed tasks in Python, through `thryve.py`.
- A second example, `projects`, in the same four languages: two unrelated projects in one
  engine at the same time, the access-log report and a count of the primes below 10,000,000.
- The C library's downloads have the static library too: `lib/thryve_ffi_static.lib` on
  Windows, `lib/libthryve_ffi.a` on Linux. It builds Thryve into a program, which then runs
  without the shared library. The C and C++ examples can be built that way with MSVC, from the
  download or from this repository's build: `-DTHRYVE_FFI_STATIC=ON`.
- A config file can set only the keys it changes: a key or a whole section it leaves out takes
  its default. Unknown keys are still rejected, so a misspelled key doesn't quietly become a
  default. From Python, `thryve.config_from_file` adds the `root_dir` line when the file has
  none.
- Linux and macOS: Thryve builds and runs there with the same API as on Windows, and so do the
  C library and the examples. In graph mode, Thryve looks for `Topology` there (`Topology.exe`
  on Windows).
- Downloads for Linux (x86_64) on the release page, next to Windows': the C library, on its own
  or with Topology. The Linux library needs glibc 2.28 or newer: Ubuntu 20.04, Debian 10, RHEL 8
  and later. On macOS, build the C library from source.
- The service mode on Linux and macOS: `create_service` and `try_run_as_service`, and the C
  API's `thryve_service_create` and `thryve_service_run`, run the engine under systemd or
  launchd and stop it gracefully on SIGTERM. There's no pause there, and the config's
  `can_pause` and `can_stop` have no effect. If SIGTERM can't be registered, the new
  `StartupError::StopSignalRegistration` is returned.

### Changed

- The C and C++ examples, with their CMake and Make files, moved from `crates/thryve_ffi` to
  `examples/c_cpp`. They build against this repository's build of the C library, or against a
  release download.
- A task is realtime when its priority is at least 80% of `max_priority`, as the docs say; the
  code rounded 80% down. With the default `max_priority` of 4, priorities 3 and 4 were
  realtime, and now only 4 is. A follow-up, a join or a fan-out follower that inherits its
  priority is capped at 3 instead of 2.
- The shutdown checks on the engine's threads every millisecond instead of every 10, so a
  program that has finished its work exits sooner.
- `Thryve`'s field `service_instance` (in `thryve_run::service::service`) is now
  `windows_service_instance`, and exists only on Windows.
- Dates and times come from jiff instead of chrono, which is no longer maintained
  (RUSTSEC-2026-0543). `MetaData`'s `datetime` and `misc::get_current_date_time` (in
  `thryve_utils`) are jiff's `ZonedDateTime` instead of chrono's `DateTime<Local>`, and a
  notification's `timestamp` is a `ZonedDateTime` instead of a `SystemTime`.

### Fixed

- The C API's doc example for `thryve_ctx_set_logging_file_names` registered `"Main"`, one of
  Thryve's own log files, which makes the engine's start fail. It now registers the program's
  own names, and the docs say which names are Thryve's (`Main`, `Error`, `Debug`).
- The line a shutdown writes when it cuts work short put every count in the plural, as in
  "1 things not done: 1 lost tasks". A count of one now reads "1 thing not done: 1 lost task".

### Known limitations

- A panic in any task ends the whole process. Panic isolation is planned.
- Called from Python, Thryve looks for Topology next to the Python interpreter: in a virtual
  environment, the Python it was made from.

## [0.1.0] - 2026-11-09

The first release of Thryve, a task engine for Rust and C: plugins send tasks, observers
receive notifications, and the engine runs the tasks on a pool of workers.

### Added

- Tasks with priorities, and aging, so that a low-priority task is never starved.
- Plugins and observers, which work together without knowing each other.
- Typed tasks (`AdvTask`): a task's value, or its own error, goes to the follow-up declared
  with `then`. A task can also hand its outcome on to another task (forwarding).
- Joins (`join`): several tasks share one follow-up. Splits (`split_into`, `send_split_tasks`):
  one job is cut over several tasks. Fan-out (`fan_out`): several follow-ups share one result.
- Cancelling (`cancel`): a task that hasn't started never runs, and neither does the work
  that only it needed.
- Two ways to run: interactively, or as a Windows service with pause, resume and stop.
- Logs in a folder per run (`Main.log`, `Error.log`, `Debug.log`, and your own files), next
  to the program or in a root folder you choose (`root_dir`).
- A graceful shutdown, with a grace period for running tasks and one line that counts any
  lost work.
- A debug mode, with metrics and graph mode: the topology handler records which task sent
  which, and Topology shows the graph at shutdown.
- Configuration in a TOML file, with defaults; bad values are refused together when it loads.
- The C API (`thryve_ffi`), with C and C++ headers: plugins, observers, plain and typed
  tasks, follow-ups, joins, splits, fan-out, forwarding and cancelling.
- Downloads on the release page for Windows (x86_64): the C library, Topology, or both, each
  as .zip and .tar.gz.
- Rust 1.98 or later.

### Known limitations

- A panic in any task ends the whole process. Panic isolation is planned.
- Windows only, for now.
- Called from Python, Thryve looks for `Topology.exe` next to `python.exe`.

[0.2.0]: https://github.com/thryveframework/thryve/releases/tag/v0.2.0
[0.1.0]: https://github.com/thryveframework/thryve/releases/tag/v0.1.0
