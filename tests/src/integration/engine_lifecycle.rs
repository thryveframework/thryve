// Thryve — Copyright (c) 2026 Youssef Mostafa Abdellatif
//
// This file is part of Thryve, dual-licensed under the GNU Affero General
// Public License v3.0 (or later) and a separate Commercial License.
// See LICENSE and COMMERCIAL.md in the repository root, or visit
// https://thryve-framework.com for licensing options.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

//! Full engine lifecycle integration tests.
//!
//! Unlike the unit tests under `tests_run` (which test `summon_requirements`/
//! `create_service` in isolation without ever running the engine loop), these
//! spin up the real `Engine` on a background thread via `run_interactive`/
//! `create_service` and drive it to completion through real channels - the
//! only way to prove the full task/notification pipeline actually works.

mod tests_run_interactive {
    use std::sync::Arc;

    use thryve_run::run::run_interactive::{run_interactive, summon_requirements};
    use thryve_utils::bases::observer::Observer;
    use thryve_utils::bases::plugin::Plugin;
    use thryve_utils::cfg::config::Config;
    use thryve_utils::extras::jobs::ObsJob;
    use thryve_utils::packets::task::Task;
    use thryve_utils::res::TaskResult;
    use thryve_utils::traits::observer_logic::ObsLogic;
    use thryve_utils::traits::plugin_logic::PlgLogic;

    struct TestObsLogic;
    impl ObsLogic for TestObsLogic {
        thryve_utils::impl_as_any!(TestObsLogic);
        fn clean_up(&self, _observer: Arc<Observer>) {}
    }

    struct TestPlgLogic;
    impl PlgLogic for TestPlgLogic {
        thryve_utils::impl_as_any!(TestPlgLogic);
        fn clean_up(&self) -> Result<(), thryve_utils::errors::ThryveError> {
            Ok(())
        }
    }

    #[test]
    fn test_summon_requirements_creates_ctx() {
        // Arrange
        let config = Config::default();

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert!(ctx.config.service.can_stop);
        assert!(ctx.config.service.can_pause);
    }

    #[test]
    fn test_summon_requirements_with_custom_config() {
        // Arrange
        let mut config = Config::default();
        config.pipes.task_pipe_capacity = 100;
        config.pipes.notif_pipe_capacity = 200;

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert_eq!(ctx.config.pipes.task_pipe_capacity, 100);
        assert_eq!(ctx.config.pipes.notif_pipe_capacity, 200);
    }

    #[test]
    fn test_summon_requirements_with_disabled_service_features() {
        // Arrange
        let mut config = Config::default();
        config.service.can_stop = false;
        config.service.can_pause = false;

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert!(!ctx.config.service.can_stop);
        assert!(!ctx.config.service.can_pause);
    }

    #[test]
    fn test_summon_requirements_with_zero_pipe_capacity() {
        // Arrange
        let mut config = Config::default();
        config.pipes.task_pipe_capacity = 0;
        config.pipes.notif_pipe_capacity = 0;

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert_eq!(ctx.config.pipes.task_pipe_capacity, 0);
        assert_eq!(ctx.config.pipes.notif_pipe_capacity, 0);
    }

    #[test]
    fn test_summon_requirements_preserves_all_config_values() {
        // Arrange
        let mut config = Config::default();
        config.engine.idle_wait = 150;
        config.service.can_stop = false;
        config.pipes.task_pipe_capacity = 50;

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert_eq!(ctx.config.engine.idle_wait, 150);
        assert!(!ctx.config.service.can_stop);
        assert_eq!(ctx.config.pipes.task_pipe_capacity, 50);
    }

    #[test]
    fn test_summon_requirements_with_debug_enabled() {
        // Arrange
        let mut config = Config::default();
        config.debugging.is_debugging = true;
        config.debugging.visual_graph = true;

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert!(ctx.config.debugging.is_debugging);
        assert!(ctx.config.debugging.visual_graph);
    }

    #[test]
    fn test_summon_requirements_with_large_pipe_capacity() {
        // Arrange
        let mut config = Config::default();
        config.pipes.task_pipe_capacity = 10000;
        config.pipes.notif_pipe_capacity = 10000;

        // Act
        let ctx = summon_requirements(config);

        // Assert
        assert_eq!(ctx.config.pipes.task_pipe_capacity, 10000);
        assert_eq!(ctx.config.pipes.notif_pipe_capacity, 10000);
    }

    #[test]
    fn test_run_interactive_processes_task_and_exits_on_fin() {
        // Arrange
        let config = Config::default();
        let ctx = summon_requirements(config);
        let pkt = ctx.packet_handle();

        // run_interactive's startup (on this thread) calls init_panic_hook(), which
        // installs a process-wide panic hook that calls std::process::exit(1)
        // on ANY panic. That hook has no test-scoping -- left in place, it
        // silently breaks every #[should_panic] test that runs afterward in
        // this same process. Save and restore the hook around this test to
        // keep that side effect contained.
        let prev_hook = std::panic::take_hook();

        // Act - starts the engine's run loop on a background thread.
        let handle = run_interactive(ctx).expect("run_interactive should always return a handle");

        // The engine's run loop only ever exits once it processes a task
        // result with result_type == "Fin" (engine.rs handle_result) -- this
        // is the only way to make the spawned thread actually terminate.
        let shutdown_task = Task::new("Shutdown", 0, TaskResult::fin).unwrap();
        pkt.send_task(shutdown_task).unwrap();

        // Assert - if the loop never exits, this blocks forever instead of
        // returning, so a successful join is itself the proof it works.
        handle
            .join()
            .expect("engine thread should exit cleanly after the Fin task");

        std::panic::set_hook(prev_hook);
    }

    #[test]
    fn test_run_interactive_loads_observers_and_plugins_before_looping() {
        // Arrange
        let mut config = Config::default();
        config.debugging.is_debugging = true;
        config.debugging.wait_before_execution = 0;
        let mut ctx = summon_requirements(config);
        let pkt = ctx.packet_handle();

        let obs_core = Arc::new(TestObsLogic);
        let obs_job = ObsJob::new(move |_obs: Arc<Observer>| {});
        ctx.observers
            .push(Observer::new("ExtraObserver", obs_core, obs_job, ctx.packet_handle()).unwrap());

        let plg_core = Arc::new(TestPlgLogic);
        let plg_job = || TaskResult::new("Ok", "plugin ran".to_string(), "Main");
        ctx.plugins
            .push(Plugin::new("ExtraPlugin", plg_core, ctx.packet_handle(), plg_job).unwrap());

        // See test_run_interactive_processes_task_and_exits_on_fin -- same
        // process-wide panic hook containment is needed here.
        let prev_hook = std::panic::take_hook();

        // Act - this exercises the first-iteration setup branches that load
        // any observers/plugins registered on the context, plus the
        // debug-mode wait-before-execution branch (set to 0 to stay fast).
        let handle = run_interactive(ctx).expect("run_interactive should always return a handle");

        let shutdown_task = Task::new("Shutdown", 0, TaskResult::fin).unwrap();
        pkt.send_task(shutdown_task).unwrap();

        // Assert
        handle
            .join()
            .expect("engine thread should exit cleanly after the Fin task");

        std::panic::set_hook(prev_hook);
    }
}

mod tests_run_service {
    use thryve_run::run::run_service::create_service;
    use thryve_utils::cfg::config::Config;

    #[test]
    fn test_create_service_with_default_config() {
        // Arrange
        let config = Config::default();

        // Act
        let (service, _) = create_service(config);

        // Assert - service and ctx should be created successfully
        // The service struct has Arc<AtomicBool> fields which can't be directly compared
        assert!(!service.is_running.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!service.is_paused.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn test_create_service_with_custom_pipe_capacity() {
        // Arrange
        let mut config = Config::default();
        config.pipes.task_pipe_capacity = 100;
        config.pipes.notif_pipe_capacity = 200;

        // Act
        let (_, ctx) = create_service(config);

        // Assert
        assert_eq!(ctx.config.pipes.task_pipe_capacity, 100);
        assert_eq!(ctx.config.pipes.notif_pipe_capacity, 200);
    }

    #[test]
    fn test_create_service_with_disabled_service_features() {
        // Arrange
        let mut config = Config::default();
        config.service.can_stop = false;
        config.service.can_pause = false;

        // Act
        let (_, ctx) = create_service(config);

        // Assert
        assert!(!ctx.config.service.can_stop);
        assert!(!ctx.config.service.can_pause);
    }

    #[test]
    fn test_create_service_with_debug_enabled() {
        // Arrange
        let mut config = Config::default();
        config.debugging.is_debugging = true;
        config.debugging.visual_graph = true;

        // Act
        let (_, ctx) = create_service(config);

        // Assert
        assert!(ctx.config.debugging.is_debugging);
        assert!(ctx.config.debugging.visual_graph);
    }

    #[test]
    fn test_create_service_preserves_all_config_values() {
        // Arrange
        let mut config = Config::default();
        config.engine.idle_wait = 150;
        config.service.can_stop = true;
        config.service.can_pause = true;
        config.pipes.task_pipe_capacity = 50;

        // Act
        let (_, ctx) = create_service(config);

        // Assert
        assert_eq!(ctx.config.engine.idle_wait, 150);
        assert!(ctx.config.service.can_stop);
        assert!(ctx.config.service.can_pause);
        assert_eq!(ctx.config.pipes.task_pipe_capacity, 50);
    }

    #[test]
    fn test_create_service_returns_valid_context() {
        // Arrange
        let config = Config::default();

        // Act
        let (_, ctx) = create_service(config);

        // Assert
        assert!(ctx.config.service.can_stop); // can_stop should be true
        assert!(ctx.config.service.can_pause); // can_pause should be true
    }
}

/// The service on Linux and macOS: it runs until SIGTERM arrives, or until a `Fin` ends the
/// engine, and then returns once the engine has finalized. On Windows the service needs the
/// service manager, so it's tested in `windows_service_e2e`.
#[cfg(unix)]
mod tests_run_service_on_unix {
    use std::path::Path;
    use std::sync::Arc;

    use thryve_run::run::run_service::{create_service, try_run_as_service};
    use thryve_utils::bases::plugin::Plugin;
    use thryve_utils::cfg::config::Config;
    use thryve_utils::errors::ThryveError;
    use thryve_utils::res::TaskResult;
    use thryve_utils::traits::plugin_logic::PlgLogic;

    use crate::shutdown_and_startup::{fresh_dir, read_log, stop_service_once_started};

    struct FinisherLogic;
    impl PlgLogic for FinisherLogic {
        thryve_utils::impl_as_any!(FinisherLogic);
        fn clean_up(&self) -> Result<(), ThryveError> {
            Ok(())
        }
    }

    /// A config whose root folder is `dir`, so the run's logs land in a folder of the test's own.
    fn config_in(dir: &Path) -> Config {
        let mut config = Config::default();
        config.init.root_dir = dir.display().to_string();
        config
    }

    #[test]
    fn on_unix_the_service_stops_gracefully_on_sigterm() {
        // Arrange
        let dir = fresh_dir("unix_service_sigterm");
        let (service, ctx) = create_service(config_in(&dir));

        // Running a service installs a process-wide panic hook; see
        // tests_run_interactive::test_run_interactive_processes_task_and_exits_on_fin.
        let prev_hook = std::panic::take_hook();

        // Act - this thread runs the service; another sends SIGTERM once it has started
        let stopper = stop_service_once_started(&dir);
        let result = try_run_as_service(service, ctx);
        let log_dir = stopper.join().unwrap();

        std::panic::set_hook(prev_hook);

        // Assert - it returned on its own, and the engine finalized before it did
        assert!(result.is_ok(), "{result:?}");
        let log_dir = log_dir.expect("the service never created its log folder");
        let main = read_log(&log_dir, "Main.log");
        assert!(main.contains("Engine Finalized"), "{main}");
    }

    #[test]
    fn on_unix_the_service_ends_when_a_fin_ends_the_engine() {
        // Arrange - a plugin whose entry point returns `Fin`, so no signal is needed
        let dir = fresh_dir("unix_service_fin");
        let (service, mut ctx) = create_service(config_in(&dir));
        let plugin = Plugin::new(
            "Finisher",
            Arc::new(FinisherLogic),
            ctx.packet_handle(),
            TaskResult::fin,
        )
        .unwrap();
        ctx.plugins.push(plugin);

        let prev_hook = std::panic::take_hook();

        // Act
        let result = try_run_as_service(service, ctx);

        std::panic::set_hook(prev_hook);

        // Assert
        assert!(result.is_ok(), "{result:?}");
        let log_dir = std::fs::read_dir(dir.join("log"))
            .unwrap()
            .next()
            .expect("the run's log folder")
            .unwrap()
            .path();
        let main = read_log(&log_dir, "Main.log");
        assert!(main.contains("Engine Finalized"), "{main}");
    }
}
