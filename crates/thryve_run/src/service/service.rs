// Thryve — Copyright (c) 2026 Youssef Mostafa Abdellatif
//
// This file is part of Thryve, dual-licensed under the GNU Affero General
// Public License v3.0 (or later) and a separate Commercial License.
// See LICENSE and COMMERCIAL.md in the repository root, or visit
// https://thryve-framework.com for licensing options.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

//! The service mode: the Thryve engine running in the background, started and stopped by the
//! system's service manager.
//!
//! # Overview
//!
//! The [`Thryve`] struct runs the engine as a service and manages its lifecycle. Its API is the
//! same on every platform; what the service answers to differs:
//!
//! - **Windows**: the service registers with the Service Control Manager, which sends Start,
//!   Stop, Pause and Resume.
//! - **Linux and macOS**: systemd or launchd start the program as an ordinary process and stop it
//!   with the SIGTERM signal. The service starts its engine at once and runs until SIGTERM
//!   arrives. There's no pause there, and `can_pause` and `can_stop` have no effect.
//!
//! # Service Lifecycle
//!
//! 1. **Creation**: A new [`Thryve`] instance is created with a [`Config`]
//! 2. **Setup**: The engine is set up through the shared startup sequence
//!    ([`EngineInitialization`]) before the service connects to anything, so a failed setup is
//!    returned as an error. On Linux and macOS, SIGTERM is registered before that
//! 3. **Registration** (Windows): The service registers with the Service Control Manager
//! 4. **Execution**: The service runs the engine and answers the service manager
//! 5. **Termination**: The service gracefully shuts down the engine on Stop (Windows) or SIGTERM
//!    (Linux and macOS)
//!
//! # Supported Commands
//!
//! On Windows:
//!
//! - **Start**: Hands the prepared engine to its thread, which starts processing. A second
//!   `Start` is logged and ignored
//! - **Stop**: Gracefully shuts down the engine and terminates the service
//! - **Pause**: Suspends engine processing while maintaining state
//! - **Resume**: Resumes engine processing after a pause
//!
//! On Linux and macOS, SIGTERM does what Stop does, and the engine starts as soon as it's set up.
//!
//! # Example
//!
//! ```no_run
//! use thryve_utils::cfg::config::Config;
//! use thryve_run::service::service::Thryve;
//!
//! let config = Config::default();
//! let (mut service, ctx) = Thryve::new(config);
//! service.run_service(ctx)?;
//! # Ok::<(), thryve_utils::errors::ThryveError>(())
//! ```

#[cfg(windows)]
use windows_services::{Command, Service};

#[cfg(unix)]
use std::{marker::PhantomData, time::Duration};

use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};

use crossbeam::channel::{bounded, unbounded};

use thryve_core::runtime::engine::Engine;
use thryve_utils::packets::notif_log::Log;
use thryve_utils::packets::packet_handle::PacketHandle;
use thryve_utils::{
    cfg::{config::Config, ctx::Ctx},
    errors::{StartupError, ThryveError},
};

use crate::init::init::EngineInitialization;

/// The Thryve engine running as a service.
///
/// It manages the lifecycle of the engine when it runs as a service. On Windows it handles the
/// Service Control Manager's commands (start, stop, pause, resume); on Linux and macOS it starts
/// the engine at once and stops it on SIGTERM.
///
/// # Fields
///
/// - `is_running`: Atomic flag indicating whether the service is currently running
/// - `is_paused`: Atomic flag indicating whether the service is currently paused
/// - `windows_service_instance` (Windows): The underlying Windows service instance
///
/// # Lifetime Parameter
///
/// - `'a`: On Windows, the lifetime of the service instance, tied to the Windows service handle.
///   On Linux and macOS it holds nothing; it's there so that the type is the same everywhere
///
/// # Example
///
/// ```no_run
/// use thryve_utils::cfg::config::Config;
/// use thryve_run::service::service::Thryve;
///
/// let config = Config::default();
/// let (mut service, ctx) = Thryve::new(config);
/// service.run_service(ctx)?;
/// # Ok::<(), thryve_utils::errors::ThryveError>(())
/// ```
pub struct Thryve<'a> {
    /// Whether the engine should keep running. Clearing it stops the engine loop.
    pub is_running: Arc<AtomicBool>,
    /// Whether the engine should be paused. The engine loop pauses or resumes to match it.
    pub is_paused: Arc<AtomicBool>,

    #[cfg(windows)]
    /// The Windows service this wraps.
    pub windows_service_instance: Service<'a>,

    /// Holds the lifetime `'a`, which only the Windows service uses.
    #[cfg(unix)]
    pub _marker: PhantomData<&'a ()>,
}

impl<'a> Thryve<'a> {
    /// Creates a new Thryve service instance with the given configuration.
    ///
    /// On Windows, this constructor sets the service's capabilities (pause/stop) from the
    /// configuration. On every platform, it creates the communication channels for task and
    /// notification pipes, and returns both the service instance and the context required for
    /// engine execution.
    ///
    /// # Arguments
    ///
    /// * `config` - The configuration containing service capabilities and pipe settings
    ///
    /// # Returns
    ///
    /// A tuple containing:
    /// - A new [`Thryve`] service instance configured with the specified capabilities
    /// - A [`Ctx`] instance with initialized communication channels. Its packet handle refuses
    ///   tasks and notifications until [`run_service`](Self::run_service) has made the engine
    ///   (see [`PacketHandle::refuse_sends`]); send from the plugins' init tasks, or from other
    ///   threads once the service runs
    ///
    /// # Service Capabilities
    ///
    /// On Windows, the service capabilities are configured based on the `config.service`
    /// settings (on Linux and macOS they have no effect):
    /// - If `can_pause` is true, the service supports pause/resume commands
    /// - If `can_stop` is true, the service supports stop commands
    ///
    /// # Example
    ///
    /// ```no_run
    /// use thryve_utils::cfg::config::Config;
    /// use thryve_run::service::service::Thryve;
    ///
    /// let config = Config::default();
    /// let (service, ctx) = Thryve::new(config);
    /// ```
    pub fn new(config: Config) -> (Self, Ctx) {
        // Create the channels that will be used to send tasks and notifications to the engine.
        let (task_tx, task_rx) = bounded(config.pipes.task_pipe_capacity);
        let (notif_tx, notif_rx) = bounded(config.pipes.notif_pipe_capacity);
        let (status_tx, status_rx) = unbounded();

        // Initialize the service struct with the created channels and the service instance.
        #[cfg(windows)]
        let mut svc: Thryve<'a> = Thryve {
            is_running: Arc::new(AtomicBool::new(false)),
            is_paused: Arc::new(AtomicBool::new(false)),

            windows_service_instance: Service::new(),
        };

        #[cfg(unix)]
        let svc: Thryve<'a> = Thryve {
            is_running: Arc::new(AtomicBool::new(false)),
            is_paused: Arc::new(AtomicBool::new(false)),

            _marker: PhantomData,
        };

        #[cfg(windows)]
        // Set the service capabilities based on the configuration.
        if config.service.can_pause {
            svc.windows_service_instance.can_pause();
        }

        #[cfg(windows)]
        if config.service.can_stop {
            svc.windows_service_instance.can_stop();
        }

        // Create the context that will be passed to the engine, containing the configuration, channels, and packet handle.
        let ctx = if config.debugging.is_debugging {
            let packet_handle =
                PacketHandle::new(task_tx, notif_tx, status_tx, config.debugging.visual_graph);
            packet_handle.refuse_sends();

            Ctx::new(config.clone(), task_rx, notif_rx, status_rx, packet_handle)
        } else {
            let packet_handle = PacketHandle::new(task_tx, notif_tx, status_tx, false);
            packet_handle.refuse_sends();

            Ctx::new(config, task_rx, notif_rx, status_rx, packet_handle)
        };

        // Return the service instance and the context.
        (svc, ctx)
    }

    /// Runs the Thryve service and manages its execution lifecycle.
    ///
    /// This is the primary entry point for service execution. It sets the engine up first, then
    /// blocks until the service stops. On Windows it registers with the Service Control Manager
    /// and listens for its commands. On Linux and macOS it registers for SIGTERM before the
    /// setup, starts the engine as soon as it's set up, and checks for SIGTERM about ten times a
    /// second. The engine runs in a dedicated thread, so the service stays responsive at all
    /// times.
    ///
    /// # Arguments
    ///
    /// * `ctx` - The context containing configuration, observers, plugins, and communication channels
    ///
    /// # Engine Lifecycle
    ///
    /// Before the service connects to the service manager, the shared startup sequence
    /// ([`EngineInitialization::prepare`]) sets the engine up on this thread:
    /// 1. Spawns the engine thread, which waits for its engine
    /// 2. Creates the log folders and files, and installs the panic hook
    /// 3. Starts the worker threads, the logger and, in graph mode, the topology handler
    /// 4. Loads all configured observers and plugins
    /// 5. Starts the observer sorter thread
    ///
    /// On stop, the engine:
    /// 1. Exits the main processing loop
    /// 2. Performs finalization and cleanup
    ///
    /// # Behavior
    ///
    /// On Windows, the service responds to the following commands:
    ///
    /// - **Start**: Sets the running flag, then hands the prepared engine to its thread, which
    ///   begins processing tasks and notifications. A second `Start` finds no engine left to hand
    ///   over; it's logged and ignored
    /// - **Stop**: Clears the running flag, then waits for the engine thread, which finalizes the
    ///   engine before it ends. Windows sees the service as stopped only after that
    /// - **Pause**: Sets the pause flag, causing the engine to suspend processing
    /// - **Resume**: Clears the pause flag, allowing the engine to resume processing
    ///
    /// On Linux and macOS, the running flag is set and the engine handed over as soon as it's set
    /// up, and SIGTERM does what Stop does. There's no pause.
    ///
    /// A `Fin` task result also ends the engine loop; the engine is then already finalized. On
    /// Linux and macOS the service then returns; on Windows it waits for Stop.
    ///
    /// # Errors
    ///
    /// - Returns the error of the first setup step that fails, before connecting to the service
    ///   manager. See [`EngineInitialization::prepare`] for the list.
    /// - On Windows, returns [`StartupError::Service`] if the process wasn't started by the service
    ///   manager. The prepared engine is then stopped again.
    /// - On Linux and macOS, returns [`StartupError::StopSignalRegistration`] if SIGTERM can't be
    ///   registered, before anything is set up; and the error of handing the engine to its thread
    ///   (see [`EngineInitialization::complete_and_run`]), which stops the engine again.
    ///
    /// Either way, no Thryve thread is left running, and the error is written to `Error.log` once
    /// the log folder exists.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use thryve_utils::cfg::config::Config;
    /// use thryve_run::service::service::Thryve;
    ///
    /// let config = Config::default();
    /// let (mut service, ctx) = Thryve::new(config);
    /// service.run_service(ctx)?;
    /// # Ok::<(), thryve_utils::errors::ThryveError>(())
    /// ```
    pub fn run_service(&mut self, ctx: Ctx) -> Result<(), ThryveError> {
        let packet_handle = ctx.packet_handle();

        // Cloning the atomic flags for running and paused states to be used in the service command handling.
        let is_running: Arc<AtomicBool> = self.is_running.clone();
        let pause_flag: Arc<AtomicBool> = self.is_paused.clone();

        // A second pair of clones for the engine loop. All of them point at the same two flags,
        // so the loop sees every change the commands make.
        let is_running_clone = is_running.clone();
        let pause_flag_clone = pause_flag.clone();

        // The engine thread's handle, stored by Start so that Stop can join it.
        let engine_thread: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> =
            Arc::new(Mutex::new(None));
        let engine_thread_clone = engine_thread.clone();

        #[cfg(unix)]
        let term = Arc::new(AtomicBool::new(false));
        #[cfg(unix)]
        let register_result =
            signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&term));
        #[cfg(unix)]
        register_result.map_err(|e| StartupError::StopSignalRegistration { source: e })?;

        // The prepared engine. Start takes it out of the slot; if the service manager can't be
        // reached, run_service takes it back out to abort it.
        let eng_init_slot: Arc<Mutex<Option<EngineInitialization>>> = Arc::new(Mutex::new(Some(
            EngineInitialization::prepare(ctx, move |eng| {
                engine_loop(eng, is_running_clone, pause_flag_clone)
            })?,
        )));
        let eng_init_slot_clone = eng_init_slot.clone();

        #[cfg(windows)]
        {
            // The service instance will call the closure whenever a command is received.
            // Start hands the prepared engine to its thread, Stop clears the running flag and waits
            // for the thread, and Pause and Resume flip the pause flag.
            // The engine will run until the is_running flag is set to false.
            // The engine will finalize itself when the is_running flag is set to false.
            let service_run =
                self.windows_service_instance
                    .run(move |_service, command| match command {
                        Command::Start => {
                            is_running.store(true, Ordering::SeqCst);

                            if let Some(eng_init) = eng_init_slot_clone
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .take()
                            {
                                if let Ok(handle) = eng_init.complete_and_run() {
                                    // Store the thread handle in the engine_thread variable so that we can join it later when stopping the service.
                                    *engine_thread_clone
                                        .lock()
                                        .unwrap_or_else(PoisonError::into_inner) = Some(handle);
                                }
                            } else {
                                packet_handle.send_status_log(Log::err(
                                    "service 'start' called multiple times".to_string(),
                                ));
                            }
                        }

                        // When the stop command is received, the is_running flag is set to false to signal the engine to stop running and finalize itself.
                        Command::Stop => {
                            // Set the is_running flag to false to signal the engine to stop running and finalize itself.
                            is_running.store(false, Ordering::SeqCst);
                            if let Some(handle) = engine_thread
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .take()
                            {
                                // Thread join failure is a fatal error - the engine thread panicked
                                if let Err(e) = handle.join() {
                                    // Thread join error indicates the engine thread panicked
                                    // This is a critical failure that requires immediate attention
                                    packet_handle.send_status_log(Log::err(format!(
                                        "Engine thread join error (thread panicked): {:?}",
                                        e
                                    )));
                                }
                            }
                        }

                        // When the pause command is received, the pause flag is set to true to signal the engine to pause its execution.
                        Command::Pause => {
                            pause_flag.store(true, Ordering::SeqCst);
                        }

                        // When the resume command is received, the pause flag is set to false to signal the engine to resume its execution.
                        Command::Resume => {
                            pause_flag.store(false, Ordering::SeqCst);
                        }
                        _ => {}
                    });

            if let Err(error) = service_run {
                let error = StartupError::Service {
                    error: error.to_string(),
                }
                .into();
                if let Some(eng_init) = eng_init_slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                {
                    eng_init.abort(&error);
                }

                return Err(error);
            }
        }

        #[cfg(unix)]
        {
            is_running.store(true, Ordering::SeqCst);

            if let Some(eng_init) = eng_init_slot_clone
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                let handle = eng_init.complete_and_run()?;

                // Store the thread handle in the engine_thread variable so that we can join it later when stopping the service.
                *engine_thread_clone
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(handle);
            }

            while !term.load(Ordering::Relaxed) {
                if let Some(handle) = engine_thread
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
                {
                    if handle.is_finished() {
                        break;
                    } else {
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            }

            is_running.store(false, Ordering::SeqCst);
            if let Some(handle) = engine_thread
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                // Thread join failure is a fatal error - the engine thread panicked
                if let Err(e) = handle.join() {
                    // Thread join error indicates the engine thread panicked
                    // This is a critical failure that requires immediate attention
                    packet_handle.send_status_log(Log::err(format!(
                        "Engine thread join error (thread panicked): {:?}",
                        e
                    )));
                }
            }
        }

        Ok(())
    }
}

/// The service's loop, run on the engine thread.
///
/// Runs until `Stop` (on Linux and macOS, SIGTERM) clears `is_running`, or a `Fin` task result
/// finalizes the engine (which sets its exit flag). On every turn it matches the engine to
/// `pause_flag`: it pauses or resumes the engine when the flag changes, and sleeps while paused.
/// At the end it finalizes the engine, unless a `Fin` task already did.
///
/// # Arguments
///
/// * `eng` - The engine, handed over by `Start` (on Linux and macOS, as soon as it's set up)
/// * `is_running` - Cleared by `Stop`, or on Linux and macOS by SIGTERM
/// * `pause_flag` - Set by `Pause`, cleared by `Resume`; never set on Linux and macOS
///
/// Public, but hidden from the docs, only so that the tests can run it on its own.
#[doc(hidden)]
pub fn engine_loop(mut eng: Engine, is_running: Arc<AtomicBool>, pause_flag: Arc<AtomicBool>) {
    // The engine will run in a loop until the is_running flag is set to false.
    while !eng.exit_flag && is_running.load(Ordering::SeqCst) {
        // Check the pause flag and pause or resume the engine accordingly.
        let engine_is_paused = eng.pause_flag;
        let is_pause_flag_loaded = pause_flag.load(Ordering::SeqCst);

        // If the pause flag is loaded and the engine is not paused, the engine gets paused.
        if is_pause_flag_loaded && !engine_is_paused {
            eng.pause(false);
        }
        // If the pause flag is not loaded and the engine is paused, the engine gets resumed.
        else if !is_pause_flag_loaded && engine_is_paused {
            eng.resume(false);
        }

        // Run the engine's main loop once. This will process any tasks or notifications that are in the channels.
        eng.run_once();
    }

    // Finalize the engine by performing any necessary cleanup operations before shutting down.
    // Only `Stop` (on Linux and macOS, SIGTERM) gets here: a `Fin` has already finalized the
    // engine. Someone asked for this stop, so the summary of lost work, if any, goes to
    // `Main.log`.
    if !eng.exit_flag {
        eng.finalize(true);
    }
}
