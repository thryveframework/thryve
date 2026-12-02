// Thryve — Copyright (c) 2026 Youssef Mostafa Abdellatif
//
// This file is part of Thryve, dual-licensed under the GNU Affero General
// Public License v3.0 (or later) and a separate Commercial License.
// See LICENSE and COMMERCIAL.md in the repository root, or visit
// https://thryve-framework.com for licensing options.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

//! Integration tests: real, end-to-end exercises of the engine, FFI boundary,
//! and Windows Service lifecycle.
//!
//! These differ from the per-crate unit tests (`tests_core`, `tests_ffi`,
//! `tests_observers`, `tests_run`, `tests_utils`) in kind, not just size: unit
//! tests call one function/struct in isolation, often with a hand-built `Ctx`
//! that never runs the engine loop. Everything here spins up the real engine
//! (or a real Windows service, or the real FFI boundary) and drives it to
//! completion through actual threads/channels/OS calls.

pub mod engine_lifecycle;
pub mod ffi_lifecycle;
pub mod plugin_pipeline;
// It registers a real Windows service. The service on Linux and macOS is tested in
// `engine_lifecycle`.
#[cfg(windows)]
pub mod windows_service_e2e;
