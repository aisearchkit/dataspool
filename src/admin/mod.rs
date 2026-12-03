// SPDX-License-Identifier: AGPL-3.0-or-later
//! Authenticated operational APIs and UI.

mod dlq;

pub use dlq::DlqApi;
pub(crate) use dlq::validate_federated_credential_config;
