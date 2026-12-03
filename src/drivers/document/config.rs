// SPDX-License-Identifier: AGPL-3.0-or-later
//
// Dataspool - Hybrid-mode data migration and orchestration platform
// Copyright (C) 2026 Dataspool Contributors
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

//! Document store configuration

use crate::error::DriverError;
use reqwest::{Client, ClientBuilder};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use url::Url;

/// Document store connection configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocumentConfig {
    /// Document store cluster URLs (e.g., ["http://localhost:9200"])
    pub urls: Vec<String>,

    /// Optional username for authentication
    pub username: Option<String>,

    /// Optional password for authentication
    pub password: Option<String>,

    /// Optional API key for legacy, non-federated configurations. Federated plans must use credential_ref.
    pub api_key: Option<String>,

    /// Opaque local secret reference. Resolved only by the executing Dataspool process
    /// from DATASPOOL_SECRET_<REFERENCE>; the referenced value is never replicated in Raft.
    #[serde(default)]
    pub credential_ref: Option<String>,

    /// Connection timeout in seconds
    #[serde(default = "default_timeout")]
    pub timeout_secs: u64,

    /// Enable TLS certificate validation
    #[serde(default = "default_true")]
    pub verify_ssl: bool,

    /// Index pattern to read from (e.g., "logs-*")
    pub index: String,

    /// Optional query filter (Query DSL)
    pub query: Option<serde_json::Value>,

    /// Scroll/PIT timeout in minutes
    #[serde(default = "default_scroll_timeout")]
    pub scroll_timeout_mins: u64,

    /// Batch size for read operations
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,

    /// Force use Scroll API (disable PIT)
    #[serde(default)]
    pub force_scroll: bool,
}

fn default_timeout() -> u64 {
    30
}

fn default_true() -> bool {
    true
}

fn default_scroll_timeout() -> u64 {
    5
}

fn default_batch_size() -> usize {
    1000
}

impl DocumentConfig {
    /// Create minimal config for local testing
    pub fn local(index: impl Into<String>) -> Self {
        Self {
            urls: vec!["http://localhost:9200".to_string()],
            username: None,
            password: None,
            api_key: None,
            credential_ref: None,
            timeout_secs: 30,
            verify_ssl: false,
            index: index.into(),
            query: None,
            scroll_timeout_mins: 5,
            batch_size: 1000,
            force_scroll: false,
        }
    }

    /// Resolve an opaque credential reference from this process' local environment.
    /// References are identifiers, never secret values, and are safe to replicate.
    pub fn resolve_credential(&self) -> crate::error::Result<Option<String>> {
        let Some(reference) = self.credential_ref.as_deref() else {
            return Ok(None);
        };
        if reference.is_empty()
            || reference.len() > 64
            || !reference
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return Err(DriverError::DataError(
                "Invalid credential_ref; use 1-64 uppercase letters, digits or underscores".into(),
            )
            .into());
        }
        let variable = format!("DATASPOOL_SECRET_{reference}");
        let value = std::env::var(&variable).map_err(|_| {
            DriverError::ConnectionFailed(format!(
                "Credential reference '{reference}' is not available on this worker"
            ))
        })?;
        if value.is_empty() {
            return Err(DriverError::ConnectionFailed(format!(
                "Credential reference '{reference}' resolved to an empty value"
            ))
            .into());
        }
        Ok(Some(value))
    }

    /// Validate that exactly one supported authentication mode is configured.
    fn validate_auth_config(&self) -> crate::error::Result<()> {
        let has_username = self
            .username
            .as_deref()
            .is_some_and(|value| !value.is_empty());
        let has_password = self
            .password
            .as_deref()
            .is_some_and(|value| !value.is_empty());
        let has_api_key = self
            .api_key
            .as_deref()
            .is_some_and(|value| !value.is_empty());
        let has_reference = self.credential_ref.is_some();

        if has_reference && (has_password || has_api_key) {
            return Err(DriverError::DataError(
                "credential_ref cannot be combined with inline password or api_key".into(),
            )
            .into());
        }
        if has_username && has_api_key {
            return Err(DriverError::DataError(
                "username authentication cannot be combined with api_key authentication".into(),
            )
            .into());
        }
        if has_password && !has_username {
            return Err(DriverError::DataError(
                "password authentication requires a username".into(),
            )
            .into());
        }
        if has_username && !has_password && !has_reference {
            return Err(DriverError::DataError(
                "username authentication requires a password or credential_ref".into(),
            )
            .into());
        }
        Ok(())
    }

    /// Build an HTTP client using a process-local credential reference when configured.
    pub fn build_http_client(&self) -> crate::error::Result<Client> {
        self.validate_auth_config()?;
        let mut builder = ClientBuilder::new()
            .timeout(self.timeout())
            .danger_accept_invalid_certs(!self.verify_ssl);
        let resolved = self.resolve_credential()?;
        let mut headers = reqwest::header::HeaderMap::new();
        if let Some(username) = self.username.as_deref() {
            if let Some(password) = resolved.as_deref().or(self.password.as_deref()) {
                use base64::Engine;
                let token = base64::engine::general_purpose::STANDARD
                    .encode(format!("{username}:{password}"));
                headers.insert(
                    reqwest::header::AUTHORIZATION,
                    reqwest::header::HeaderValue::from_str(&format!("Basic {token}")).map_err(
                        |_| DriverError::ConnectionFailed("Invalid authentication header".into()),
                    )?,
                );
            }
        } else if let Some(api_key) = self.api_key.as_deref().or(resolved.as_deref()) {
            use base64::Engine;
            let token = base64::engine::general_purpose::STANDARD.encode(api_key);
            headers.insert(
                reqwest::header::AUTHORIZATION,
                reqwest::header::HeaderValue::from_str(&format!("ApiKey {token}")).map_err(
                    |_| DriverError::ConnectionFailed("Invalid authentication header".into()),
                )?,
            );
        }
        if !headers.is_empty() {
            builder = builder.default_headers(headers);
        }
        builder.build().map_err(|_| {
            DriverError::ConnectionFailed("Failed to build Elasticsearch HTTP client".into()).into()
        })
    }

    /// Parse and validate URLs
    pub fn parse_urls(&self) -> crate::error::Result<Vec<Url>> {
        self.urls
            .iter()
            .map(|endpoint| {
                let parsed = Url::parse(endpoint).map_err(|_| {
                    DriverError::DataError("Invalid document store endpoint URL".into())
                })?;
                if !matches!(parsed.scheme(), "http" | "https")
                    || parsed.host_str().is_none()
                    || !parsed.username().is_empty()
                    || parsed.password().is_some()
                    || parsed.query().is_some()
                    || parsed.fragment().is_some()
                {
                    return Err(DriverError::DataError(
                        "Document store endpoints must be HTTP(S) URLs without userinfo, query parameters or fragments".into(),
                    ).into());
                }
                Ok(parsed)
            })
            .collect()
    }

    /// Get connection timeout
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs)
    }

    /// Get scroll/PIT timeout
    pub fn scroll_timeout(&self) -> Duration {
        Duration::from_secs(self.scroll_timeout_mins * 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_config() {
        let config = DocumentConfig::local("test-index");
        assert_eq!(config.index, "test-index");
        assert_eq!(config.urls.len(), 1);
        assert_eq!(config.batch_size, 1000);
    }

    #[test]
    fn test_parse_urls() {
        let config = DocumentConfig {
            urls: vec![
                "http://localhost:9200".to_string(),
                "https://db.example.com:443".to_string(),
            ],
            username: None,
            password: None,
            api_key: None,
            credential_ref: None,
            timeout_secs: 30,
            verify_ssl: true,
            index: "test".to_string(),
            query: None,
            scroll_timeout_mins: 5,
            batch_size: 1000,
            force_scroll: false,
        };

        let urls = config.parse_urls().unwrap();
        assert_eq!(urls.len(), 2);
        assert_eq!(urls[0].as_str(), "http://localhost:9200/");
        assert_eq!(urls[1].as_str(), "https://db.example.com/");
    }

    #[test]
    fn test_endpoint_urls_reject_embedded_credentials_and_request_data() {
        for endpoint in [
            "https://alice:secret@example.com:9200",
            "https://alice@example.com:9200",
            "https://example.com:9200?api_key=secret",
            "https://example.com:9200/#token",
            "ftp://example.com:9200",
        ] {
            let mut config = DocumentConfig::local("test");
            config.urls = vec![endpoint.to_string()];
            let error = config.parse_urls().unwrap_err().to_string();
            assert!(error.contains("without userinfo"));
            assert!(!error.contains("secret"));
            assert!(!error.contains("alice"));
        }
    }

    #[test]
    fn test_auth_config_rejects_ambiguous_or_incomplete_modes() {
        let mut config = DocumentConfig::local("test");
        config.credential_ref = Some("ES_SECRET".into());
        config.password = Some("inline-secret".into());
        assert!(config.validate_auth_config().is_err());

        let mut config = DocumentConfig::local("test");
        config.password = Some("inline-secret".into());
        assert!(config.validate_auth_config().is_err());

        let mut config = DocumentConfig::local("test");
        config.username = Some("elastic".into());
        assert!(config.validate_auth_config().is_err());

        let mut config = DocumentConfig::local("test");
        config.username = Some("elastic".into());
        config.credential_ref = Some("ES_SECRET".into());
        assert!(config.validate_auth_config().is_ok());

        let mut config = DocumentConfig::local("test");
        config.api_key = Some("legacy-api-key".into());
        assert!(config.validate_auth_config().is_ok());
    }

    #[test]
    fn test_invalid_url() {
        let config = DocumentConfig {
            urls: vec!["not-a-url".to_string()],
            username: None,
            password: None,
            api_key: None,
            credential_ref: None,
            timeout_secs: 30,
            verify_ssl: true,
            index: "test".to_string(),
            query: None,
            scroll_timeout_mins: 5,
            batch_size: 1000,
            force_scroll: false,
        };

        assert!(config.parse_urls().is_err());
    }
}
