// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright (C) 2026 Dataspool Contributors

//! Read-only Elasticsearch connection, index and schema preflight checks.

use super::DocumentConfig;
use reqwest::{Client, Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EndpointPreflight {
    pub endpoint: String,
    pub connected: bool,
    pub cluster_name: Option<String>,
    pub version: Option<String>,
    pub index: String,
    pub index_exists: Option<bool>,
    pub read_permission: Option<bool>,
    pub write_permission: Option<bool>,
    pub create_index_permission: Option<bool>,
    pub mapping: Option<Value>,
    pub settings: Option<Value>,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ConfigDifference {
    pub path: String,
    pub source: Option<Value>,
    pub target: Option<Value>,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MigrationPreflightReport {
    pub source: EndpointPreflight,
    pub target: EndpointPreflight,
    pub mapping_differences: Vec<ConfigDifference>,
    pub settings_differences: Vec<ConfigDifference>,
    pub ready: bool,
}

fn endpoint_url(base: &str, segments: &[&str]) -> Result<Url, String> {
    let mut url = Url::parse(base).map_err(|_| "Invalid Elasticsearch endpoint URL".to_string())?;
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| "Elasticsearch endpoint URL cannot be used as a base".to_string())?;
        path.pop_if_empty();
        for segment in segments {
            path.push(segment);
        }
    }
    Ok(url)
}

async fn get_json(client: &Client, url: Url) -> Result<(StatusCode, Value), String> {
    let response = client.get(url).send().await.map_err(|_| {
        "Elasticsearch request failed; check endpoint reachability and TLS".to_string()
    })?;
    let status = response.status();
    let body = response.json::<Value>().await.unwrap_or(Value::Null);
    Ok((status, body))
}

async fn check_privileges(
    client: &Client,
    base: &str,
    index: &str,
    privileges: &[&str],
) -> Option<bool> {
    let url = endpoint_url(base, &["_security", "user", "_has_privileges"]).ok()?;
    let response = client
        .post(url)
        .json(&json!({"cluster": [], "index": [{"names": [index], "privileges": privileges}]}))
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let body = response.json::<Value>().await.ok()?;
    let indices = body.get("index")?.as_object()?;
    if indices.is_empty() {
        return Some(false);
    }
    Some(indices.values().all(|permissions| {
        let Some(permissions) = permissions.as_object() else {
            return false;
        };
        privileges.iter().all(|privilege| {
            permissions
                .get(*privilege)
                .and_then(Value::as_bool)
                .unwrap_or(false)
        })
    }))
}

async fn inspect_endpoint(config: &DocumentConfig, is_target: bool) -> EndpointPreflight {
    let endpoint = config.urls.first().cloned().unwrap_or_default();
    let mut result = EndpointPreflight {
        endpoint: endpoint.clone(),
        connected: false,
        cluster_name: None,
        version: None,
        index: config.index.clone(),
        index_exists: None,
        read_permission: None,
        write_permission: None,
        create_index_permission: None,
        mapping: None,
        settings: None,
        errors: Vec::new(),
    };
    let client = match config.build_http_client() {
        Ok(client) => client,
        Err(error) => {
            result.errors.push(error.to_string());
            return result;
        }
    };
    let root_url = match endpoint_url(&endpoint, &[]) {
        Ok(url) => url,
        Err(error) => {
            result.errors.push(error);
            return result;
        }
    };
    let root = match get_json(&client, root_url).await {
        Ok((status, body)) if status.is_success() => body,
        Ok((status, _)) => {
            result
                .errors
                .push(format!("Cluster info request returned HTTP {status}"));
            return result;
        }
        Err(error) => {
            result.errors.push(error);
            return result;
        }
    };
    result.connected = true;
    result.cluster_name = root
        .get("cluster_name")
        .and_then(Value::as_str)
        .map(str::to_owned);
    result.version = root
        .pointer("/version/number")
        .and_then(Value::as_str)
        .map(str::to_owned);

    if config.index.trim().is_empty() || config.index.contains('/') || config.index.contains('?') {
        result
            .errors
            .push("Index name/pattern is empty or contains an invalid path character".into());
        return result;
    }
    let index_url = match endpoint_url(&endpoint, &[&config.index]) {
        Ok(url) => url,
        Err(error) => {
            result.errors.push(error);
            return result;
        }
    };
    let exists_response = client.request(Method::HEAD, index_url).send().await;
    match exists_response {
        Ok(response) if response.status().is_success() => result.index_exists = Some(true),
        Ok(response) if response.status() == StatusCode::NOT_FOUND => {
            result.index_exists = Some(false)
        }
        Ok(response) => result.errors.push(format!(
            "Index existence check returned HTTP {}",
            response.status()
        )),
        Err(_) => result.errors.push("Index existence check failed".into()),
    }

    if let Some(index_exists) = result.index_exists {
        if index_exists {
            let search_url = endpoint_url(&endpoint, &[&config.index, "_search"]);
            if let Ok(search_url) = search_url {
                let response = client
                    .post(search_url)
                    .json(&json!({"size": 0, "track_total_hits": false}))
                    .send()
                    .await;
                result.read_permission =
                    response.ok().map(|response| response.status().is_success());
            }
            match endpoint_url(&endpoint, &[&config.index, "_mapping"]) {
                Ok(url) => match get_json(&client, url).await {
                    Ok((status, mapping)) if status.is_success() => result.mapping = Some(mapping),
                    Ok((status, _)) => result
                        .errors
                        .push(format!("Mapping inspection returned HTTP {status}")),
                    Err(error) => result.errors.push(error),
                },
                Err(error) => result.errors.push(error),
            }
            match endpoint_url(&endpoint, &[&config.index, "_settings"]) {
                Ok(url) => match get_json(&client, url).await {
                    Ok((status, settings)) if status.is_success() => {
                        result.settings = Some(settings)
                    }
                    Ok((status, _)) => result
                        .errors
                        .push(format!("Settings inspection returned HTTP {status}")),
                    Err(error) => result.errors.push(error),
                },
                Err(error) => result.errors.push(error),
            }
        }
    }
    if is_target {
        result.write_permission =
            check_privileges(&client, &endpoint, &config.index, &["write"]).await;
        result.create_index_permission =
            check_privileges(&client, &endpoint, &config.index, &["create_index"]).await;
    }
    result
}

fn normalize_index_values(value: &Value, member: &str) -> Option<Value> {
    let mut normalized = value
        .as_object()?
        .values()
        .filter_map(|index| index.get(member).cloned())
        .collect::<Vec<_>>();
    if normalized.is_empty() {
        return None;
    }
    normalized.sort_by_key(Value::to_string);
    Some(Value::Array(normalized))
}

fn flatten(value: &Value, prefix: &str, output: &mut BTreeMap<String, Value>) {
    match value {
        Value::Object(object) if !object.is_empty() => {
            for (key, child) in object {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                if matches!(key.as_str(), "uuid" | "creation_date" | "provided_name") {
                    continue;
                }
                flatten(child, &path, output);
            }
        }
        _ => {
            output.insert(prefix.to_string(), value.clone());
        }
    }
}

fn differences(source: Option<&Value>, target: Option<&Value>) -> Vec<ConfigDifference> {
    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    if let Some(value) = source {
        flatten(value, "", &mut left);
    }
    if let Some(value) = target {
        flatten(value, "", &mut right);
    }
    let keys = left
        .keys()
        .chain(right.keys())
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    keys.into_iter()
        .filter_map(|path| {
            let source = left.get(&path).cloned();
            let target = right.get(&path).cloned();
            if source == target {
                return None;
            }
            let kind = match (&source, &target) {
                (Some(_), None) => "source_only",
                (None, Some(_)) => "target_only",
                _ => "different",
            };
            Some(ConfigDifference {
                path,
                source,
                target,
                kind: kind.into(),
            })
        })
        .take(200)
        .collect()
}

pub async fn preflight_migration(
    source: &DocumentConfig,
    target: &DocumentConfig,
) -> MigrationPreflightReport {
    let source_result = inspect_endpoint(source, false).await;
    let target_result = inspect_endpoint(target, true).await;
    let source_mapping = source_result
        .mapping
        .as_ref()
        .and_then(|value| normalize_index_values(value, "mappings"));
    let target_mapping = target_result
        .mapping
        .as_ref()
        .and_then(|value| normalize_index_values(value, "mappings"));
    let source_settings = source_result
        .settings
        .as_ref()
        .and_then(|value| normalize_index_values(value, "settings"));
    let target_settings = target_result
        .settings
        .as_ref()
        .and_then(|value| normalize_index_values(value, "settings"));
    let mapping_differences = differences(source_mapping.as_ref(), target_mapping.as_ref());
    let settings_differences = differences(source_settings.as_ref(), target_settings.as_ref());
    let source_ready = source_result.connected
        && source_result.index_exists == Some(true)
        && source_result.read_permission == Some(true);
    let target_ready = target_result.connected
        && ((target_result.index_exists == Some(true)
            && target_result.write_permission == Some(true))
            || (target_result.index_exists == Some(false)
                && target_result.create_index_permission == Some(true)));
    MigrationPreflightReport {
        source: source_result,
        target: target_result,
        mapping_differences,
        settings_differences,
        ready: source_ready && target_ready,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_names_do_not_create_false_mapping_differences() {
        let source =
            json!({"source-index": {"mappings": {"properties": {"name": {"type": "keyword"}}}}});
        let target =
            json!({"target-index": {"mappings": {"properties": {"name": {"type": "keyword"}}}}});
        assert_eq!(
            normalize_index_values(&source, "mappings"),
            normalize_index_values(&target, "mappings")
        );
    }

    #[test]
    fn schema_differences_are_path_specific_and_ignore_volatile_settings() {
        let source = json!({"properties": {"name": {"type": "text"}}, "uuid": "one"});
        let target = json!({"properties": {"name": {"type": "keyword"}}, "uuid": "two"});
        let found = differences(Some(&source), Some(&target));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].path, "properties.name.type");
        assert_eq!(found[0].kind, "different");
    }
}
