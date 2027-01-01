//! Zero-dependency, read-only stdio MCP server for `dripgrep --mcp`.
//!
//! Exposes four workspace-confined tools over newline-delimited JSON-RPC 2.0:
//! `catalog`, `head`, `search`, and `where`. Streams with early cancellation, then sorts
//! and groups bounded results into a token-efficient MCP-specific format.

mod render;
mod tools;

use std::collections::HashMap;
use std::io::{self, BufRead, BufWriter, Write};
use std::path::{Component, Path, PathBuf};

use serde_json::{Value, json};

use crate::error::DripError;
use crate::format::container::normalize_archive_member;
use crate::model::ArchiveKind;
use tools::{handle_tools_call, mcp_instructions, tool_definitions};

const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";

#[derive(Debug, Clone)]
pub enum McpRootPolicy {
    /// Strictly pinned to explicit `--mcp-root` directories (never overridden by client `roots/list`).
    Pinned(Vec<PathBuf>),
    /// Dynamically tracks MCP client `roots/list` (and `notifications/roots/list_changed`),
    /// falling back to `fallback_cwd` when the client does not advertise `roots`.
    Dynamic { fallback_cwd: PathBuf },
}

#[derive(Debug, Clone)]
pub struct McpServerOptions {
    pub policy: McpRootPolicy,
    /// When `true`, explicit `paths` in tool calls may access any path (for externally sandboxed agents).
    /// Omitted `paths` still default to the configured roots/`cwd`.
    pub allow_any_path: bool,
}

/// Run the stdio MCP server strictly confined to explicit `roots` (blocking until stdin EOF).
pub fn run_stdio_server(roots: Vec<PathBuf>) -> Result<(), DripError> {
    run_stdio_server_with_policy(McpRootPolicy::Pinned(roots))
}

/// Run the stdio MCP server using the given [`McpRootPolicy`] (blocking until stdin EOF).
pub fn run_stdio_server_with_policy(policy: McpRootPolicy) -> Result<(), DripError> {
    run_stdio_server_with_options(McpServerOptions {
        policy,
        allow_any_path: false,
    })
}

/// Run the stdio MCP server using the given [`McpServerOptions`] (blocking until stdin EOF).
pub fn run_stdio_server_with_options(options: McpServerOptions) -> Result<(), DripError> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_mcp_server_with_options(options, stdin.lock(), BufWriter::new(stdout.lock()))
}

/// Canonicalize and validate explicit MCP workspace roots.
pub fn canonicalize_roots(roots: &[PathBuf]) -> Result<Vec<PathBuf>, DripError> {
    if roots.is_empty() {
        return Err(DripError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "at least one --mcp-root directory is required",
        )));
    }
    let mut out = Vec::with_capacity(roots.len());
    for root in roots {
        let canon = canonicalize_root_dir(root)?;
        if !out.contains(&canon) {
            out.push(canon);
        }
    }
    Ok(out)
}

fn canonicalize_root_dir(root: &Path) -> Result<PathBuf, DripError> {
    let canon = std::fs::canonicalize(root).map_err(|e| {
        DripError::Io(io::Error::new(
            e.kind(),
            format!("invalid MCP root '{}': {e}", root.display()),
        ))
    })?;
    if !canon.is_dir() {
        return Err(DripError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("MCP root '{}' is not a directory", root.display()),
        )));
    }
    Ok(canon)
}

/// Run the newline-delimited JSON-RPC 2.0 MCP loop strictly pinned to `roots`.
pub fn run_mcp_server<R: BufRead, W: Write>(
    roots: Vec<PathBuf>,
    reader: R,
    writer: W,
) -> Result<(), DripError> {
    run_mcp_server_with_policy(McpRootPolicy::Pinned(roots), reader, writer)
}

/// Run the newline-delimited JSON-RPC 2.0 MCP loop over arbitrary `reader`/`writer` streams.
pub fn run_mcp_server_with_policy<R: BufRead, W: Write>(
    policy: McpRootPolicy,
    reader: R,
    writer: W,
) -> Result<(), DripError> {
    run_mcp_server_with_options(
        McpServerOptions {
            policy,
            allow_any_path: false,
        },
        reader,
        writer,
    )
}

/// Run the newline-delimited JSON-RPC 2.0 MCP loop with explicit [`McpServerOptions`].
pub fn run_mcp_server_with_options<R: BufRead, W: Write>(
    options: McpServerOptions,
    mut reader: R,
    mut writer: W,
) -> Result<(), DripError> {
    let mut session = McpSession::new(options.policy, options.allow_any_path)?;
    let mut line = String::new();

    loop {
        line.clear();
        let read = reader.read_line(&mut line)?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let responses = match serde_json::from_str::<Value>(trimmed) {
            Ok(msg) => session.handle_message(&msg),
            Err(err) => vec![json_error(
                Value::Null,
                -32700,
                format!("Parse error: {err}"),
            )],
        };

        for resp in responses {
            if let Err(err) = write_json_line(&mut writer, &resp) {
                if err.kind() == io::ErrorKind::BrokenPipe {
                    return Ok(());
                }
                return Err(DripError::Io(err));
            }
        }
    }

    Ok(())
}

struct McpSession {
    pinned: bool,
    allow_any_path: bool,
    fallback_roots: Vec<PathBuf>,
    client_supports_roots: bool,
    active_roots: Option<Result<Vec<PathBuf>, String>>,
    next_request_id: u64,
    pending_roots_id: Option<String>,
    deferred_tool_calls: Vec<(Value, Value)>,
}

impl McpSession {
    fn new(policy: McpRootPolicy, allow_any_path: bool) -> Result<Self, DripError> {
        let (pinned, raw_roots) = match policy {
            McpRootPolicy::Pinned(roots) => (true, roots),
            McpRootPolicy::Dynamic { fallback_cwd } => (false, vec![fallback_cwd]),
        };
        let fallback_roots = canonicalize_roots(&raw_roots)?;
        Ok(Self {
            pinned,
            allow_any_path,
            fallback_roots,
            client_supports_roots: false,
            active_roots: None,
            next_request_id: 0,
            pending_roots_id: None,
            deferred_tool_calls: Vec::new(),
        })
    }

    fn effective_roots(&self) -> Result<&[PathBuf], &str> {
        if self.pinned || !self.client_supports_roots {
            return Ok(&self.fallback_roots);
        }
        match &self.active_roots {
            Some(Ok(roots)) => Ok(roots),
            Some(Err(err)) => Err(err.as_str()),
            None => Ok(&self.fallback_roots),
        }
    }

    fn make_roots_list_request(&mut self) -> Value {
        self.next_request_id += 1;
        let id = format!("dripgrep-roots-{}", self.next_request_id);
        self.pending_roots_id = Some(id.clone());
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "roots/list",
        })
    }

    fn handle_message(&mut self, msg: &Value) -> Vec<Value> {
        let method = msg.get("method").and_then(Value::as_str);

        // Client responses to server-initiated requests carry no `method`.
        if method.is_none() {
            if let Some(pending_id) = self.pending_roots_id.as_deref()
                && msg.get("id").and_then(Value::as_str) == Some(pending_id)
            {
                self.pending_roots_id = None;
                self.active_roots = Some(parse_roots_list_response(msg));
                let deferred = std::mem::take(&mut self.deferred_tool_calls);
                let mut responses = Vec::with_capacity(deferred.len());
                for (req_id, req_params) in deferred {
                    let resp = match self.effective_roots() {
                        Ok(roots) => {
                            handle_tools_call(roots, self.allow_any_path, req_id, &req_params)
                        }
                        Err(err) => json_result(req_id, tool_error(err)),
                    };
                    responses.push(resp);
                }
                return responses;
            }
            if msg.get("result").is_some() || msg.get("error").is_some() {
                return Vec::new();
            }
            let Some(id) = msg.get("id").cloned() else {
                return Vec::new();
            };
            return vec![json_error(id, -32600, "Invalid Request: missing method")];
        }

        let method = method.unwrap_or_default();
        let params = msg.get("params").unwrap_or(&Value::Null);

        // Notifications have no `id` and never receive a JSON-RPC response,
        // though in dynamic mode we trigger a server->client `roots/list` request.
        let Some(id) = msg.get("id").cloned() else {
            if !self.pinned
                && self.client_supports_roots
                && matches!(
                    method,
                    "notifications/initialized" | "notifications/roots/list_changed"
                )
            {
                return vec![self.make_roots_list_request()];
            }
            return Vec::new();
        };

        match method {
            "initialize" => {
                if !self.pinned {
                    self.client_supports_roots = params
                        .get("capabilities")
                        .and_then(|c| c.get("roots"))
                        .is_some_and(Value::is_object);
                }
                let protocol_version = params
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or(DEFAULT_PROTOCOL_VERSION);
                vec![json_result(
                    id,
                    json!({
                        "protocolVersion": protocol_version,
                        "capabilities": {
                            "tools": {}
                        },
                        "serverInfo": {
                            "name": "dripgrep",
                            "version": env!("CARGO_PKG_VERSION"),
                        },
                        "instructions": mcp_instructions(
                            self.allow_any_path,
                            self.pinned.then_some(self.fallback_roots.as_slice()),
                        ),
                    }),
                )]
            }
            "ping" => vec![json_result(id, json!({}))],
            "tools/list" => vec![json_result(
                id,
                json!({ "tools": tool_definitions(self.allow_any_path) }),
            )],
            "tools/call" => {
                if self.pending_roots_id.is_some() {
                    self.deferred_tool_calls.push((id, params.clone()));
                    return Vec::new();
                }
                let resp = match self.effective_roots() {
                    Ok(roots) => handle_tools_call(roots, self.allow_any_path, id, params),
                    Err(err) => json_result(id, tool_error(err)),
                };
                vec![resp]
            }
            _ => vec![json_error(
                id,
                -32601,
                format!("Method not found: {method}"),
            )],
        }
    }
}

fn parse_roots_list_response(msg: &Value) -> Result<Vec<PathBuf>, String> {
    if let Some(err) = msg.get("error") {
        let detail = err
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| err.to_string());
        return Err(format!("client roots/list failed: {detail}"));
    }

    let entries = msg
        .get("result")
        .and_then(|r| r.get("roots"))
        .and_then(Value::as_array)
        .ok_or_else(|| "invalid roots/list response: missing result.roots array".to_owned())?;

    if entries.is_empty() {
        return Err(
            "No workspace roots are attached to this MCP session. Open a folder or attach a workspace to the session."
                .to_owned(),
        );
    }

    let mut out = Vec::new();
    let mut first_error: Option<String> = None;

    for entry in entries {
        let Some(uri) = entry.get("uri").and_then(Value::as_str) else {
            if first_error.is_none() {
                first_error = Some("invalid MCP root entry: missing uri string".to_owned());
            }
            continue;
        };
        let path = match file_uri_to_path(uri) {
            Ok(p) => p,
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
                continue;
            }
        };
        match canonicalize_root_dir(&path) {
            Ok(canon) => {
                if !out.contains(&canon) {
                    out.push(canon);
                }
            }
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err.to_string());
                }
            }
        }
    }

    if out.is_empty() {
        return Err(first_error.unwrap_or_else(|| {
            "No accessible local workspace roots were returned by the MCP client.".to_owned()
        }));
    }

    Ok(out)
}

fn file_uri_to_path(uri: &str) -> Result<PathBuf, String> {
    file_uri_to_path_for(uri, cfg!(windows))
}

fn file_uri_to_path_for(uri: &str, is_windows: bool) -> Result<PathBuf, String> {
    let rest = uri
        .strip_prefix("file://")
        .ok_or_else(|| format!("unsupported MCP root URI '{uri}': expected file:// URI"))?;

    let (authority, raw_path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let decoded_path = percent_decode_utf8(raw_path)
        .ok_or_else(|| format!("invalid percent-encoding in MCP root URI '{uri}'"))?;

    let is_local_authority = authority.is_empty() || authority.eq_ignore_ascii_case("localhost");

    if is_windows {
        if !is_local_authority {
            let decoded_host = percent_decode_utf8(authority)
                .ok_or_else(|| format!("invalid host encoding in MCP root URI '{uri}'"))?;
            let unc_tail = decoded_path.replace('/', "\\");
            return Ok(PathBuf::from(format!("\\\\{decoded_host}{unc_tail}")));
        }
        // Windows drive-letter URIs: file:///C:/path or file:///c%3A/path
        let bytes = decoded_path.as_bytes();
        if bytes.len() >= 3
            && bytes[0] == b'/'
            && bytes[1].is_ascii_alphabetic()
            && bytes[2] == b':'
        {
            return Ok(PathBuf::from(decoded_path[1..].replace('/', "\\")));
        }
        Ok(PathBuf::from(decoded_path.replace('/', "\\")))
    } else {
        if !is_local_authority {
            return Err(format!(
                "unsupported non-local file URI '{uri}' on this platform"
            ));
        }
        if decoded_path.is_empty() {
            return Err(format!("invalid MCP root URI '{uri}': empty path"));
        }
        Ok(PathBuf::from(decoded_path))
    }
}

fn percent_decode_utf8(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = hex_digit(bytes[i + 1])?;
            let lo = hex_digit(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn hex_digit(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn write_json_line<W: Write>(writer: &mut W, value: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, value).map_err(io::Error::other)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

pub(super) fn json_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

pub(super) fn json_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        },
    })
}

pub(super) fn tool_error(message: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": message.into() }],
        "isError": true,
    })
}

enum PathResolveError {
    OutsideRoot,
    NotFound(io::Error),
}

fn lexically_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(out.components().next_back(), Some(Component::Normal(_))) {
                    out.pop();
                } else if !out.has_root() {
                    out.push(comp.as_os_str());
                }
            }
            Component::Normal(n) => out.push(n),
        }
    }
    out
}

pub(super) fn build_root_labels(roots: &[PathBuf]) -> Vec<String> {
    if roots.len() <= 1 {
        return roots
            .iter()
            .map(|r| {
                r.file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| r.to_string_lossy().into_owned())
            })
            .collect();
    }

    let mut base_counts: HashMap<String, usize> = HashMap::new();
    let bases: Vec<String> = roots
        .iter()
        .map(|r| {
            let b = r
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| r.to_string_lossy().into_owned());
            *base_counts.entry(b.clone()).or_insert(0) += 1;
            b
        })
        .collect();

    let mut labels: Vec<String> = roots
        .iter()
        .zip(bases.iter())
        .map(|(r, base)| {
            if base_counts.get(base).copied().unwrap_or(0) > 1
                && let Some(parent_name) = r.parent().and_then(|p| p.file_name())
            {
                format!("{}/{}", parent_name.to_string_lossy(), base)
            } else {
                base.clone()
            }
        })
        .collect();

    let mut label_counts: HashMap<String, usize> = HashMap::new();
    for label in &labels {
        *label_counts.entry(label.clone()).or_insert(0) += 1;
    }
    let mut seen: HashMap<String, usize> = HashMap::new();
    for label in &mut labels {
        if label_counts.get(label.as_str()).copied().unwrap_or(0) > 1 {
            let idx = seen.entry(label.clone()).or_insert(0);
            *idx += 1;
            *label = format!("{label}#{idx}");
        }
    }
    labels
}

fn resolve_against_root(
    roots: &[PathBuf],
    root: &Path,
    rel: &Path,
    allow_any_path: bool,
) -> Result<PathBuf, PathResolveError> {
    let joined = root.join(rel);
    if !allow_any_path {
        let lex = lexically_normalize(&joined);
        if !roots.iter().any(|r| lex.starts_with(r)) {
            return Err(PathResolveError::OutsideRoot);
        }
    }
    let canon = std::fs::canonicalize(&joined).map_err(PathResolveError::NotFound)?;
    if allow_any_path || roots.iter().any(|r| canon.starts_with(r)) {
        return Ok(canon);
    }
    Err(PathResolveError::OutsideRoot)
}

fn resolve_single_real_path(
    roots: &[PathBuf],
    allow_any_path: bool,
    raw: &str,
) -> Result<PathBuf, PathResolveError> {
    let path = Path::new(raw);
    if path.is_absolute() {
        if !allow_any_path {
            let lex = lexically_normalize(path);
            if !roots.iter().any(|r| lex.starts_with(r)) {
                return Err(PathResolveError::OutsideRoot);
            }
        }
        let canon = std::fs::canonicalize(path).map_err(PathResolveError::NotFound)?;
        if allow_any_path || roots.iter().any(|r| canon.starts_with(r)) {
            return Ok(canon);
        }
        return Err(PathResolveError::OutsideRoot);
    }

    if roots.len() > 1 {
        let labels = build_root_labels(roots);
        let norm_raw = raw.replace('\\', "/");
        // Check longest labels first so `<parent>/<name>` beats `<name>` if both exist.
        let mut order: Vec<usize> = (0..roots.len()).collect();
        order.sort_by_key(|&i| std::cmp::Reverse(labels[i].len()));
        for idx in order {
            let label = &labels[idx];
            if norm_raw == *label {
                return resolve_against_root(roots, &roots[idx], Path::new("."), allow_any_path);
            }
            if let Some(rest) = norm_raw
                .strip_prefix(label.as_str())
                .and_then(|s| s.strip_prefix('/'))
            {
                return resolve_against_root(roots, &roots[idx], Path::new(rest), allow_any_path);
            }
        }
    }

    let mut last_err = None;
    let mut saw_outside = false;
    for root in roots {
        match resolve_against_root(roots, root, path, allow_any_path) {
            Ok(canon) => return Ok(canon),
            Err(PathResolveError::OutsideRoot) => saw_outside = true,
            Err(PathResolveError::NotFound(err)) => last_err = Some(err),
        }
    }
    if saw_outside && last_err.is_none() {
        return Err(PathResolveError::OutsideRoot);
    }
    Err(PathResolveError::NotFound(last_err.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "path not found")
    })))
}

pub(super) fn resolve_confined_paths(
    roots: &[PathBuf],
    allow_any_path: bool,
    raw_paths: &[String],
) -> Result<Vec<PathBuf>, String> {
    if raw_paths.is_empty() {
        return Ok(roots.to_vec());
    }
    let mut resolved = Vec::with_capacity(raw_paths.len());
    for raw in raw_paths {
        if raw.contains('\0') {
            return Err("paths entries must not contain NUL bytes".to_owned());
        }
        if raw.trim().is_empty() {
            return Err("paths entries must not be empty".to_owned());
        }
        match resolve_single_real_path(roots, allow_any_path, raw) {
            Ok(canon) => {
                resolved.push(canon);
                continue;
            }
            Err(PathResolveError::OutsideRoot) => {
                return Err(format!(
                    "path '{raw}' is outside allowed MCP workspace root(s)"
                ));
            }
            Err(PathResolveError::NotFound(orig_err)) => {
                if !raw.contains("!/") {
                    return Err(format!("path '{raw}' could not be resolved: {orig_err}"));
                }
                let mut matched_virtual = false;
                let split_indices: Vec<usize> =
                    raw.match_indices("!/").map(|(idx, _)| idx).collect();
                for idx in split_indices.into_iter().rev() {
                    let outer_raw = &raw[..idx];
                    let rest = &raw[idx + 2..];
                    match resolve_single_real_path(roots, allow_any_path, outer_raw) {
                        Err(PathResolveError::OutsideRoot) => {
                            return Err(format!(
                                "path '{raw}' is outside allowed MCP workspace root(s)"
                            ));
                        }
                        Err(PathResolveError::NotFound(_)) => continue,
                        Ok(canon_outer) => {
                            if !canon_outer.is_file() {
                                continue;
                            }
                            if ArchiveKind::from_path(&canon_outer).is_none() {
                                return Err(format!(
                                    "path '{raw}' could not be resolved: '{}' is not a supported archive file",
                                    outer_raw
                                ));
                            }
                            let mut norm_segments = Vec::new();
                            for seg in rest.split("!/") {
                                match normalize_archive_member(seg) {
                                    Some(norm) => norm_segments.push(norm),
                                    None => {
                                        return Err(format!(
                                            "invalid archive member path in '{raw}' (empty segment or '..' traversal is not allowed)"
                                        ));
                                    }
                                }
                            }
                            if norm_segments.is_empty() {
                                return Err(format!(
                                    "invalid archive member path in '{raw}' (empty segment or '..' traversal is not allowed)"
                                ));
                            }
                            resolved.push(PathBuf::from(format!(
                                "{}!/{}",
                                canon_outer.display(),
                                norm_segments.join("!/")
                            )));
                            matched_virtual = true;
                            break;
                        }
                    }
                }
                if !matched_virtual {
                    return Err(format!("path '{raw}' could not be resolved: {orig_err}"));
                }
            }
        }
    }
    Ok(resolved)
}

pub(super) fn relativize_path(roots: &[PathBuf], path: &Path) -> PathBuf {
    let labels = if roots.len() > 1 {
        Some(build_root_labels(roots))
    } else {
        None
    };
    for (idx, root) in roots.iter().enumerate() {
        if let Ok(rel) = path.strip_prefix(root) {
            if let Some(ref labels) = labels {
                let label = &labels[idx];
                if rel.as_os_str().is_empty() {
                    return PathBuf::from(label);
                }
                let rel_norm = rel.to_string_lossy().replace('\\', "/");
                return PathBuf::from(format!("{label}/{rel_norm}"));
            }
            if rel.as_os_str().is_empty() {
                return path
                    .file_name()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| path.to_path_buf());
            }
            return rel.to_path_buf();
        }
    }
    path.to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::file_uri_to_path_for;
    use std::path::PathBuf;

    #[test]
    fn file_uri_posix_and_percent_decoding() {
        assert_eq!(
            file_uri_to_path_for("file:///home/user/my%20data", false).unwrap(),
            PathBuf::from("/home/user/my data")
        );
        assert_eq!(
            file_uri_to_path_for("file://localhost/tmp/demo", false).unwrap(),
            PathBuf::from("/tmp/demo")
        );
    }

    #[test]
    fn file_uri_windows_drive_and_unc() {
        assert_eq!(
            file_uri_to_path_for("file:///C:/Users/me/my%20data", true).unwrap(),
            PathBuf::from(r"C:\Users\me\my data")
        );
        assert_eq!(
            file_uri_to_path_for("file:///c%3A/Users/me/data", true).unwrap(),
            PathBuf::from(r"c:\Users\me\data")
        );
        assert_eq!(
            file_uri_to_path_for("file://localhost/D:/work", true).unwrap(),
            PathBuf::from(r"D:\work")
        );
        assert_eq!(
            file_uri_to_path_for(
                "file://wsl.localhost/Ubuntu-26.04/home/jonas/demo%20data",
                true
            )
            .unwrap(),
            PathBuf::from(r"\\wsl.localhost\Ubuntu-26.04\home\jonas\demo data")
        );
    }

    #[test]
    fn file_uri_rejects_invalid_or_non_file_uris() {
        assert!(file_uri_to_path_for("https://example.com/data", false).is_err());
        assert!(file_uri_to_path_for("file://otherhost/share/data", false).is_err());
        assert!(file_uri_to_path_for("file:///bad%ZZencoding", false).is_err());
        assert!(file_uri_to_path_for("file://", false).is_err());
    }
}
