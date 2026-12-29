//! Data model for supported formats, match coordinates, and streaming search events.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::Serialize;

/// Resource weight class used by the scheduler to bound concurrency for heavy engines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EngineClass {
    /// Pure-Rust / low-memory stateless readers (Parquet, Arrow IPC, CSV, JSONL, SQLite).
    Lightweight,
    /// Embedded analytical or C/C++ engines with significant memory or internal thread pools (e.g. DuckDB, HDF5).
    Heavy,
}

/// Supported structured data file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Parquet,
    ArrowIpc,
    Csv,
    Tsv,
    Jsonl,
    Json,
    Sqlite,
    Xlsx,
    #[serde(rename = "duckdb")]
    DuckDb,
    Hdf5,
}

/// Machine- and human-readable metadata describing a supported file format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FormatSpec {
    pub id: &'static str,
    pub label: &'static str,
    pub aliases: &'static [&'static str],
    pub extensions: &'static [&'static str],
    pub has_plain_text: bool,
    pub default_enabled: bool,
}

/// Canonical registry of all formats supported by this build of `dripgrep`.
pub const FORMAT_SPECS: &[FormatSpec] = &[
    FormatSpec {
        id: "parquet",
        label: "Parquet",
        aliases: &["pq"],
        extensions: &[".parquet", ".geoparquet"],
        has_plain_text: false,
        default_enabled: true,
    },
    FormatSpec {
        id: "arrow_ipc",
        label: "Arrow / IPC",
        aliases: &["arrow", "feather", "ipc"],
        extensions: &[".arrow", ".arrows", ".ipc", ".feather"],
        has_plain_text: false,
        default_enabled: true,
    },
    FormatSpec {
        id: "csv",
        label: "CSV",
        aliases: &[],
        extensions: &[".csv", ".csv.gz", ".csv.zst"],
        has_plain_text: true,
        default_enabled: true,
    },
    FormatSpec {
        id: "tsv",
        label: "TSV",
        aliases: &[],
        extensions: &[".tsv", ".tsv.gz", ".tsv.zst"],
        has_plain_text: true,
        default_enabled: true,
    },
    FormatSpec {
        id: "jsonl",
        label: "JSONL",
        aliases: &["ndjson"],
        extensions: &[
            ".jsonl",
            ".ndjson",
            ".jsonl.gz",
            ".ndjson.gz",
            ".jsonl.zst",
            ".ndjson.zst",
        ],
        has_plain_text: true,
        default_enabled: true,
    },
    FormatSpec {
        id: "json",
        label: "JSON",
        aliases: &[],
        extensions: &[".json", ".json.gz", ".json.zst"],
        has_plain_text: true,
        default_enabled: false,
    },
    FormatSpec {
        id: "sqlite",
        label: "SQLite",
        aliases: &["sqlite3", "db"],
        extensions: &[".sqlite", ".sqlite3", ".db"],
        has_plain_text: false,
        default_enabled: true,
    },
    FormatSpec {
        id: "xlsx",
        label: "Excel",
        aliases: &["excel"],
        extensions: &[".xlsx"],
        has_plain_text: false,
        default_enabled: true,
    },
    #[cfg(feature = "duckdb")]
    FormatSpec {
        id: "duckdb",
        label: "DuckDB",
        aliases: &["ddb"],
        extensions: &[".duckdb", ".ddb", ".db"],
        has_plain_text: false,
        default_enabled: true,
    },
    FormatSpec {
        id: "hdf5",
        label: "HDF5",
        aliases: &["h5", "h5ad", "h5mu", "loom", "nc", "netcdf"],
        extensions: &[".h5", ".hdf5", ".h5ad", ".h5mu", ".loom", ".nc"],
        has_plain_text: false,
        default_enabled: true,
    },
];

const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";

/// Curated unambiguous tabular/analytical/scientific data extensions that `dripgrep`
/// does not currently parse, tracked separately from unrelated code/config files.
pub const UNSUPPORTED_DATA_EXTENSIONS: &[&str] = &[
    ".xls",
    ".xlsb",
    ".ods",
    ".orc",
    ".avro",
    ".vortex",
    ".rds",
    ".rdata",
    ".sav",
    ".dta",
    ".sas7bdat",
    ".mat",
];

/// Return the matching unsupported data extension (lowercase, with leading dot) if `path`
/// names a recognized tabular/scientific format not supported by this build of `dripgrep`.
pub fn unsupported_data_extension(path: &Path) -> Option<&'static str> {
    let name = path.file_name()?.to_str()?.to_ascii_lowercase();
    if let Some(&ext) = UNSUPPORTED_DATA_EXTENSIONS
        .iter()
        .find(|&&ext| name.ends_with(ext))
    {
        return Some(ext);
    }
    #[cfg(not(feature = "duckdb"))]
    {
        if name.ends_with(".duckdb") {
            return Some(".duckdb");
        }
        if name.ends_with(".ddb") {
            return Some(".ddb");
        }
    }
    None
}

/// Structured result of probing a filesystem path for a supported format.
pub(crate) enum PathFormatProbe {
    Format(Format),
    NetCdf3,
    UnrecognizedDb,
    IoError(std::io::Error),
    Unknown,
}

/// Probe `path` by extension and (for `.db` / `.nc`) header magic without swallowing I/O errors.
pub(crate) fn probe_path_format(path: &Path) -> PathFormatProbe {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return PathFormatProbe::Unknown;
    };
    let lower = name.to_ascii_lowercase();

    if lower.ends_with(".db") {
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(err) => return PathFormatProbe::IoError(err),
        };
        let mut header = [0u8; 16];
        let mut read = 0usize;
        while read < header.len() {
            match file.read(&mut header[read..]) {
                Ok(0) => break,
                Ok(n) => read += n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return PathFormatProbe::IoError(err),
            }
        }
        if let Some(fmt) = format_from_db_magic(&header[..read]) {
            return PathFormatProbe::Format(fmt);
        }
        return PathFormatProbe::UnrecognizedDb;
    }

    if lower.ends_with(".nc") {
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(err) => return PathFormatProbe::IoError(err),
        };
        let mut header = [0u8; 8];
        let mut read = 0usize;
        while read < header.len() {
            match file.read(&mut header[read..]) {
                Ok(0) => break,
                Ok(n) => read += n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return PathFormatProbe::IoError(err),
            }
        }
        drop(file);
        if has_hdf5_magic(path) {
            return PathFormatProbe::Format(Format::Hdf5);
        }
        if read >= 4 && (&header[..4] == b"CDF\x01" || &header[..4] == b"CDF\x02") {
            return PathFormatProbe::NetCdf3;
        }
        return PathFormatProbe::Unknown;
    }

    match Format::from_member_name(&lower) {
        Some(fmt) => PathFormatProbe::Format(fmt),
        None => PathFormatProbe::Unknown,
    }
}

/// Return `true` when `path` starts with SQLite's 16-byte file header magic.
pub fn has_sqlite_magic(path: &Path) -> bool {
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let mut header = [0u8; 16];
    file.read_exact(&mut header).is_ok() && &header == SQLITE_MAGIC
}

/// Return `true` when `path` contains DuckDB's 4-byte `"DUCK"` header magic at offset 8.
pub fn has_duckdb_magic(path: &Path) -> bool {
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let mut header = [0u8; 12];
    file.read_exact(&mut header).is_ok() && &header[8..12] == b"DUCK"
}

/// Return `true` when `path` begins with HDF5's 8-byte signature (at offset 0 or a userblock boundary).
pub fn has_hdf5_magic(path: &Path) -> bool {
    hdf5_pure::is_hdf5(path).unwrap_or(false)
}

/// Return `true` if `path` ends with a `.gz` extension (case-insensitive).
pub fn is_gzip_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("gz"))
}

/// Return `true` if `path` ends with a `.zst` extension (case-insensitive).
pub fn is_zstd_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zst"))
}

/// Supported archive and container file types for systematic archive traversal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArchiveKind {
    Tar,
    Zip,
    MzPeak,
    TacoZip,
    TarGz,
    TarZst,
    TarBz2,
    TarXz,
    SevenZ,
}

impl ArchiveKind {
    /// Archive extensions traversed by default without `-z`.
    pub const DEFAULT_EXTENSIONS: &'static [&'static str] = &[".tar", ".zip", ".mzpeak", ".tacozip"];

    /// Compressed archive extensions requiring `-z` / `search_zip: true` during directory walks.
    pub const COMPRESSED_EXTENSIONS: &'static [&'static str] = &[
        ".tar.gz",
        ".tgz",
        ".tar.zst",
        ".tzst",
        ".tar.bz2",
        ".tbz2",
        ".tbz",
        ".tar.xz",
        ".txz",
        ".7z",
    ];

    /// Infer an archive container kind from a filename or member path (case-insensitive).
    ///
    /// Non-data ZIP disguises (`.jar`, `.whl`, `.vsix`, `.docx`, `.pptx`, `.apk`, `.epub`, `.xlsx`)
    /// are excluded and return `None`.
    pub fn from_name(name: &str) -> Option<Self> {
        let lower = Path::new(name)
            .file_name()?
            .to_str()?
            .to_ascii_lowercase();
        if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
            Some(Self::TarGz)
        } else if lower.ends_with(".tar.zst") || lower.ends_with(".tzst") {
            Some(Self::TarZst)
        } else if lower.ends_with(".tar.bz2") || lower.ends_with(".tbz2") || lower.ends_with(".tbz") {
            Some(Self::TarBz2)
        } else if lower.ends_with(".tar.xz") || lower.ends_with(".txz") {
            Some(Self::TarXz)
        } else if lower.ends_with(".7z") {
            Some(Self::SevenZ)
        } else if lower.ends_with(".tar") {
            Some(Self::Tar)
        } else if lower.ends_with(".zip") {
            Some(Self::Zip)
        } else if lower.ends_with(".mzpeak") {
            Some(Self::MzPeak)
        } else if lower.ends_with(".tacozip") {
            Some(Self::TacoZip)
        } else {
            None
        }
    }

    /// Infer an archive container kind from a filesystem path.
    pub fn from_path(path: &Path) -> Option<Self> {
        let name = path.file_name()?.to_str()?;
        Self::from_name(name)
    }

    /// Return `true` when the entire archive stream itself is compressed (requiring `-z` in walks).
    pub fn is_compressed_container(self) -> bool {
        matches!(
            self,
            Self::TarGz | Self::TarZst | Self::TarBz2 | Self::TarXz | Self::SevenZ
        )
    }
}

/// Sniff a `.db` header buffer for SQLite or DuckDB magic bytes.
pub fn format_from_db_magic(header: &[u8]) -> Option<Format> {
    if header.len() >= SQLITE_MAGIC.len() && &header[..SQLITE_MAGIC.len()] == SQLITE_MAGIC {
        Some(Format::Sqlite)
    } else {
        #[cfg(feature = "duckdb")]
        if header.len() >= 12 && &header[8..12] == b"DUCK" {
            return Some(Format::DuckDb);
        }
        None
    }
}

impl Format {
    /// Return the canonical machine-readable format identifier (`parquet`, `arrow_ipc`, `duckdb`, ...).
    pub fn id(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::ArrowIpc => "arrow_ipc",
            Self::Csv => "csv",
            Self::Tsv => "tsv",
            Self::Jsonl => "jsonl",
            Self::Json => "json",
            Self::Sqlite => "sqlite",
            Self::Xlsx => "xlsx",
            Self::DuckDb => "duckdb",
            Self::Hdf5 => "hdf5",
        }
    }

    /// Return metadata specs for all formats supported by `dripgrep`.
    pub fn all_specs() -> &'static [FormatSpec] {
        FORMAT_SPECS
    }

    /// Return `true` when this format is searched by default without `-t <type>`.
    pub fn default_enabled(self) -> bool {
        !matches!(self, Self::Json)
    }

    /// Return `true` if this format is a plain-text serialized format (`csv`, `tsv`, `jsonl`, `json`)
    /// skipped by `--no-text` (including compressed streams and archived copies).
    pub fn is_text_format(self) -> bool {
        matches!(self, Self::Csv | Self::Tsv | Self::Jsonl | Self::Json)
    }

    /// Parse a CLI format type ID or alias (case-insensitive).
    pub fn parse_type_name(name: &str) -> Option<Self> {
        let lower = name.trim().to_ascii_lowercase();
        match lower.as_str() {
            "parquet" | "pq" => Some(Self::Parquet),
            "arrow_ipc" | "arrow" | "feather" | "ipc" => Some(Self::ArrowIpc),
            "csv" => Some(Self::Csv),
            "tsv" => Some(Self::Tsv),
            "jsonl" | "ndjson" => Some(Self::Jsonl),
            "json" => Some(Self::Json),
            "sqlite" | "sqlite3" | "db" => Some(Self::Sqlite),
            "xlsx" | "excel" => Some(Self::Xlsx),
            "duckdb" | "ddb" => Some(Self::DuckDb),
            "hdf5" | "h5" | "h5ad" | "h5mu" | "loom" | "nc" | "netcdf" => Some(Self::Hdf5),
            _ => None,
        }
    }

    /// Infer a supported format from a member or file name (case-insensitive),
    /// excluding ambiguous `.db` files (which require header sniffing via
    /// [`Format::from_member_name_with_magic`] or [`Format::from_path`]).
    pub fn from_member_name(name: &str) -> Option<Self> {
        let base = Path::new(name).file_name()?.to_str()?.to_ascii_lowercase();
        if let Some(stem) = base
            .strip_suffix(".gz")
            .or_else(|| base.strip_suffix(".zst"))
        {
            let ext = stem.rsplit('.').next()?;
            if stem == ext {
                return None;
            }
            return match ext {
                "csv" => Some(Self::Csv),
                "tsv" => Some(Self::Tsv),
                "jsonl" | "ndjson" => Some(Self::Jsonl),
                "json" => Some(Self::Json),
                _ => None,
            };
        }

        let ext = base.rsplit('.').next()?;
        if base == ext {
            return None;
        }
        match ext {
            "parquet" | "geoparquet" => Some(Self::Parquet),
            "arrow" | "arrows" | "ipc" | "feather" => Some(Self::ArrowIpc),
            "csv" => Some(Self::Csv),
            "tsv" => Some(Self::Tsv),
            "jsonl" | "ndjson" => Some(Self::Jsonl),
            "json" => Some(Self::Json),
            "sqlite" | "sqlite3" => Some(Self::Sqlite),
            "xlsx" => Some(Self::Xlsx),
            "h5" | "hdf5" | "h5ad" | "h5mu" | "loom" | "nc" => Some(Self::Hdf5),
            #[cfg(feature = "duckdb")]
            "duckdb" | "ddb" => Some(Self::DuckDb),
            _ => None,
        }
    }

    /// Infer a supported format from an archive member name, using `header` magic bytes for `.db`.
    pub fn from_member_name_with_magic(name: &str, header: &[u8]) -> Option<Self> {
        let base = Path::new(name).file_name()?.to_str()?.to_ascii_lowercase();
        if base.ends_with(".db") {
            return format_from_db_magic(header);
        }
        Self::from_member_name(name)
    }

    /// Infer a supported format from a file path's extension (case-insensitive),
    /// including `.gz` / `.zst` compressed text streams (`.csv.gz`, `.csv.zst`, …),
    /// `.xlsx` workbooks, and magic-byte sniffed `.db` SQLite/DuckDB databases.
    pub fn from_path(path: &Path) -> Option<Self> {
        let name = path.file_name()?.to_str()?.to_ascii_lowercase();
        if name.ends_with(".db") {
            if has_sqlite_magic(path) {
                return Some(Self::Sqlite);
            }
            #[cfg(feature = "duckdb")]
            if has_duckdb_magic(path) {
                return Some(Self::DuckDb);
            }
            return None;
        }
        if name.ends_with(".nc") {
            return has_hdf5_magic(path).then_some(Self::Hdf5);
        }
        Self::from_member_name(&name)
    }

    /// Return the scheduler resource class for this format.
    pub fn engine_class(self) -> EngineClass {
        match self {
            Self::Parquet
            | Self::ArrowIpc
            | Self::Csv
            | Self::Tsv
            | Self::Jsonl
            | Self::Json
            | Self::Sqlite
            | Self::Xlsx
            | Self::Hdf5 => EngineClass::Lightweight,
            Self::DuckDb => EngineClass::Heavy,
        }
    }
}

/// Byte offset span `[start, end)` within a matched string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MatchSpan {
    pub start: usize,
    pub end: usize,
}

/// Payload distinguishing schema, cell value, and metadata/header matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MatchKind {
    /// A match against a table, sheet, or dataset container name in the schema.
    Table {
        object_type: String,
        spans: Vec<MatchSpan>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rows: Option<u64>,
    },
    /// A match against a column name (or nested struct field name) in the file's schema.
    Schema {
        column: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        field_path: Option<String>,
        data_type: String,
        spans: Vec<MatchSpan>,
    },
    /// A match against a text cell value (top-level or nested).
    Value {
        row: u64,
        column: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        field_path: Option<String>,
        value: String,
        spans: Vec<MatchSpan>,
    },
    /// A match against file/container metadata or header entries (no row index).
    Metadata {
        key: String,
        value: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        key_spans: Vec<MatchSpan>,
        spans: Vec<MatchSpan>,
    },
}

/// Per-file scan and match statistics emitted in [`SearchEvent::End`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct FileStats {
    pub schema_matches: u64,
    pub value_matches: u64,
    #[serde(default)]
    pub metadata_matches: u64,
    pub rows_scanned: u64,
    pub columns_scanned: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_total: Option<u64>,
}

impl FileStats {
    /// Total matches emitted across schema, values, and metadata.
    pub fn total_matches(self) -> u64 {
        self.schema_matches + self.value_matches + self.metadata_matches
    }
}

/// Machine-readable category code attached to [`SearchEvent::Warning`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WarningCode {
    /// File or archive is encrypted and requires a password (or supplied passwords failed).
    Encrypted,
    /// Archive contained supported compressed data members skipped without `-z`.
    CompressedArchiveSkipped,
    /// Archive member exceeded `--max-archive-member-size`.
    MemberTooLarge,
    /// Nested archive exceeded `--max-archive-depth`.
    ArchiveDepthExceeded,
    /// Nested fields exceeded the default `--max-field-depth` safety cap.
    DepthTruncated,
    /// Database file is locked or busy (e.g., open writer lock on `.duckdb`/`.sqlite`).
    Locked,
    /// File or directory could not be read due to insufficient permissions.
    PermissionDenied,
    /// Explicitly targeted file has an unsupported format or unrecognized header.
    UnsupportedFormat,
    /// Explicitly targeted file or archive was excluded by active filter flags.
    ExcludedByFilter,
    /// File or archive is unreadable, truncated, or corrupt.
    Corrupt,
}

/// Format an event target path, appending normalized `archive_path` segments with `!/` when present.
pub fn format_event_path(path: &Path, archive_path: &[String]) -> String {
    if archive_path.is_empty() {
        path.display().to_string()
    } else {
        format!("{}!/{}", path.display(), archive_path.join("!/"))
    }
}

/// Streaming NDJSON search event emitted during a search.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SearchEvent {
    Begin {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        archive_path: Vec<String>,
        format: Format,
    },
    Match {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        archive_path: Vec<String>,
        table: Option<String>,
        #[serde(flatten)]
        kind: MatchKind,
    },
    Warning {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        archive_path: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<WarningCode>,
        message: String,
    },
    End {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        archive_path: Vec<String>,
        stats: FileStats,
    },
}

impl SearchEvent {
    /// Replace `archive_path` on this event regardless of variant.
    pub fn set_archive_path(&mut self, new_archive_path: Vec<String>) {
        match self {
            Self::Begin { archive_path, .. }
            | Self::Match { archive_path, .. }
            | Self::Warning { archive_path, .. }
            | Self::End { archive_path, .. } => {
                *archive_path = new_archive_path;
            }
        }
    }
}

/// Per-format scan and skip coverage collected during discovery and execution.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DiscoveryStats {
    pub scanned_by_format: BTreeMap<String, u64>,
    pub skipped_opt_in_json: u64,
    pub skipped_compressed_archives: u64,
    pub skipped_compressed_members: u64,
    pub skipped_by_filter: u64,
    pub skipped_unsupported: BTreeMap<String, u64>,
    #[serde(skip_serializing)]
    pub rows_scanned: u64,
    #[serde(skip_serializing)]
    pub files_without_text_columns: u64,
}

impl DiscoveryStats {
    /// Total files/archive members scanned across all formats.
    pub fn total_scanned(&self) -> u64 {
        self.scanned_by_format.values().copied().sum()
    }

    /// Record a scanned file or archive member of format `fmt`.
    pub fn record_scanned(&mut self, fmt: Format) {
        *self.scanned_by_format.entry(fmt.id().to_owned()).or_insert(0) += 1;
    }

    /// Record a skipped file with an unsupported data extension (e.g. `".xls"`).
    pub fn record_unsupported(&mut self, ext: &str) {
        *self.skipped_unsupported.entry(ext.to_owned()).or_insert(0) += 1;
    }

    /// Merge skip counters from `other` into `self`.
    pub fn merge_skips(&mut self, other: &DiscoveryStats) {
        self.skipped_opt_in_json += other.skipped_opt_in_json;
        self.skipped_compressed_archives += other.skipped_compressed_archives;
        self.skipped_compressed_members += other.skipped_compressed_members;
        self.skipped_by_filter += other.skipped_by_filter;
        for (ext, count) in &other.skipped_unsupported {
            *self.skipped_unsupported.entry(ext.clone()).or_insert(0) += count;
        }
    }

    /// Return `true` when at least one file or member was skipped for any tracked reason.
    pub fn has_skips(&self) -> bool {
        self.skipped_opt_in_json > 0
            || self.skipped_compressed_archives > 0
            || self.skipped_compressed_members > 0
            || self.skipped_by_filter > 0
            || !self.skipped_unsupported.is_empty()
    }
}

/// Aggregate summary across all searched files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchSummary {
    pub files_searched: u64,
    pub total_matches: u64,
    pub warnings: u64,
    pub discovery: DiscoveryStats,
}
