//! Container slice (`ChunkReader`) and member-path normalization helpers.
//!
//! Enables zero-extraction random-access reads into uncompressed (`Stored`)
//! archive members (such as Parquet files inside `mzPeak`/ZIP containers).
//! Archive member paths map onto `SearchEvent.archive_path`, while intra-file
//! hierarchical dataset/group paths (such as HDF5/Zarr) map onto `Match.table`.

use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom, Take};
use std::path::Path;

use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};

use crate::error::DripError;

/// Bounded `[offset, offset + len)` byte window inside a backing file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub offset: u64,
    pub len: u64,
}

/// Bounded `Read` / [`ChunkReader`] view into an uncompressed member of a container file.
pub struct FileSlice {
    file: File,
    offset: u64,
    len: u64,
}

impl FileSlice {
    /// Open `path` and wrap `[range.offset, range.offset + range.len)` after bounds validation.
    pub fn open(path: &Path, range: ByteRange) -> Result<Self, DripError> {
        let file = File::open(path)?;
        Self::from_file(file, range)
    }

    /// Wrap an already-opened [`File`] at `[range.offset, range.offset + range.len)`.
    pub fn from_file(file: File, range: ByteRange) -> Result<Self, DripError> {
        let end = range.offset.checked_add(range.len).ok_or_else(|| {
            DripError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "container slice range overflows u64",
            ))
        })?;
        let file_len = file.metadata()?.len();
        if end > file_len {
            return Err(DripError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "container slice [{}..{}) exceeds file length {}",
                    range.offset, end, file_len
                ),
            )));
        }
        Ok(Self {
            file,
            offset: range.offset,
            len: range.len,
        })
    }

    /// Return the bounded byte range covered by this slice.
    pub fn range(&self) -> ByteRange {
        ByteRange {
            offset: self.offset,
            len: self.len,
        }
    }
}

/// Bounded `Read + Seek` view into `[offset, offset + len)` of a backing file.
pub struct FileSliceCursor {
    file: File,
    offset: u64,
    len: u64,
    pos: u64,
}

impl FileSliceCursor {
    /// Open `path` and wrap `[range.offset, range.offset + range.len)` as a `Read + Seek` cursor.
    pub fn open(path: &Path, range: ByteRange) -> Result<Self, DripError> {
        let file = File::open(path)?;
        Self::from_file(file, range)
    }

    /// Wrap an already-opened [`File`] at `[range.offset, range.offset + range.len)`.
    pub fn from_file(file: File, range: ByteRange) -> Result<Self, DripError> {
        let end = range.offset.checked_add(range.len).ok_or_else(|| {
            DripError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "container slice range overflows u64",
            ))
        })?;
        let file_len = file.metadata()?.len();
        if end > file_len {
            return Err(DripError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "container slice [{}..{}) exceeds file length {}",
                    range.offset, end, file_len
                ),
            )));
        }
        Ok(Self {
            file,
            offset: range.offset,
            len: range.len,
            pos: 0,
        })
    }

    /// Try to clone the underlying file handle for independent reading at position `0`.
    pub fn try_clone_reset(&self) -> Result<Self, DripError> {
        Ok(Self {
            file: self.file.try_clone()?,
            offset: self.offset,
            len: self.len,
            pos: 0,
        })
    }
}

impl Read for FileSliceCursor {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let remaining = self.len.saturating_sub(self.pos);
        if remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        self.file.seek(SeekFrom::Start(self.offset + self.pos))?;
        let to_read = buf
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        let n = (&self.file).take(remaining).read(&mut buf[..to_read])?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for FileSliceCursor {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target: i128 = match pos {
            SeekFrom::Start(off) => i128::from(off),
            SeekFrom::Current(delta) => i128::from(self.pos) + i128::from(delta),
            SeekFrom::End(delta) => i128::from(self.len) + i128::from(delta),
        };
        if target < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid seek to a negative position",
            ));
        }
        let next = u64::try_from(target).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "seek position overflows u64")
        })?;
        self.pos = next;
        Ok(self.pos)
    }
}

impl Length for FileSlice {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for FileSlice {
    type T = Take<BufReader<File>>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if start > self.len {
            return Err(ParquetError::EOF(format!(
                "slice read start {start} exceeds slice length {}",
                self.len
            )));
        }
        let abs_start = self
            .offset
            .checked_add(start)
            .ok_or_else(|| ParquetError::General("container slice offset overflow".to_owned()))?;
        let mut reader = self.file.try_clone()?;
        reader.seek(SeekFrom::Start(abs_start))?;
        Ok(BufReader::new(reader).take(self.len - start))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let req_len = u64::try_from(length)
            .map_err(|_| ParquetError::General("slice length exceeds u64".to_owned()))?;
        let end = start
            .checked_add(req_len)
            .ok_or_else(|| ParquetError::EOF("slice byte range overflows u64".to_owned()))?;
        if end > self.len {
            return Err(ParquetError::EOF(format!(
                "Expected range [{start}..{end}) within slice length {}",
                self.len
            )));
        }
        let abs_start = self
            .offset
            .checked_add(start)
            .ok_or_else(|| ParquetError::General("container slice offset overflow".to_owned()))?;

        let mut buffer = Vec::with_capacity(length);
        let mut reader = self.file.try_clone()?;
        reader.seek(SeekFrom::Start(abs_start))?;
        let read = reader.take(req_len).read_to_end(&mut buffer)?;
        if read != length {
            return Err(ParquetError::EOF(format!(
                "Expected to read {length} bytes, read only {read}"
            )));
        }
        Ok(Bytes::from(buffer))
    }
}

/// Normalize a container member/group path to `SPEC.md` §5 POSIX conventions.
///
/// Replaces `\` with `/`, strips leading/trailing `/` and `.` segments, and
/// returns `None` if empty or if any `..` traversal segment is present.
pub fn normalize_container_table(raw: &str) -> Option<String> {
    if raw.contains('\0') {
        return None;
    }
    let slash_norm = raw.replace('\\', "/");
    let mut parts = Vec::new();
    for seg in slash_norm.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return None;
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

/// Normalize an archive member path for `SearchEvent.archive_path`.
///
/// Applies the same POSIX `/` normalization and `..` traversal rejection as
/// [`normalize_container_table`].
pub fn normalize_archive_member(raw: &str) -> Option<String> {
    normalize_container_table(raw)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::NamedTempFile;

    use super::*;

    #[test]
    fn normalizes_container_table_paths() {
        assert_eq!(normalize_container_table("/obs/"), Some("obs".to_owned()));
        assert_eq!(
            normalize_container_table(r"mod\rna\obs"),
            Some("mod/rna/obs".to_owned())
        );
        assert_eq!(
            normalize_container_table("a//b/./c/"),
            Some("a/b/c".to_owned())
        );
        assert_eq!(normalize_container_table(""), None);
        assert_eq!(normalize_container_table("/"), None);
        assert_eq!(normalize_container_table("./"), None);
        assert_eq!(normalize_container_table("../escape"), None);
        assert_eq!(normalize_container_table("a/../b"), None);
    }

    #[test]
    fn file_slice_reads_bounded_range_without_bleed() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"GARBAGE_HEAD__PAYLOAD_DATA__GARBAGE_TAIL")
            .unwrap();
        tmp.flush().unwrap();

        let range = ByteRange {
            offset: 14,
            len: 12,
        };
        let slice = FileSlice::open(tmp.path(), range).unwrap();
        assert_eq!(slice.range(), range);
        assert_eq!(slice.len(), 12);

        let full = slice.get_bytes(0, 12).unwrap();
        assert_eq!(&full[..], b"PAYLOAD_DATA");

        let sub = slice.get_bytes(8, 4).unwrap();
        assert_eq!(&sub[..], b"DATA");

        let mut read_buf = String::new();
        slice
            .get_read(0)
            .unwrap()
            .read_to_string(&mut read_buf)
            .unwrap();
        assert_eq!(read_buf, "PAYLOAD_DATA");

        let mut tail_buf = String::new();
        slice
            .get_read(8)
            .unwrap()
            .read_to_string(&mut tail_buf)
            .unwrap();
        assert_eq!(tail_buf, "DATA");
    }

    #[test]
    fn file_slice_rejects_out_of_bounds_and_overflow() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"0123456789").unwrap();
        tmp.flush().unwrap();

        assert!(FileSlice::open(tmp.path(), ByteRange { offset: 6, len: 5 }).is_err());
        assert!(
            FileSlice::open(
                tmp.path(),
                ByteRange {
                    offset: u64::MAX,
                    len: 1
                }
            )
            .is_err()
        );

        let slice = FileSlice::open(tmp.path(), ByteRange { offset: 2, len: 5 }).unwrap();
        assert!(slice.get_bytes(0, 6).is_err());
        assert!(slice.get_bytes(4, 2).is_err());
        assert!(slice.get_read(6).is_err());
    }

    #[test]
    fn file_slice_cursor_seeks_and_clamps_strictly() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"HEAD__0123456789__TAIL").unwrap();
        tmp.flush().unwrap();

        let mut cursor =
            FileSliceCursor::open(tmp.path(), ByteRange { offset: 6, len: 10 }).unwrap();
        let mut buf = [0u8; 4];
        cursor.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"0123");

        assert_eq!(cursor.seek(SeekFrom::End(-3)).unwrap(), 7);
        let mut tail = String::new();
        cursor.read_to_string(&mut tail).unwrap();
        assert_eq!(tail, "789");

        assert_eq!(cursor.seek(SeekFrom::Start(2)).unwrap(), 2);
        assert_eq!(cursor.seek(SeekFrom::Current(3)).unwrap(), 5);
        let mut mid = [0u8; 2];
        cursor.read_exact(&mut mid).unwrap();
        assert_eq!(&mid, b"56");

        assert!(cursor.seek(SeekFrom::Start(0)).is_ok());
        assert!(cursor.seek(SeekFrom::Current(-1)).is_err());
        assert_eq!(cursor.seek(SeekFrom::Start(100)).unwrap(), 100);
        assert_eq!(cursor.read(&mut buf).unwrap(), 0);
    }
}
