//! Adversarial security & robustness test suite for `dripgrep`.
//!
//! Covers four focus areas:
//! 1. HDF5 parser & adapter (`src/format/hdf5/{decode,discover,mod}.rs` + `hdf5-pure`)
//! 2. Archive scanning & virtual paths (`src/format/archive/{scan,member,pool,mod}.rs`, `container.rs`)
//! 3. MCP server confinement, protocol & truncation (`src/mcp/{mod,tools,render}.rs`)
//! 4. `--where` predicate & pattern matcher (`src/text/{where_eval,pattern}.rs`, `src/matcher.rs`)
//!
//! - Passing tests lock down verified security & robustness invariants.
//! - Tests marked `#[ignore = "BUG: ..."]` assert the *correct expected safe behavior* for real
//!   bugs/bypasses discovered during this audit and fail against the current code.

mod common;
use common::*;

use std::io::{Cursor, Write};
use std::time::{Duration, Instant};

use arrow_array::{
    BooleanArray, Decimal128Array, Float32Array, Int8Array, StructArray, UInt64Array,
};
use arrow_schema::Fields;
use dripgrep::format::FileSearchOptions;
use dripgrep::format::container::{normalize_archive_member, normalize_container_table};
use dripgrep::format::hdf5::search_hdf5_cancellable;
use dripgrep::head::{HeadConfig, HeadEvent, head_paths};
use dripgrep::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery, TableFilter};
use dripgrep::mcp::{McpRootPolicy, run_mcp_server, run_mcp_server_with_policy};
use dripgrep::text::search_record_batch_where;
use serde_json::json;

// ============================================================================
// Shared helpers for adversarial fixture construction
// ============================================================================

/// Bob Jenkins' lookup3 (`H5_checksum_lookup3`) for crafting checksum-valid HDF5 v2 metadata.
fn hdf5_jenkins_lookup3(data: &[u8]) -> u32 {
    fn rot(x: u32, k: u32) -> u32 {
        x.rotate_left(k)
    }
    fn mix(a: &mut u32, b: &mut u32, c: &mut u32) {
        *a = a.wrapping_sub(*c);
        *a ^= rot(*c, 4);
        *c = c.wrapping_add(*b);
        *b = b.wrapping_sub(*a);
        *b ^= rot(*a, 6);
        *a = a.wrapping_add(*c);
        *c = c.wrapping_sub(*b);
        *c ^= rot(*b, 8);
        *b = b.wrapping_add(*a);
        *a = a.wrapping_sub(*c);
        *a ^= rot(*c, 16);
        *c = c.wrapping_add(*b);
        *b = b.wrapping_sub(*a);
        *b ^= rot(*a, 19);
        *a = a.wrapping_add(*c);
        *c = c.wrapping_sub(*b);
        *c ^= rot(*b, 4);
        *b = b.wrapping_add(*a);
    }
    fn final_mix(a: &mut u32, b: &mut u32, c: &mut u32) {
        *c ^= *b;
        *c = c.wrapping_sub(rot(*b, 14));
        *a ^= *c;
        *a = a.wrapping_sub(rot(*c, 11));
        *b ^= *a;
        *b = b.wrapping_sub(rot(*a, 25));
        *c ^= *b;
        *c = c.wrapping_sub(rot(*b, 16));
        *a ^= *c;
        *a = a.wrapping_sub(rot(*c, 4));
        *b ^= *a;
        *b = b.wrapping_sub(rot(*a, 14));
        *c ^= *b;
        *c = c.wrapping_sub(rot(*b, 24));
    }

    let seed = 0xdead_beef_u32.wrapping_add(data.len() as u32);
    let (mut a, mut b, mut c) = (seed, seed, seed);
    let mut rem = data;
    while rem.len() > 12 {
        a = a.wrapping_add(u32::from_le_bytes(rem[0..4].try_into().unwrap()));
        b = b.wrapping_add(u32::from_le_bytes(rem[4..8].try_into().unwrap()));
        c = c.wrapping_add(u32::from_le_bytes(rem[8..12].try_into().unwrap()));
        mix(&mut a, &mut b, &mut c);
        rem = &rem[12..];
    }
    if !rem.is_empty() {
        let mut words = [0u32; 3];
        for (word, chunk) in words.iter_mut().zip(rem.chunks(4)) {
            for (i, &byte) in chunk.iter().enumerate() {
                *word |= u32::from(byte) << (8 * i);
            }
        }
        a = a.wrapping_add(words[0]);
        b = b.wrapping_add(words[1]);
        c = c.wrapping_add(words[2]);
        final_mix(&mut a, &mut b, &mut c);
    }
    c
}

/// Build a checksum-valid v2/v3 HDF5 superblock header (48 bytes for 8-byte offsets/lengths).
fn build_v2_or_v3_superblock(
    version: u8,
    offset_size: u8,
    length_size: u8,
    base_addr: u64,
    ext_addr: u64,
    eof_addr: u64,
    root_addr: u64,
) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"\x89HDF\r\n\x1a\n");
    buf.push(version);
    buf.push(offset_size);
    buf.push(length_size);
    buf.push(0); // consistency flags
    buf.extend_from_slice(&base_addr.to_le_bytes());
    buf.extend_from_slice(&ext_addr.to_le_bytes());
    buf.extend_from_slice(&eof_addr.to_le_bytes());
    buf.extend_from_slice(&root_addr.to_le_bytes());
    let cksum = hdf5_jenkins_lookup3(&buf);
    buf.extend_from_slice(&cksum.to_le_bytes());
    buf
}

/// Patch the trailing Jenkins lookup3 checksum of a v2 object header (`OHDR`) at `ohdr_offset`.
fn repatch_ohdr_v2_checksum(bytes: &mut [u8], ohdr_offset: usize) {
    assert_eq!(&bytes[ohdr_offset..ohdr_offset + 4], b"OHDR");
    let flags = bytes[ohdr_offset + 5];
    let mut pos = ohdr_offset + 6;
    if (flags & 0x20) != 0 {
        pos += 16; // access/mod/change/birth timestamps
    }
    if (flags & 0x10) != 0 {
        pos += 4; // max compact / min dense phase change
    }
    let chunk0_size_len = 1usize << (flags & 0x03);
    let chunk0_size = match chunk0_size_len {
        1 => usize::from(bytes[pos]),
        2 => usize::from(u16::from_le_bytes(bytes[pos..pos + 2].try_into().unwrap())),
        4 => u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize,
        8 => u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap()) as usize,
        _ => unreachable!(),
    };
    let cksum_pos = pos + chunk0_size_len + chunk0_size;
    let cksum = hdf5_jenkins_lookup3(&bytes[ohdr_offset..cksum_pos]);
    bytes[cksum_pos..cksum_pos + 4].copy_from_slice(&cksum.to_le_bytes());
}

/// Find every offset where `needle` occurs in `haystack`.
fn find_all_subslice(haystack: &[u8], needle: &[u8]) -> Vec<usize> {
    haystack
        .windows(needle.len())
        .enumerate()
        .filter_map(|(i, w)| (w == needle).then_some(i))
        .collect()
}

/// Build an HDF5 file where group `g` contains `branch_names` hard links pointing back to `g`
/// itself (a valid HDF5 hard-link cycle) plus a string dataset `tag` containing `"cycle_needle"`.
fn build_cyclic_hardlink_hdf5(branch_names: &[&str]) -> Vec<u8> {
    use hdf5_pure::FileBuilder;

    let mut fb = FileBuilder::new();
    fb.create_group_with("g", |g| {
        g.create_dataset("tag").with_strings(&["cycle_needle"])?;
        for &name in branch_names {
            g.create_group_with(name, |_| Ok(()))?;
        }
        Ok(())
    })
    .unwrap();
    let mut bytes = fb.finish().unwrap();

    // Locate `g`'s OHDR dynamically by finding the OHDR block that embeds the link names.
    let ohdrs = find_all_subslice(&bytes, b"OHDR");
    assert!(
        ohdrs.len() >= 2 + branch_names.len(),
        "expected root, g, dataset, and child OHDRs; got {ohdrs:?}"
    );
    let first_name = branch_names[0].as_bytes();
    let (g_start, g_end) = ohdrs
        .iter()
        .enumerate()
        .find_map(|(i, &start)| {
            let end = ohdrs.get(i + 1).copied().unwrap_or(bytes.len());
            bytes[start..end]
                .windows(first_name.len())
                .any(|w| w == first_name)
                .then_some((start, end))
        })
        .expect("locate g OHDR containing branch link names");
    let g_addr = g_start as u64;

    // Inside `g`'s OHDR, locate each hard-link message (`name` followed by 8-byte target address)
    // and redirect the target address to `g_addr` (self-cycle), then recompute `g`'s OHDR checksum.
    for &name in branch_names {
        let name_bytes = name.as_bytes();
        let rel = bytes[g_start..g_end]
            .windows(name_bytes.len())
            .position(|w| w == name_bytes)
            .expect("find link name inside g OHDR");
        let addr_pos = g_start + rel + name_bytes.len();
        let old_target = u64::from_le_bytes(bytes[addr_pos..addr_pos + 8].try_into().unwrap());
        assert!(
            ohdrs.contains(&(old_target as usize)),
            "expected old link target {old_target} to match a child OHDR in {ohdrs:?}"
        );
        bytes[addr_pos..addr_pos + 8].copy_from_slice(&g_addr.to_le_bytes());
    }
    repatch_ohdr_v2_checksum(&mut bytes, g_start);
    bytes
}

fn send_mcp_requests(roots: Vec<PathBuf>, requests: &[String]) -> Vec<Value> {
    let mut input = String::new();
    for line in requests {
        input.push_str(line);
        input.push('\n');
    }
    let mut out = Vec::new();
    run_mcp_server(roots, Cursor::new(input.into_bytes()), &mut out).expect("mcp loop succeeds");
    String::from_utf8(out)
        .expect("mcp output must be valid UTF-8")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid JSON-RPC response line"))
        .collect()
}

fn mcp_tool_call(id: i64, name: &str, arguments: Value) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
    })
    .to_string()
}

fn build_deflate_bomb_bytes(size: usize) -> Vec<u8> {
    let mut bomb = Vec::with_capacity(size + 8);
    bomb.extend_from_slice(b"col\n");
    bomb.resize(size, b'A');
    bomb
}

fn build_tar_from_entries(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for &(name, data) in entries {
        add_tar_bytes(&mut builder, name, data);
    }
    builder.into_inner().unwrap()
}

fn build_7z_from_entries(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut cursor = Cursor::new(&mut out);
    let mut writer = sevenz_rust2::ArchiveWriter::new(&mut cursor).unwrap();
    for &(name, data) in entries {
        let entry = sevenz_rust2::ArchiveEntry::new_file(name);
        writer
            .push_archive_entry(entry, Some(Cursor::new(data)))
            .unwrap();
    }
    writer.finish().unwrap();
    out
}

fn build_arrow_ipc_bytes() -> Vec<u8> {
    let batch = build_fixture_batch();
    let mut buf = Vec::new();
    let mut writer = FileWriter::try_new(&mut buf, batch.schema().as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    buf
}

fn build_valid_hdf5_chunked_deflate() -> Vec<u8> {
    use hdf5_pure::{DeflateLevel, FileBuilder};

    let mut fb = FileBuilder::new();
    fb.create_dataset("vals")
        .with_data(&[1, 2, 3, 4, 5, 6, 7, 8])
        .with_chunks(&[4])
        .with_shuffle()
        .with_deflate(DeflateLevel::try_from(6u8).unwrap());
    fb.finish().unwrap()
}

// ============================================================================
// FOCUS AREA 1: HDF5 PARSER & ADAPTER (DEFENDED INVARIANTS + BUG REPROS)
// ============================================================================

#[test]
fn hdf5_malformed_superblocks_v0_v1_v2_v3_never_panic() {
    let dir = tempdir().unwrap();

    // 1. v0 superblock with invalid group_leaf_node_k = 0
    let mut v0_zero_k = vec![0u8; 96];
    v0_zero_k[..8].copy_from_slice(b"\x89HDF\r\n\x1a\n");
    v0_zero_k[8] = 0; // version 0
    v0_zero_k[13] = 8; // offset_size
    v0_zero_k[14] = 8; // length_size
    // group_leaf_node_k at bytes 16..18 stays 0

    // 2. v1 superblock with invalid offset width = 3 and length width = 16
    let mut v1_bad_widths = vec![0u8; 104];
    v1_bad_widths[..8].copy_from_slice(b"\x89HDF\r\n\x1a\n");
    v1_bad_widths[8] = 1; // version 1
    v1_bad_widths[13] = 3; // invalid offset_size
    v1_bad_widths[14] = 16; // invalid length_size

    // 3. v2 superblock with corrupted trailing checksum
    let mut v2_bad_cksum = build_v2_or_v3_superblock(2, 8, 8, 0, u64::MAX, 48, 48);
    *v2_bad_cksum.last_mut().unwrap() ^= 0xFF;

    // 4. v3 superblock with valid checksum but root_group_address = u64::MAX - 1 (overflows/OOB)
    let v3_oob_root = build_v2_or_v3_superblock(3, 8, 8, 0, u64::MAX, u64::MAX, u64::MAX - 1);

    // 5. v3 superblock with base_address = u64::MAX - 8 (offset overflow on root resolution)
    let v3_base_overflow = build_v2_or_v3_superblock(3, 8, 8, u64::MAX - 8, u64::MAX, 48, 48);

    // 6. Unknown superblock versions (4 and 255)
    let mut v4_unknown = build_v2_or_v3_superblock(2, 8, 8, 0, u64::MAX, 48, 48);
    v4_unknown[8] = 4;
    let mut v255_unknown = build_v2_or_v3_superblock(2, 8, 8, 0, u64::MAX, 48, 48);
    v255_unknown[8] = 255;

    // 7. Signature placed at candidate offset 512 but truncated mid-superblock
    let mut sig_at_512_trunc = vec![0u8; 530];
    sig_at_512_trunc[512..520].copy_from_slice(b"\x89HDF\r\n\x1a\n");
    sig_at_512_trunc[520] = 2;
    sig_at_512_trunc[521] = 8;
    sig_at_512_trunc[522] = 8;

    let cases: &[(&str, Vec<u8>)] = &[
        ("v0_zero_k.h5", v0_zero_k),
        ("v1_bad_widths.h5", v1_bad_widths),
        ("v2_bad_cksum.h5", v2_bad_cksum),
        ("v3_oob_root.h5", v3_oob_root),
        ("v3_base_overflow.h5", v3_base_overflow),
        ("v4_unknown.h5", v4_unknown),
        ("v255_unknown.h5", v255_unknown),
        ("sig_at_512_trunc.h5", sig_at_512_trunc),
    ];

    let query = SearchQuery::Pattern(Matcher::new("x", MatcherOptions::default()).unwrap());
    let mut opts = FileSearchOptions::default();
    opts.all_types = true;
    let cancel = AtomicBool::new(false);

    for (name, bytes) in cases {
        let p = dir.path().join(name);
        fs::write(&p, bytes).unwrap();
        let res = search_hdf5_cancellable(&p, &query, &opts, &cancel, &mut |_| {});
        assert!(
            res.is_err(),
            "malformed superblock {name} should return Err, got {res:?}"
        );
        let head_cfg = HeadConfig::new(vec![p]);
        let mut head_warnings = 0usize;
        let _ = head_paths(&head_cfg, &mut |ev| {
            if matches!(ev, HeadEvent::Warning { .. }) {
                head_warnings += 1;
            }
        });
        assert!(
            head_warnings >= 1,
            "malformed superblock {name} should emit head warning"
        );
    }
}

#[test]
fn hdf5_cyclic_ohdr_continuation_and_btree_and_fractal_heap_never_hang_or_panic() {
    let dir = tempdir().unwrap();

    // 1. Cyclic v2 Object Header continuation: OHDR at 48 contains a single Continuation message
    //    (msg_type = 0x0010, size = 16) pointing back to offset 48 with valid OCHK/OHDR checksums.
    let mut cyclic_ohdr = build_v2_or_v3_superblock(2, 8, 8, 0, u64::MAX, 128, 48);
    // OHDR at offset 48:
    //   "OHDR" (4) + version=2 (1) + flags=0 (1) + chunk0_size=20 (1)
    //   msg: type=0x10 (1), size=16 (2), flags=0 (1), body: addr=48 (8) + len=24 (8)
    //   checksum (4)
    let ohdr_start = cyclic_ohdr.len();
    assert_eq!(ohdr_start, 48);
    cyclic_ohdr.extend_from_slice(b"OHDR");
    cyclic_ohdr.push(2); // version
    cyclic_ohdr.push(0); // flags: 1-byte chunk0 size, no timestamps/phase-change
    cyclic_ohdr.push(20); // chunk0 size = 4-byte msg hdr + 16-byte continuation body
    cyclic_ohdr.push(0x10); // MessageType::OBJECT_HEADER_CONTINUATION
    cyclic_ohdr.extend_from_slice(&16u16.to_le_bytes());
    cyclic_ohdr.push(0); // msg flags
    cyclic_ohdr.extend_from_slice(&48u64.to_le_bytes()); // self-referential address
    cyclic_ohdr.extend_from_slice(&28u64.to_le_bytes()); // length
    let cksum = hdf5_jenkins_lookup3(&cyclic_ohdr[ohdr_start..]);
    cyclic_ohdr.extend_from_slice(&cksum.to_le_bytes());

    // 2. Cyclic v1 Object Header continuation pointing back to itself at offset 96.
    let mut cyclic_v1_ohdr = vec![0u8; 160];
    cyclic_v1_ohdr[..8].copy_from_slice(b"\x89HDF\r\n\x1a\n");
    cyclic_v1_ohdr[8] = 0; // v0 superblock
    cyclic_v1_ohdr[13] = 8; // offset_size
    cyclic_v1_ohdr[14] = 8; // length_size
    cyclic_v1_ohdr[16..18].copy_from_slice(&4u16.to_le_bytes()); // group_leaf_node_k
    cyclic_v1_ohdr[18..20].copy_from_slice(&16u16.to_le_bytes()); // group_internal_node_k
    // v0 superblock layout with 8-byte offsets/lengths:
    //   24..32 base=0, 32..40 free_space=MAX, 40..48 eof=160, 48..56 driver=MAX
    //   56..64 root link_name_offset=0, 64..72 root object_header_addr=96
    cyclic_v1_ohdr[32..40].copy_from_slice(&u64::MAX.to_le_bytes());
    cyclic_v1_ohdr[40..48].copy_from_slice(&160u64.to_le_bytes());
    cyclic_v1_ohdr[48..56].copy_from_slice(&u64::MAX.to_le_bytes());
    cyclic_v1_ohdr[64..72].copy_from_slice(&96u64.to_le_bytes());
    // v1 object header at 96: version=1, reserved=0, num_messages=1, refcount=1, hdr_size=24
    cyclic_v1_ohdr[96] = 1;
    cyclic_v1_ohdr[98..100].copy_from_slice(&1u16.to_le_bytes());
    cyclic_v1_ohdr[100..104].copy_from_slice(&1u32.to_le_bytes());
    cyclic_v1_ohdr[104..108].copy_from_slice(&24u32.to_le_bytes());
    // message at 96+16=112: type=0x0010 (continuation), size=16, flags=0, body=addr(112)+len(24)
    cyclic_v1_ohdr[112..114].copy_from_slice(&0x0010u16.to_le_bytes());
    cyclic_v1_ohdr[114..116].copy_from_slice(&16u16.to_le_bytes());
    cyclic_v1_ohdr[120..128].copy_from_slice(&112u64.to_le_bytes());
    cyclic_v1_ohdr[128..136].copy_from_slice(&24u64.to_le_bytes());

    // 3. Root OHDR pointing LinkInfo to a cyclic B-tree v2 (BTHD -> BTLF/BTIN self-loop) and
    //    bogus Fractal Heap (FRHP) header at the same offset.
    let mut bogus_fheap_bt2 = build_v2_or_v3_superblock(2, 8, 8, 0, u64::MAX, 512, 48);
    let o_start = bogus_fheap_bt2.len();
    bogus_fheap_bt2.extend_from_slice(b"OHDR");
    bogus_fheap_bt2.push(2);
    bogus_fheap_bt2.push(0);
    // Link Info message (0x0002): version=0, flags=0, fheap_addr=128, btree_name_addr=256 (18 bytes)
    bogus_fheap_bt2.push(22); // 4 + 18
    bogus_fheap_bt2.push(0x02);
    bogus_fheap_bt2.extend_from_slice(&18u16.to_le_bytes());
    bogus_fheap_bt2.push(0);
    bogus_fheap_bt2.push(0); // version
    bogus_fheap_bt2.push(0); // flags
    bogus_fheap_bt2.extend_from_slice(&128u64.to_le_bytes()); // fractal heap addr
    bogus_fheap_bt2.extend_from_slice(&256u64.to_le_bytes()); // name btree v2 addr
    let o_ck = hdf5_jenkins_lookup3(&bogus_fheap_bt2[o_start..]);
    bogus_fheap_bt2.extend_from_slice(&o_ck.to_le_bytes());
    bogus_fheap_bt2.resize(512, 0);
    bogus_fheap_bt2[128..132].copy_from_slice(b"FRHP");
    bogus_fheap_bt2[256..260].copy_from_slice(b"BTHD");
    // Self-looping root address inside BTHD
    bogus_fheap_bt2[260] = 0; // version
    bogus_fheap_bt2[261] = 5; // type = link name
    bogus_fheap_bt2[262..266].copy_from_slice(&512u32.to_le_bytes()); // node size
    bogus_fheap_bt2[266..268].copy_from_slice(&11u16.to_le_bytes()); // record size
    bogus_fheap_bt2[268..270].copy_from_slice(&1u16.to_le_bytes()); // depth = 1
    bogus_fheap_bt2[272..280].copy_from_slice(&256u64.to_le_bytes()); // root node points to self

    let query = SearchQuery::Pattern(Matcher::new("x", MatcherOptions::default()).unwrap());
    let opts = FileSearchOptions::default();
    let cancel = AtomicBool::new(false);

    for (name, bytes) in [
        ("cyclic_v2_ohdr.h5", cyclic_ohdr),
        ("cyclic_v1_ohdr.h5", cyclic_v1_ohdr),
        ("bogus_fheap_bt2.h5", bogus_fheap_bt2),
    ] {
        let p = dir.path().join(name);
        fs::write(&p, &bytes).unwrap();
        let start = Instant::now();
        let res = search_hdf5_cancellable(&p, &query, &opts, &cancel, &mut |_| {});
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{name} must not hang"
        );
        assert!(
            res.is_err(),
            "{name} must reject cyclic/corrupt structure cleanly, got {res:?}"
        );
    }
}

#[test]
fn hdf5_corrupt_deflate_shuffle_and_truncated_files_never_panic_or_oom() {
    let dir = tempdir().unwrap();
    let valid = build_valid_hdf5_chunked_deflate();

    // 1. Truncate at every key boundary (0, 7, 8, 15, 47, 48, half, len-1)
    let mut opts = FileSearchOptions::default();
    opts.all_types = true;
    let query = SearchQuery::Pattern(Matcher::new("1", MatcherOptions::default()).unwrap());
    let cancel = AtomicBool::new(false);

    for cut in [0, 7, 8, 15, 47, 48, valid.len() / 2, valid.len() - 1] {
        let p = dir.path().join(format!("trunc_{cut}.h5"));
        fs::write(&p, &valid[..cut]).unwrap();
        let _ = search_hdf5_cancellable(&p, &query, &opts, &cancel, &mut |_| {});
    }

    // 2. Corrupt compressed chunk payload inside a valid deflate+shuffle HDF5 file
    let mut corrupt_chunk = valid.clone();
    // Flip bytes near the end where chunk payloads live
    let tail = corrupt_chunk.len().saturating_sub(16);
    for b in &mut corrupt_chunk[tail..] {
        *b ^= 0xA5;
    }
    let p_corrupt = dir.path().join("corrupt_chunk.h5");
    fs::write(&p_corrupt, &corrupt_chunk).unwrap();
    let mut cfg = SearchConfig::new("1", vec![p_corrupt]);
    cfg.all_types = true;
    let evs = collect_events(&cfg);
    // Must not panic; should surface a warning when reading the corrupt chunk.
    assert!(
        evs.iter().any(|e| matches!(e, SearchEvent::Warning { .. })),
        "expected warning for corrupted deflate+shuffle chunk: {evs:?}"
    );
}

#[test]
fn hdf5_huge_declared_dataset_shape_respects_matrix_safety_cap() {
    use hdf5_pure::FileBuilder;

    // Create a small unallocated/fill dataset, then patch its 1D dataspace dimension to > 1_000_000
    // (10_000_000) and u64::MAX to verify dripgrep's MAX_MATRIX_ELEMENTS guard + saturating_mul.
    let mut fb = FileBuilder::new();
    fb.create_dataset("huge")
        .with_data(&[1, 2, 3, 4])
        .with_shape(&[4]);
    let base_bytes = fb.finish().unwrap();

    let ohdrs = find_all_subslice(&base_bytes, b"OHDR");
    assert!(ohdrs.len() >= 2);
    let ds_ohdr = ohdrs[1];

    // Inside dataset OHDR, find the 8-byte dimension value `4u64` inside the Dataspace message.
    // Dataspace v2 message: type=0x0001 (1B), size=12 (2B), flags=0 (1B),
    //   body: version=2 (1B), rank=1 (1B), flags=0 (1B), type=1 (1B), dim0=4 (8B)
    let dataspace_sig: &[u8] = &[0x01, 0x0c, 0x00, 0x00, 0x02, 0x01, 0x00, 0x01];
    let ds_slice = &base_bytes[ds_ohdr..];
    let rel = ds_slice
        .windows(dataspace_sig.len())
        .position(|w| w == dataspace_sig)
        .expect("locate dataspace v2 message in dataset OHDR");
    let dim_pos = ds_ohdr + rel + dataspace_sig.len();
    assert_eq!(
        u64::from_le_bytes(base_bytes[dim_pos..dim_pos + 8].try_into().unwrap()),
        4
    );

    let dir = tempdir().unwrap();
    for (label, declared_dim) in [("ten_million", 10_000_000u64), ("u64_max", u64::MAX)] {
        let mut patched = base_bytes.clone();
        patched[dim_pos..dim_pos + 8].copy_from_slice(&declared_dim.to_le_bytes());
        repatch_ohdr_v2_checksum(&mut patched, ds_ohdr);

        let p = dir.path().join(format!("{label}.h5"));
        fs::write(&p, &patched).unwrap();

        let mut cfg = SearchConfig::new("1", vec![p]);
        cfg.all_types = true;
        let evs = collect_events(&cfg);
        let ok = if label == "u64_max" {
            // hdf5-pure 0.49+ also rejects u64::MAX directly as an invalid unlimited current size.
            evs.iter().any(|ev| {
                matches!(
                    ev,
                    SearchEvent::Warning { code, message, .. }
                        if message.contains("safety limit")
                            || (*code == Some(WarningCode::Corrupt)
                                && message.contains("unlimited current size"))
                )
            })
        } else {
            evs.iter().any(|ev| {
                matches!(
                    ev,
                    SearchEvent::Warning { message, .. } if message.contains("safety limit")
                )
            })
        };
        assert!(
            ok,
            "expected MAX_MATRIX_ELEMENTS safety-limit warning (or Corrupt unlimited rejection) for {label} ({declared_dim}): {evs:?}"
        );
    }
}

#[test]
fn hdf5_format_datatype_u32_mul_overflow_widens_to_u64() {
    use hdf5_pure::{
        CompoundTypeBuilder, Datatype, DatatypeByteOrder, FileBuilder, FixedPointType,
    };

    // Spec-valid HDF5 FixedPoint type with size = 0x2000_0000 (512 MiB) and 0 elements (zero payload).
    // `src/format/hdf5/decode.rs:483` computes `fp.size().get() * 8` in `u32`, which panics with
    // `attempt to multiply with overflow` (and wraps to `int0` in release).
    let huge_fp =
        FixedPointType::new(0x2000_0000, DatatypeByteOrder::LittleEndian, true, 0, 32).unwrap();
    let compound = CompoundTypeBuilder::new()
        .field("boom", Datatype::FixedPoint(huge_fp))
        .build()
        .unwrap();

    let mut fb = FileBuilder::new();
    fb.create_dataset("events")
        .with_compound_data(Datatype::Compound(compound), Vec::new(), 0);
    let bytes = fb.finish().unwrap();

    let dir = tempdir().unwrap();
    let p = dir.path().join("overflow_fp_size.h5");
    fs::write(&p, &bytes).unwrap();

    let mut cfg = SearchConfig::new("boom", vec![p]);
    cfg.scope = SearchScope::schema_only();
    let evs = collect_events(&cfg);

    // Expected safe behavior: no panic, and bit-width formatted via u64 (int4294967296), never int0.
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if column == "boom" && data_type == "int4294967296"
        )),
        "expected non-overflowing bit width formatting without panic: {evs:?}"
    );
}

#[test]
#[ignore = "BLOCKED upstream: hdf5-pure 0.48/0.49 Group::header_address() is pub(crate), so single-cycle dedup cannot inspect group object addresses"]
fn bug_hdf5_hardlink_self_cycle_amplifies_matches() {
    let dir = tempdir().unwrap();

    // Single self-link cycle: `g -> loop_self -> g`.
    // `discover_group` (`src/format/hdf5/discover.rs:50-141`) has no visited-address set, so
    // it revisits `g` until MAX_HDF5_DEPTH=32, emitting 32 duplicate matches for one dataset.
    let single_cycle = build_cyclic_hardlink_hdf5(&["loop_self"]);
    let p_single = dir.path().join("single_cycle.h5");
    fs::write(&p_single, &single_cycle).unwrap();

    let evs = collect_events(&SearchConfig::new("cycle_needle", vec![p_single]));
    let value_hits = evs
        .iter()
        .filter(|ev| {
            matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { .. },
                    ..
                }
            )
        })
        .count();
    assert_eq!(
        value_hits, 1,
        "cyclic HDF5 hard link should visit each group object once (expected 1 match, got {value_hits})"
    );
}

#[test]
fn hdf5_hardlink_double_cycle_bounded_by_group_cap() {
    let dir = tempdir().unwrap();

    // Two self-links (`loop_a -> g`, `loop_b -> g`) => 2^32 recursive visits before MAX_HDF5_DEPTH=32.
    // `MAX_HDF5_GROUPS` bounds total visited groups so traversal finishes quickly with a warning.
    let double_cycle = build_cyclic_hardlink_hdf5(&["loop_a", "loop_b"]);
    let p_double = dir.path().join("double_cycle.h5");
    fs::write(&p_double, &double_cycle).unwrap();

    let cancel = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let watchdog_cancel = Arc::clone(&cancel);
    let watchdog_done = Arc::clone(&done);
    let watchdog = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !watchdog_done.load(std::sync::atomic::Ordering::Acquire) {
            if Instant::now() >= deadline {
                watchdog_cancel.store(true, std::sync::atomic::Ordering::Release);
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    });

    let cfg = SearchConfig::new("cycle_needle", vec![p_double]);
    let mut saw_group_limit_warning = false;
    let start = Instant::now();
    let _ = search_paths_cancellable(&cfg, Arc::clone(&cancel), &mut |ev| {
        if let SearchEvent::Warning {
            code: Some(WarningCode::DepthTruncated),
            message,
            ..
        } = ev
            && message.contains("max visited group limit")
        {
            saw_group_limit_warning = true;
        }
        ControlFlow::Continue(())
    });
    let elapsed = start.elapsed();
    done.store(true, std::sync::atomic::Ordering::Release);
    let timed_out = cancel.load(std::sync::atomic::Ordering::Acquire);
    let _ = watchdog.join();

    assert!(
        !timed_out && elapsed < Duration::from_secs(5),
        "2-branch HDF5 hard-link cycle hung until 5s watchdog cancel ({elapsed:?})"
    );
    assert!(
        saw_group_limit_warning,
        "expected DepthTruncated warning mentioning max visited group limit"
    );
}

#[test]
fn hdf5_head_categorical_categories_enforces_matrix_cap() {
    use hdf5_pure::{AttrValue, FileBuilder};

    // Build an AnnData-style DataFrame with a categorical column whose `codes` has 2 rows (tiny)
    // and whose `categories` is a chunked 1-byte string dataset with distinct dim=3; then patch
    // `categories`'s declared 1D shape to 1_000_001 (> MAX_MATRIX_ELEMENTS = 1_000_000).
    // Because unallocated chunks decode to fill values, `read_string` succeeds and materializes
    // all 1_000_001 strings in `head_hdf5_file` (`src/format/hdf5/mod.rs:1353`).
    let mut fb = FileBuilder::new();
    fb.create_group_with("obs", |obs| {
        obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        obs.create_group_with("cat_col", |ct| {
            ct.set_attr("encoding-type", AttrValue::String("categorical".to_owned()));
            ct.create_dataset("categories")
                .with_strings(&["a", "b", "c"])?
                .with_chunks(&[1024]);
            ct.create_dataset("codes").with_data(&[0i8, 1]);
            Ok(())
        })?;
        Ok(())
    })
    .unwrap();
    let mut bytes = fb.finish().unwrap();

    // Locate the Dataspace v2 message for `categories` (uniquely has dim0 == 3) and patch
    // dim0 from 3 to 1_000_001.
    let ohdrs = find_all_subslice(&bytes, b"OHDR");
    let dataspace_sig: &[u8] = &[0x01, 0x0c, 0x00, 0x00, 0x02, 0x01, 0x00, 0x01];
    let mut patched_cat = false;
    for (idx, &ohdr) in ohdrs.iter().enumerate() {
        let end = ohdrs.get(idx + 1).copied().unwrap_or(bytes.len());
        if let Some(rel) = bytes[ohdr..end]
            .windows(dataspace_sig.len())
            .position(|w| w == dataspace_sig)
        {
            let dim_pos = ohdr + rel + dataspace_sig.len();
            let dim = u64::from_le_bytes(bytes[dim_pos..dim_pos + 8].try_into().unwrap());
            if dim == 3 {
                bytes[dim_pos..dim_pos + 8].copy_from_slice(&1_000_001u64.to_le_bytes());
                repatch_ohdr_v2_checksum(&mut bytes, ohdr);
                patched_cat = true;
                break;
            }
        }
    }
    assert!(patched_cat, "failed to patch categories dataset OHDR");

    let dir = tempdir().unwrap();
    let p = dir.path().join("huge_cat.h5ad");
    fs::write(&p, &bytes).unwrap();

    // `search_hdf5` respects MAX_MATRIX_ELEMENTS on `categories` and skips it with a warning.
    let search_evs = collect_events(&SearchConfig::new("a", vec![p.clone()]));
    assert!(
        search_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning { message, .. } if message.contains("safety limit")
        )),
        "search should enforce MAX_MATRIX_ELEMENTS on categories: {search_evs:?}"
    );

    // `head_hdf5_file` (`src/format/hdf5/mod.rs:1353`) MUST also enforce MAX_MATRIX_ELEMENTS on
    // `categories`, so `cat_col` must NOT materialize 1_000_001 category strings into rows.
    let head_cfg = HeadConfig::new(vec![p]);
    let mut head_entries = Vec::new();
    head_paths(&head_cfg, &mut |ev| {
        if let HeadEvent::Head(entry) = ev {
            head_entries.push(entry);
        }
    })
    .unwrap();
    let materialized_rows: usize = head_entries
        .iter()
        .flat_map(|e| &e.tables)
        .map(|t| t.rows.len())
        .sum();
    assert_eq!(
        materialized_rows, 0,
        "head_hdf5_file must skip categorical columns whose categories exceed MAX_MATRIX_ELEMENTS, got {head_entries:?}"
    );
}

// ============================================================================
// FOCUS AREA 2: ARCHIVE SCANNING (DEFENDED INVARIANTS + BUG REPROS)
// ============================================================================

#[test]
fn archive_zip_slip_traversal_backslash_and_symlinks_are_rejected() {
    // 1. Unit-level normalization invariants
    for bad in [
        "",
        "/",
        "///",
        ".",
        "./",
        "..",
        "../evil.csv",
        "a/../b.csv",
        "a/b/../../evil.csv",
        r"..\evil.csv",
        r"a\..\evil.csv",
        r"/\..\evil.csv",
    ] {
        assert_eq!(
            normalize_archive_member(bad),
            None,
            "normalize_archive_member must reject traversal/empty path: {bad:?}"
        );
        assert_eq!(
            normalize_container_table(bad),
            None,
            "normalize_container_table must reject traversal/empty path: {bad:?}"
        );
    }
    assert_eq!(
        normalize_archive_member("/abs/path/data.csv"),
        Some("abs/path/data.csv".to_owned())
    );
    assert_eq!(
        normalize_archive_member(r"dir\sub\data.csv"),
        Some("dir/sub/data.csv".to_owned())
    );

    // 2. ZIP with zip-slip `../`, backslash `..\`, absolute `/abs.csv`, and safe `ok.csv`
    let dir = tempdir().unwrap();
    let zip_path = dir.path().join("slip.zip");
    let zip_bytes = build_stored_zip(&[
        ("../escape.csv", b"k\nzipslip_hit\n"),
        ("sub/../../escape2.csv", b"k\nzipslip_hit\n"),
        (r"..\win_escape.csv", b"k\nzipslip_hit\n"),
        ("/abs_safe.csv", b"k\nabs_hit\n"),
        ("ok.csv", b"k\nsafe_hit\n"),
    ]);
    fs::write(&zip_path, &zip_bytes).unwrap();

    let evs = collect_events(&SearchConfig::new("hit", vec![zip_path]));
    assert!(
        !evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { kind: MatchKind::Value { value, .. }, .. }
                if value == "zipslip_hit"
        )),
        "zip-slip '..' members must never be scanned: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { archive_path, kind: MatchKind::Value { value, .. }, .. }
                if archive_path == &vec!["ok.csv".to_owned()] && value == "safe_hit"
        )),
        "safe member should still be scanned: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { archive_path, kind: MatchKind::Value { value, .. }, .. }
                if archive_path == &vec!["abs_safe.csv".to_owned()] && value == "abs_hit"
        )),
        "leading slash member should normalize without leading '/': {evs:?}"
    );

    // 3. TAR with symlink entry and `..` entry (hand-built raw tar header for `../bad.csv`)
    let tar_path = dir.path().join("symlink.tar");
    let mut tb = tar::Builder::new(Vec::new());
    let mut sym_hdr = tar::Header::new_gnu();
    sym_hdr.set_entry_type(tar::EntryType::Symlink);
    sym_hdr.set_size(0);
    sym_hdr.set_mode(0o777);
    tb.append_link(&mut sym_hdr, "evil_link.csv", "/etc/passwd")
        .unwrap();
    add_tar_bytes(&mut tb, "real.csv", b"k\ntar_safe\n");
    fs::write(&tar_path, tb.into_inner().unwrap()).unwrap();

    let tar_evs = collect_events(&SearchConfig::new("tar_safe|root", vec![tar_path]));
    assert!(
        !tar_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { archive_path, .. } if archive_path.iter().any(|p| p.contains("evil_link"))
        )),
        "TAR symlink entry must be skipped: {tar_evs:?}"
    );
    assert!(
        tar_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { kind: MatchKind::Value { value, .. }, .. } if value == "tar_safe"
        )),
        "regular TAR member should still match"
    );

    // Confirm no files were written outside `dir` or inside `dir` beyond our two archives.
    let files_in_dir: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
    assert_eq!(files_in_dir.len(), 2);
}

#[test]
fn archive_nested_depth_bomb_enforces_max_depth_single_and_multi_threaded() {
    let dir = tempdir().unwrap();

    // Build a 4-level nested ZIP: l0.zip -> l1.zip -> l2.zip -> l3.zip -> deep.csv
    let mut payload = build_stored_zip(&[("deep.csv", b"k\ndeep_secret\n")]);
    for lvl in (1..=3).rev() {
        payload = build_stored_zip(&[(&format!("l{lvl}.zip"), &payload)]);
    }
    let outer = dir.path().join("l0.zip");
    fs::write(&outer, &payload).unwrap();

    for threads in [1usize, 4usize] {
        // max_depth = 1: l1.zip scanned (depth 1), l2.zip blocked (ArchiveDepthExceeded)
        let mut cfg = SearchConfig::new("deep_secret", vec![outer.clone()]);
        cfg.max_archive_depth = Some(1);
        cfg.threads = threads;
        let evs = collect_events(&cfg);
        assert!(
            evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Warning {
                    code: Some(WarningCode::ArchiveDepthExceeded),
                    ..
                }
            )),
            "expected ArchiveDepthExceeded with max_depth=1 (threads={threads}): {evs:?}"
        );
        assert!(
            !evs.iter().any(|ev| matches!(ev, SearchEvent::Match { .. })),
            "must not descend past max_archive_depth=1 (threads={threads}): {evs:?}"
        );

        // max_depth = 3: reaches deep.csv
        cfg.max_archive_depth = Some(3);
        let deep_evs = collect_events(&cfg);
        assert!(
            deep_evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Match { kind: MatchKind::Value { value, .. }, .. }
                    if value == "deep_secret"
            )),
            "expected match at max_depth=3 (threads={threads}): {deep_evs:?}"
        );
    }
}

#[test]
fn archive_compression_bombs_enforced_across_zip_targz_tarzst_7z_and_inner_gz() {
    let dir = tempdir().unwrap();
    let bomb = build_deflate_bomb_bytes(2 * 1024 * 1024); // 2 MiB repetitive CSV

    // 1. Deflate ZIP bomb
    let zip_deflate = dir.path().join("bomb_deflate.zip");
    let def_opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    fs::write(
        &zip_deflate,
        build_zip_with_options(&[("big.csv", &bomb, def_opts)]),
    )
    .unwrap();

    // 2. Zstd ZIP bomb
    let zip_zstd = dir.path().join("bomb_zstd.zip");
    let zst_opts =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Zstd);
    fs::write(
        &zip_zstd,
        build_zip_with_options(&[("big.csv", &bomb, zst_opts)]),
    )
    .unwrap();

    // 3. Stored `.csv.gz` inside a Stored ZIP (compressed inner text stream bomb)
    let mut gz_enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz_enc.write_all(&bomb).unwrap();
    let gz_csv_bytes = gz_enc.finish().unwrap();
    let zip_inner_gz = dir.path().join("bomb_inner_gz.zip");
    fs::write(
        &zip_inner_gz,
        build_stored_zip(&[("big.csv.gz", &gz_csv_bytes)]),
    )
    .unwrap();

    // 4. `.tar.gz` bomb
    let tar_bytes = build_tar_from_entries(&[("big.csv", &bomb)]);
    let mut tgz_enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    tgz_enc.write_all(&tar_bytes).unwrap();
    let targz_path = dir.path().join("bomb.tar.gz");
    fs::write(&targz_path, tgz_enc.finish().unwrap()).unwrap();

    // 5. `.tar.zst` bomb
    let tarzst_path = dir.path().join("bomb.tar.zst");
    fs::write(
        &tarzst_path,
        zstd::stream::encode_all(&tar_bytes[..], 1).unwrap(),
    )
    .unwrap();

    // 6. `.7z` bomb
    let sevenz_path = dir.path().join("bomb.7z");
    fs::write(&sevenz_path, build_7z_from_entries(&[("big.csv", &bomb)])).unwrap();

    for path in [
        zip_deflate,
        zip_zstd,
        zip_inner_gz,
        targz_path,
        tarzst_path,
        sevenz_path,
    ] {
        let mut cfg = SearchConfig::new("needle", vec![path.clone()]);
        cfg.walk.search_zip = true;
        cfg.max_archive_member_size = Some(32 * 1024);
        cfg.threads = 1;
        let evs = collect_events(&cfg);
        assert!(
            evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Warning {
                    code: Some(WarningCode::MemberTooLarge),
                    ..
                }
            )),
            "expected WarningCode::MemberTooLarge for {}: {evs:?}",
            path.display()
        );
    }
}

#[test]
fn archive_corrupt_headers_and_duplicate_entries_never_panic() {
    let dir = tempdir().unwrap();

    let corrupt_files = [
        ("bad.zip", b"PK\x03\x04corrupt_zip_payload".as_slice()),
        ("bad.tar", b"not_a_valid_tar_header_block_at_all"),
        ("bad.tar.gz", b"\x1f\x8b\x08\x00corrupt_gzip_stream"),
        ("bad.tar.zst", b"\x28\xb5\x2f\xfdcorrupt_zstd_frame"),
        ("bad.tar.bz2", b"BZh9corrupt_bzip2_stream"),
        ("bad.tar.xz", b"\xfd7zXZ\x00corrupt_xz_stream"),
        ("bad.7z", b"7z\xbc\xaf\x27\x1c\x00\x04corrupt_7z_header"),
    ];

    for (name, bytes) in corrupt_files {
        let p = dir.path().join(name);
        fs::write(&p, bytes).unwrap();
        let mut cfg = SearchConfig::new("needle", vec![p.clone()]);
        cfg.walk.search_zip = true;
        let evs = collect_events(&cfg);
        assert!(
            evs.iter()
                .any(|ev| matches!(ev, SearchEvent::Warning { .. })),
            "corrupt archive {name} must emit a non-fatal Warning: {evs:?}"
        );
    }

    // Duplicate member names inside a single ZIP: must handle gracefully (no panic or hang;
    // zip v9 either rejects duplicate central-directory names as Corrupt or scans safely).
    let dup_zip = dir.path().join("dups.zip");
    fs::write(
        &dup_zip,
        build_stored_zip(&[
            ("same.csv", b"k\nfirst_dup\n"),
            ("same.csv", b"k\nsecond_dup\n"),
        ]),
    )
    .unwrap();
    let dup_evs = collect_events(&SearchConfig::new("dup", vec![dup_zip]));
    assert!(
        dup_evs
            .iter()
            .any(|ev| matches!(ev, SearchEvent::Match { .. } | SearchEvent::Warning { .. })),
        "duplicate ZIP entry archive must either match or emit a clean Warning: {dup_evs:?}"
    );

    // Duplicate member names inside a single TAR: both entries must be scanned safely without panic.
    let dup_tar = dir.path().join("dups.tar");
    fs::write(
        &dup_tar,
        build_tar_from_entries(&[
            ("same.csv", b"k\nfirst_tar_dup\n"),
            ("same.csv", b"k\nsecond_tar_dup\n"),
        ]),
    )
    .unwrap();
    let dup_tar_evs = collect_events(&SearchConfig::new("tar_dup", vec![dup_tar]));
    let tar_vals: Vec<String> = dup_tar_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { value, .. },
                ..
            } => Some(value.clone()),
            _ => None,
        })
        .collect();
    assert!(tar_vals.contains(&"first_tar_dup".to_owned()));
    assert!(tar_vals.contains(&"second_tar_dup".to_owned()));
}

#[test]
fn archive_virtual_path_parsing_edge_cases() {
    let dir = tempdir().unwrap();

    // Nested outer.zip -> inner.tar -> data.csv
    let inner_tar = build_tar_from_entries(&[("dir/data.csv", b"k\nvirt_needle\n")]);
    let outer_zip = dir.path().join("outer.zip");
    fs::write(&outer_zip, build_stored_zip(&[("inner.tar", &inner_tar)])).unwrap();

    // Valid nested virtual path
    let valid_vpath = PathBuf::from(format!("{}!/inner.tar!/dir/data.csv", outer_zip.display()));
    let evs = collect_events(&SearchConfig::new("virt_needle", vec![valid_vpath]));
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                archive_path,
                kind: MatchKind::Value { value, .. },
                ..
            } if archive_path == &vec!["inner.tar".to_owned(), "dir/data.csv".to_owned()]
                && value == "virt_needle"
        )),
        "nested virtual path should resolve cleanly: {evs:?}"
    );

    // Invalid virtual paths must fail validation with InvalidArgument
    for bad_suffix in [
        "!/",
        "!/inner.tar!/",
        "!/!/dir/data.csv",
        "!/../escape.csv",
        "!/inner.tar!/../escape.csv",
        r"!/a\..\escape.csv",
    ] {
        let bad_path = PathBuf::from(format!("{}{bad_suffix}", outer_zip.display()));
        let res = search_paths(&SearchConfig::new("x", vec![bad_path]), &mut |_| {});
        assert!(
            res.is_err(),
            "malformed virtual path suffix {bad_suffix:?} must be rejected"
        );
    }

    // Real file on disk whose name literally contains `!` must NOT be misparsed as virtual
    let bang_dir = dir.path().join("real!");
    fs::create_dir(&bang_dir).unwrap();
    let real_file = bang_dir.join("notes.csv");
    fs::write(&real_file, "k\nbang_hit\n").unwrap();
    let bang_evs = collect_events(&SearchConfig::new("bang_hit", vec![real_file]));
    assert!(
        bang_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { archive_path, kind: MatchKind::Value { value, .. }, .. }
                if archive_path.is_empty() && value == "bang_hit"
        )),
        "real file under directory containing '!' should be searched directly: {bang_evs:?}"
    );
}

#[test]
fn archive_zero_copy_members_enforce_max_member_size() {
    let dir = tempdir().unwrap();
    let pq_bytes = build_two_rg_parquet_bytes();
    let arrow_bytes = build_arrow_ipc_bytes();
    let xlsx_bytes = build_minimal_xlsx_bytes();
    assert!(pq_bytes.len() > 512);
    assert!(arrow_bytes.len() > 512);
    assert!(xlsx_bytes.len() > 512);

    // Put oversized (> 512 B) Parquet, Arrow IPC, XLSX, and nested ZIP as Stored ZIP entries
    // AND inside an uncompressed TAR.
    let nested_csv = format!("k\nalice,{}\n", "p".repeat(600));
    let nested_zip = build_stored_zip(&[("inner.csv", nested_csv.as_bytes())]);
    assert!(nested_zip.len() > 512);
    let zip_path = dir.path().join("stored_oversized.zip");
    fs::write(
        &zip_path,
        build_stored_zip(&[
            ("big.parquet", &pq_bytes),
            ("big.arrow", &arrow_bytes),
            ("big.xlsx", &xlsx_bytes),
            ("big_nested.zip", &nested_zip),
        ]),
    )
    .unwrap();

    let tar_path = dir.path().join("oversized.tar");
    fs::write(
        &tar_path,
        build_tar_from_entries(&[
            ("big.parquet", &pq_bytes),
            ("big.arrow", &arrow_bytes),
            ("big.xlsx", &xlsx_bytes),
        ]),
    )
    .unwrap();

    for (archive, threads) in [
        (zip_path.clone(), 1usize),
        (zip_path, 4usize),
        (tar_path.clone(), 1usize),
        (tar_path, 4usize),
    ] {
        let mut cfg = SearchConfig::new("alice", vec![archive.clone()]);
        cfg.max_archive_member_size = Some(512);
        cfg.threads = threads;
        let evs = collect_events(&cfg);

        let matches: Vec<_> = evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .collect();
        let too_large = evs
            .iter()
            .filter(|ev| {
                matches!(
                    ev,
                    SearchEvent::Warning {
                        code: Some(WarningCode::MemberTooLarge),
                        ..
                    }
                )
            })
            .count();

        assert!(
            matches.is_empty() && too_large >= 3,
            "zero-copy members in {} (threads={threads}) bypassed max_archive_member_size=512: matches={}, too_large_warnings={too_large}",
            archive.display(),
            matches.len()
        );
    }
}

#[test]
fn archive_mzpeak_manifest_emits_member_too_large() {
    let dir = tempdir().unwrap();
    let big_manifest = format!(r#"{{"title":"{}","needle":"hit"}}"#, "x".repeat(4096));
    let mzpeak_path = dir.path().join("sample.mzpeak");
    fs::write(
        &mzpeak_path,
        build_stored_zip(&[("mzpeak_index.json", big_manifest.as_bytes())]),
    )
    .unwrap();

    let mut cfg = SearchConfig::new("hit", vec![mzpeak_path]);
    cfg.max_archive_member_size = Some(512);
    cfg.threads = 1;
    let evs = collect_events(&cfg);

    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::MemberTooLarge),
                ..
            }
        )),
        "oversized mzpeak_index.json must emit WarningCode::MemberTooLarge instead of being silently dropped: {evs:?}"
    );
}

#[test]
fn archive_and_mcp_virtual_path_reject_nul_bytes() {
    // 1. Container/archive member normalizer must reject NUL bytes
    assert_eq!(
        normalize_archive_member("evil\0name.csv"),
        None,
        "normalize_archive_member must reject embedded NUL bytes"
    );
    assert_eq!(
        normalize_container_table("group/bad\0ds"),
        None,
        "normalize_container_table must reject embedded NUL bytes"
    );

    // 2. MCP resolve_confined_paths must reject virtual paths containing NUL bytes
    let ws = tempdir().unwrap();
    fs::write(
        ws.path().join("bundle.zip"),
        build_stored_zip(&[("a.csv", b"k\nv\n")]),
    )
    .unwrap();

    let reqs = vec![mcp_tool_call(
        1,
        "search",
        json!({ "pattern": "v", "paths": ["bundle.zip!/a.csv\u{0000}evil"] }),
    )];
    let resps = send_mcp_requests(vec![ws.path().to_path_buf()], &reqs);
    assert_eq!(
        resps[0]["result"]["isError"], true,
        "MCP must reject virtual archive path containing NUL byte, got: {}",
        resps[0]
    );
}

// ============================================================================
// FOCUS AREA 3: MCP SERVER (DEFENDED INVARIANTS + BUG REPROS)
// ============================================================================

#[test]
fn mcp_confinement_blocks_symlinks_traversal_prefix_collision_virtual_escape_and_nul() {
    let parent = tempdir().unwrap();
    let root = parent.path().join("root");
    let root2 = parent.path().join("root2"); // Sibling prefix collision: `/tmp/.../root` vs `/tmp/.../root2`
    let outside = parent.path().join("outside");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::create_dir_all(&root2).unwrap();
    fs::create_dir_all(&outside).unwrap();

    fs::write(root.join("ok.csv"), "k\ninside_ok\n").unwrap();
    fs::write(
        root.join("inside.zip"),
        build_stored_zip(&[("a.csv", b"k\ninside_zip\n")]),
    )
    .unwrap();
    fs::write(root2.join("sibling.csv"), "k\nsibling_secret\n").unwrap();
    fs::write(outside.join("secret.csv"), "k\noutside_secret\n").unwrap();
    fs::write(
        outside.join("secret.zip"),
        build_stored_zip(&[("s.csv", b"k\noutside_zip_secret\n")]),
    )
    .unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(outside.join("secret.csv"), root.join("link_file.csv")).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link_dir")).unwrap();
        std::os::unix::fs::symlink(outside.join("secret.zip"), root.join("link_archive.zip"))
            .unwrap();
    }

    let sibling_abs = root2.join("sibling.csv").to_string_lossy().into_owned();
    let outside_abs = outside.join("secret.csv").to_string_lossy().into_owned();
    let outside_zip_vpath = format!("{}!/s.csv", outside.join("secret.zip").display());
    let root_dotdot_escape = format!("{}/../outside/secret.csv", root.display());

    let mut blocked_paths = vec![
        sibling_abs,
        outside_abs,
        outside_zip_vpath,
        root_dotdot_escape,
        "../outside/secret.csv".to_owned(),
        "sub/../../outside/secret.csv".to_owned(),
        "../root2/sibling.csv".to_owned(),
        "../outside/secret.zip!/s.csv".to_owned(),
        "inside.zip!/../outside/secret.csv".to_owned(),
        "inside.zip!/sub/../../secret.csv".to_owned(),
        "ok.csv\0evil".to_owned(),
    ];
    #[cfg(unix)]
    {
        blocked_paths.push("link_file.csv".to_owned());
        blocked_paths.push("link_dir".to_owned());
        blocked_paths.push("link_dir/secret.csv".to_owned());
        blocked_paths.push("link_archive.zip".to_owned());
        blocked_paths.push("link_archive.zip!/s.csv".to_owned());
        blocked_paths.push("link_dir/secret.zip!/s.csv".to_owned());
    }

    let mut reqs = Vec::new();
    for (idx, p) in blocked_paths.iter().enumerate() {
        reqs.push(mcp_tool_call(
            (idx + 1) as i64,
            "search",
            json!({ "pattern": "secret", "paths": [p] }),
        ));
    }
    // Also verify default directory walk (omitted `paths`) does NOT follow symlinks outside root
    let walk_id = (blocked_paths.len() + 1) as i64;
    reqs.push(mcp_tool_call(
        walk_id,
        "search",
        json!({ "pattern": "secret", "search_zip": true }),
    ));

    let resps = send_mcp_requests(vec![root], &reqs);
    assert_eq!(resps.len(), reqs.len());

    for (idx, p) in blocked_paths.iter().enumerate() {
        assert_eq!(
            resps[idx]["result"]["isError"], true,
            "path {p:?} must be rejected by MCP confinement, got: {}",
            resps[idx]
        );
    }

    let walk_text = resps.last().unwrap()["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        !walk_text.contains("outside_secret")
            && !walk_text.contains("outside_zip_secret")
            && !walk_text.contains("sibling_secret"),
        "default MCP directory walk must not follow symlinks or escape root: {walk_text}"
    );
}

#[test]
fn mcp_malformed_oversized_and_edge_jsonrpc_messages_never_panic() {
    let ws = tempdir().unwrap();
    fs::write(ws.path().join("a.csv"), "id,name\n1,alice\n").unwrap();

    let huge_pattern = "a".repeat(256 * 1024); // 256 KiB JSON-RPC line
    let reqs = vec![
        "".to_owned(),
        "   \t  ".to_owned(),
        "{broken json".to_owned(),
        "null".to_owned(),
        "123".to_owned(),
        "[]".to_owned(),
        r#"{"jsonrpc":"2.0","id":1}"#.to_owned(), // missing method -> -32600
        r#"{"jsonrpc":"2.0","id":2,"method":42}"#.to_owned(), // non-string method -> -32600
        r#"{"jsonrpc":"2.0","id":3,"method":"nope"}"#.to_owned(), // unknown -> -32601
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":"bad"}"#.to_owned(), // -32602
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"search","arguments":"bad"}}"#.to_owned(),
        mcp_tool_call(6, "search", json!({ "pattern": huge_pattern })),
        mcp_tool_call(7, "catalog", json!({ "max_columns_per_table": 0 })),
        mcp_tool_call(8, "head", json!({ "limit": -5 })),
        mcp_tool_call(9, "head", json!({ "limit": 0, "max_columns": 0, "max_tables": 0 })),
        mcp_tool_call(10, "search", json!({ "pattern": "alice", "max_depth": u64::MAX })),
        mcp_tool_call(11, "where", json!({ "clauses": [] })),
        mcp_tool_call(12, "search", json!({ "pattern": "[unclosed_regex" })),
        mcp_tool_call(13, "search", json!({ "pattern": "alice", "paths": [""] })),
        json!({ "jsonrpc": "2.0", "id": 14, "method": "ping" }).to_string(),
    ];

    let resps = send_mcp_requests(vec![ws.path().to_path_buf()], &reqs);
    // Verify error codes and that server stayed alive through ping id=14
    assert!(
        resps.iter().any(|r| r["error"]["code"] == -32700),
        "expected -32700 parse error"
    );
    assert!(
        resps
            .iter()
            .any(|r| r["id"] == 1 && r["error"]["code"] == -32600),
        "expected -32600 missing method"
    );
    assert!(
        resps
            .iter()
            .any(|r| r["id"] == 2 && r["error"]["code"] == -32600),
        "expected -32600 non-string method"
    );
    assert!(
        resps
            .iter()
            .any(|r| r["id"] == 3 && r["error"]["code"] == -32601),
        "expected -32601 unknown method"
    );
    assert!(
        resps
            .iter()
            .any(|r| r["id"] == 4 && r["error"]["code"] == -32602),
        "expected -32602 invalid params"
    );
    for err_id in [5, 7, 8, 11, 12, 13] {
        assert!(
            resps
                .iter()
                .any(|r| r["id"] == err_id && r["result"]["isError"] == true),
            "expected isError=true for id={err_id}: {resps:?}"
        );
    }
    assert!(
        resps
            .iter()
            .any(|r| r["id"] == 14 && r["result"] == json!({})),
        "server must survive malformed messages and respond to final ping"
    );

    // Invalid UTF-8 bytes on stdin must return Err cleanly (never panic)
    let bad_utf8: &[u8] = b"\xff\xfe\xfd\n";
    let mut out = Vec::new();
    let res = run_mcp_server(
        vec![ws.path().to_path_buf()],
        Cursor::new(bad_utf8),
        &mut out,
    );
    assert!(res.is_err(), "non-UTF-8 stdin should return Err cleanly");
}

#[test]
fn mcp_dynamic_roots_rejects_bad_file_uris_and_non_local_hosts() {
    let fallback = tempdir().unwrap();
    fs::write(fallback.path().join("f.csv"), "k\nv\n").unwrap();

    let mut input = String::new();
    for line in [
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": { "roots": {} } }
        })
        .to_string(),
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string(),
        // Reply to server's dripgrep-roots-1 with invalid/hostile URIs only
        json!({
            "jsonrpc": "2.0",
            "id": "dripgrep-roots-1",
            "result": {
                "roots": [
                    { "uri": "http://example.com/data" },
                    { "uri": "file://evil.host/etc" },
                    { "uri": "file:///tmp/bad%ZZescape" },
                    { "uri": "file:///tmp/has%00nul" }
                ]
            }
        })
        .to_string(),
        mcp_tool_call(2, "catalog", json!({})),
    ] {
        input.push_str(&line);
        input.push('\n');
    }

    let mut out = Vec::new();
    run_mcp_server_with_policy(
        McpRootPolicy::Dynamic {
            fallback_cwd: fallback.path().to_path_buf(),
        },
        Cursor::new(input.into_bytes()),
        &mut out,
    )
    .unwrap();
    let resps: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let cat_resp = resps
        .iter()
        .find(|r| r["id"] == 2)
        .expect("catalog response");
    assert_eq!(
        cat_resp["result"]["isError"], true,
        "all-invalid dynamic roots must reject subsequent tool calls: {cat_resp}"
    );
}

#[test]
fn mcp_multibyte_utf8_search_truncation_preserves_utf8_and_avoids_orphan_headers() {
    let ws = tempdir().unwrap();

    // Generate 150 matching rows across 3 CSVs with 4-byte emoji payloads (~400 chars = 1600 B/row)
    // so total formatted output exceeds MAX_OUTPUT_BYTES (64 KiB) across file boundaries.
    let emoji_payload = "🦀".repeat(120); // 480 bytes per cell (< MAX_CELL_CHARS = 500)
    for file_idx in 0..3 {
        let mut csv = String::from("id,body\n");
        for row in 0..60 {
            csv.push_str(&format!("{row},hit_{file_idx}_{row}_{emoji_payload}\n"));
        }
        fs::write(ws.path().join(format!("f{file_idx}.csv")), csv).unwrap();
    }

    let reqs = vec![mcp_tool_call(
        1,
        "search",
        json!({
            "pattern": "hit_",
            "max_matches_per_file": 60,
            "max_total_matches": 200
        }),
    )];
    let resps = send_mcp_requests(vec![ws.path().to_path_buf()], &reqs);
    assert_eq!(resps[0]["result"]["isError"], false);
    let text = resps[0]["result"]["content"][0]["text"].as_str().unwrap();

    assert!(
        text.contains("[truncated at 65536 bytes"),
        "expected 64 KiB truncation banner"
    );
    // Body before the truncation banner must be strictly <= 65536 bytes and have no orphan header.
    let body = text.split("\n[truncated").next().unwrap();
    assert!(
        body.len() <= 65_536,
        "body length {} exceeded 65536 bytes",
        body.len()
    );
    let last_line = body.lines().last().unwrap_or("");
    assert!(
        last_line.starts_with("  row "),
        "last body line must be a match row, not an orphan file/table header: {last_line:?}"
    );
}

#[test]
fn mcp_head_and_catalog_avoid_orphan_header_on_wide_multibyte_table() {
    let ws = tempdir().unwrap();

    // 200 columns × 150 emoji (150 chars < MAX_HEAD_CELL_CHARS=200, 600 bytes/col => ~120 KiB
    // header line, exceeding MAX_OUTPUT_BYTES = 64 KiB on line 2 while line 1 is ~20 bytes).
    let col_unit = "🦀".repeat(145);
    let headers: Vec<String> = (0..200).map(|i| format!("c{i:03}_{col_unit}")).collect();
    let row: Vec<&str> = vec!["1"; 200];
    let csv = format!("{}\n{}\n", headers.join(","), row.join(","));
    fs::write(ws.path().join("wide.csv"), csv).unwrap();

    let reqs = vec![
        mcp_tool_call(1, "head", json!({ "max_columns": 200, "limit": 1 })),
        mcp_tool_call(2, "catalog", json!({})),
    ];
    let resps = send_mcp_requests(vec![ws.path().to_path_buf()], &reqs);

    let head_text = resps[0]["result"]["content"][0]["text"].as_str().unwrap();
    let head_body = head_text.split("\n[truncated").next().unwrap();
    assert!(
        head_body.lines().count() >= 2,
        "MCP head must not emit an orphan file header with zero column/row content; got body:\n{head_body:?}"
    );

    let cat_text = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    let cat_body = cat_text.split("\n[truncated").next().unwrap();
    assert!(
        cat_body.lines().count() >= 2,
        "MCP catalog must not emit an orphan file header with zero columns; got body:\n{cat_body:?}"
    );
}

#[test]
fn mcp_warnings_footer_respects_max_output_bytes_budget() {
    let ws = tempdir().unwrap();

    // Fill body near 64 KiB with matches...
    let mut csv = String::from("id,body\n");
    let pad = "m".repeat(450);
    for r in 0..160 {
        csv.push_str(&format!("{r},hit_{r}_{pad}\n"));
    }
    fs::write(ws.path().join("matches.csv"), csv).unwrap();

    // ...and add 10 corrupt parquet files in deep nested directories (long display paths) so
    // `format_warnings_footer` appends ~10+ KiB outside the 64 KiB budget.
    let seg = "d".repeat(120);
    let deep_dir = ws.path().join(&seg).join(&seg).join(&seg).join(&seg);
    fs::create_dir_all(&deep_dir).unwrap();
    for i in 0..10 {
        let name = format!("corrupt_file_{i:02}_{}.parquet", "p".repeat(120));
        fs::write(deep_dir.join(name), b"not parquet").unwrap();
    }

    let reqs = vec![mcp_tool_call(
        1,
        "search",
        json!({
            "pattern": "hit_",
            "max_matches_per_file": 200,
            "max_total_matches": 200
        }),
    )];
    let resps = send_mcp_requests(vec![ws.path().to_path_buf()], &reqs);
    assert_eq!(resps[0]["result"]["isError"], false);
    let text = resps[0]["result"]["content"][0]["text"].as_str().unwrap();

    assert!(
        text.len() <= 64 * 1024,
        "MCP tool response must stay within MAX_OUTPUT_BYTES (65536 B), got {} bytes",
        text.len()
    );
}

// ============================================================================
// FOCUS AREA 4: `--where` / MATCHER (DEFENDED INVARIANTS + BUG REPROS)
// ============================================================================

#[test]
fn where_numeric_extremes_nan_inf_signed_zero_and_null_semantics() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("i8c", DataType::Int8, true),
        Field::new("i64c", DataType::Int64, true),
        Field::new("u64c", DataType::UInt64, true),
        Field::new("f32c", DataType::Float32, true),
        Field::new("f64c", DataType::Float64, true),
        Field::new("boolc", DataType::Boolean, true),
        Field::new("strc", DataType::Utf8, true),
    ]));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int8Array::from(vec![
                Some(i8::MIN),
                Some(i8::MAX),
                None,
                Some(0),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(i64::MIN),
                Some(i64::MAX),
                None,
                Some(9_007_199_254_740_993), // 2^53 + 1
            ])),
            Arc::new(UInt64Array::from(vec![
                Some(0),
                Some(u64::MAX),
                None,
                Some(9_007_199_254_740_992), // 2^53
            ])),
            Arc::new(Float32Array::from(vec![
                Some(f32::NAN),
                Some(f32::INFINITY),
                None,
                Some(-0.0_f32),
            ])),
            Arc::new(Float64Array::from(vec![
                Some(f64::NAN),
                Some(f64::NEG_INFINITY),
                None,
                Some(-0.0_f64),
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(false),
            ])),
            Arc::new(StringArray::from(vec![
                Some("NaN"),
                Some("inf"),
                None,
                Some("null"),
            ])),
        ],
    )
    .unwrap();

    let run_where = |spec: &str| -> Vec<(u64, String, String)> {
        let pred = FieldPredicate::parse(spec, MatcherOptions::default()).unwrap();
        let mut hits = Vec::new();
        search_record_batch_where(
            Path::new("mem.parquet"),
            &batch,
            0,
            &[pred],
            &[],
            None,
            &mut |ev| {
                if let SearchEvent::Match {
                    kind:
                        MatchKind::Value {
                            row, column, value, ..
                        },
                    ..
                } = ev
                {
                    hits.push((row, column, value));
                }
            },
        );
        hits
    };

    // Exact boundary integers never overflow or collide
    assert_eq!(run_where(&format!("i8c:{}", i8::MIN)).len(), 1);
    assert_eq!(run_where(&format!("i8c:{}", i8::MAX)).len(), 1);
    assert!(run_where("i8c:128").is_empty());
    assert!(run_where("i8c:-129").is_empty());
    assert_eq!(
        run_where(&format!("i64c:{}", i64::MIN)),
        vec![(0, "i64c".into(), i64::MIN.to_string())]
    );
    assert_eq!(
        run_where(&format!("i64c:{}", i64::MAX)),
        vec![(1, "i64c".into(), i64::MAX.to_string())]
    );
    assert_eq!(
        run_where(&format!("u64c:{}", u64::MAX)),
        vec![(1, "u64c".into(), u64::MAX.to_string())]
    );
    assert!(run_where("u64c:-1").is_empty());

    // 2^53 vs 2^53 + 1 must stay distinct in Int64/UInt64
    assert!(run_where("i64c:9007199254740992").is_empty());
    assert_eq!(run_where("i64c:9007199254740993").len(), 1);
    assert!(run_where("u64c:9007199254740993").is_empty());
    assert_eq!(run_where("u64c:9007199254740992").len(), 1);

    // NaN and +/-Infinity never match float columns, even when querying "NaN" / "inf" / "-inf"
    assert!(run_where("f32c:NaN").is_empty());
    assert!(run_where("f64c:NaN").is_empty());
    assert!(run_where("f32c:inf").is_empty());
    assert!(run_where("f64c:-inf").is_empty());
    assert!(run_where("f64c:Infinity").is_empty());

    // But literal strings "NaN" / "inf" / "null" still match Utf8 columns (and never match NULL row 2)
    assert_eq!(
        run_where("strc:NaN"),
        vec![(0, "strc".into(), "NaN".into())]
    );
    assert_eq!(
        run_where("strc:inf"),
        vec![(1, "strc".into(), "inf".into())]
    );
    assert_eq!(
        run_where("strc:null"),
        vec![(3, "strc".into(), "null".into())]
    );

    // -0.0 == 0.0 per IEEE 754
    assert_eq!(run_where("f32c:0.0").len(), 1);
    assert_eq!(run_where("f64c:0").len(), 1);

    // Row 2 is NULL across every column: must NEVER match wildcard "*", "", "0", "false", or "null"
    for spec in ["*:*", "*:", "*:0", "*:false", "*:null"] {
        let hits = run_where(spec);
        assert!(
            !hits.iter().any(|(row, _, _)| *row == 2),
            "NULL row 2 must never match --where {spec}: {hits:?}"
        );
    }

    // Also verify Parquet round-trip with row-group statistics pruning on i64::MIN/MAX & u64::MAX
    let dir = tempdir().unwrap();
    let pq = dir.path().join("extremes.parquet");
    write_parquet(&pq, &batch);
    let evs = collect_events(&SearchConfig::new_where(
        vec![format!("i64c:{}", i64::MIN)],
        vec![pq.clone()],
    ));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { row: 0, .. },
            ..
        }
    )));
    let evs_u64 = collect_events(&SearchConfig::new_where(
        vec![format!("u64c:{}", u64::MAX)],
        vec![pq],
    ));
    assert!(evs_u64.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { row: 1, .. },
            ..
        }
    )));
}

#[test]
fn where_and_matcher_deeply_nested_json_and_tricky_globs_and_regexes() {
    let dir = tempdir().unwrap();

    // 1. Deeply nested JSON (depth 70 > default 64 -> DepthTruncated; depth 200 -> serde_json
    //    recursion limit returns non-fatal Warning, never stack overflow).
    let make_nested_json = |depth: usize| -> String {
        let mut s = String::new();
        for _ in 0..depth {
            s.push_str(r#"{"a":"#);
        }
        s.push_str(r#""deep_val""#);
        for _ in 0..depth {
            s.push('}');
        }
        s.push('\n');
        s
    };

    let p70 = dir.path().join("depth70.jsonl");
    fs::write(&p70, make_nested_json(70)).unwrap();
    let evs70 = collect_events(&SearchConfig::new_where(
        vec!["*:deep_val".to_owned()],
        vec![p70.clone()],
    ));
    assert!(
        evs70.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::DepthTruncated),
                ..
            }
        )),
        "expected DepthTruncated warning at depth 70: {evs70:?}"
    );
    let mut cfg70_deep = SearchConfig::new_where(vec!["*:deep_val".to_owned()], vec![p70]);
    cfg70_deep.max_field_depth = Some(80);
    let evs70_ok = collect_events(&cfg70_deep);
    assert!(
        evs70_ok.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { kind: MatchKind::Value { value, .. }, .. } if value == "deep_val"
        )),
        "raising max_field_depth=80 should reach depth-70 value: {evs70_ok:?}"
    );

    let p200 = dir.path().join("depth200.jsonl");
    fs::write(&p200, make_nested_json(200)).unwrap();
    let evs200 = collect_events(&SearchConfig::new("deep_val", vec![p200]));
    assert!(
        evs200
            .iter()
            .any(|ev| matches!(ev, SearchEvent::Warning { .. })),
        "depth-200 JSON should hit recursion limit cleanly as Warning (no stack overflow): {evs200:?}"
    );

    // 2. Tricky column globs: array wildcard `[]`, invalid unclosed `[`, brace alternation
    let arr_pred =
        FieldPredicate::parse("tags[].items[].id:42", MatcherOptions::default()).unwrap();
    assert!(arr_pred.matches_column("tags[].items[].id"));
    assert!(!arr_pred.matches_column("tags.items.id"));
    assert!(FieldPredicate::parse("bad[col:1", MatcherOptions::default()).is_err());
    assert!(FieldPredicate::parse(":1", MatcherOptions::default()).is_err());
    assert!(FieldPredicate::parse("nocolon", MatcherOptions::default()).is_err());
    assert!(ColumnFilter::new(&["bad[glob".to_owned()], &[]).is_err());
    assert!(TableFilter::new(&["bad[glob".to_owned()]).is_err());

    // 3. ReDoS-resistance, oversized regex limit, word_regexp alternation, fixed_strings, smart_case
    let redos = Matcher::new(r"(a+)+$", MatcherOptions::default()).unwrap();
    let start = Instant::now();
    assert!(!redos.is_match(&format!("{}!", "a".repeat(5000))));
    assert!(
        start.elapsed() < Duration::from_millis(200),
        "linear-time regex engine must resist catastrophic backtracking"
    );

    assert!(
        Matcher::new(r"a{10000000}", MatcherOptions::default()).is_err(),
        "oversized regex compilation must fail cleanly with Err"
    );

    let word_alt = Matcher::new(
        "foo|bar",
        MatcherOptions {
            word_regexp: true,
            ..MatcherOptions::default()
        },
    )
    .unwrap();
    assert!(word_alt.is_match("say bar now"));
    assert!(!word_alt.is_match("foobar"));
    assert!(!word_alt.is_match("barista"));

    let fixed_meta = Matcher::new(
        r".*+?()[]{}|^$\",
        MatcherOptions {
            fixed_strings: true,
            ..MatcherOptions::default()
        },
    )
    .unwrap();
    assert!(fixed_meta.is_match(r"prefix .*+?()[]{}|^$\ suffix"));
    assert!(!fixed_meta.is_match("anything else"));

    let smart_unicode = Matcher::new(
        "äpfel",
        MatcherOptions {
            smart_case: true,
            ..MatcherOptions::default()
        },
    )
    .unwrap();
    assert!(smart_unicode.is_match("ÄPFEL"));

    // Empty pattern must not loop infinitely
    let empty_m = Matcher::new("", MatcherOptions::default()).unwrap();
    let spans = empty_m.find_spans("abc");
    assert_eq!(spans.len(), 4);
}

#[test]
fn where_f32_overflow_does_not_match_infinity() {
    // 1. Flat Float32 column
    let schema = Arc::new(Schema::new(vec![
        Field::new("f32_flat", DataType::Float32, true),
        Field::new(
            "nested",
            DataType::Struct(Fields::from(vec![Field::new(
                "f32_inner",
                DataType::Float32,
                true,
            )])),
            true,
        ),
    ]));
    let f32_col = Arc::new(Float32Array::from(vec![
        Some(f32::INFINITY),
        Some(f32::NEG_INFINITY),
        Some(1.5),
    ]));
    let nested_col = Arc::new(StructArray::new(
        Fields::from(vec![Field::new("f32_inner", DataType::Float32, true)]),
        vec![f32_col.clone() as ArrayRef],
        None,
    ));
    let batch = RecordBatch::try_new(schema, vec![f32_col, nested_col]).unwrap();

    for spec in [
        "f32_flat:1e300",
        "f32_flat:-1e300",
        "nested.f32_inner:1e300",
        "nested.f32_inner:-1e300",
    ] {
        let pred = FieldPredicate::parse(spec, MatcherOptions::default()).unwrap();
        let mut hits = Vec::new();
        search_record_batch_where(
            Path::new("inf.parquet"),
            &batch,
            0,
            &[pred],
            &[],
            None,
            &mut |ev| {
                if let SearchEvent::Match { .. } = ev {
                    hits.push(ev);
                }
            },
        );
        assert!(
            hits.is_empty(),
            "finite f64 predicate {spec:?} must NOT falsely match +/-Infinity in Float32 column: {hits:?}"
        );
    }

    // 2. Also verify through full Parquet search pipeline (with row-group pruning)
    let dir = tempdir().unwrap();
    let pq = dir.path().join("f32_inf.parquet");
    write_parquet(&pq, &batch);
    let evs = collect_events(&SearchConfig::new_where(
        vec!["f32_flat:1e300".to_owned()],
        vec![pq],
    ));
    assert!(
        !evs.iter().any(|ev| matches!(ev, SearchEvent::Match { .. })),
        "Parquet --where f32_flat:1e300 must not match +Infinity: {evs:?}"
    );
}

#[test]
fn where_matches_text_cell_preserves_precision_on_large_integers_and_decimal128() {
    // 1. Direct `matches_text_cell` precision-loss collisions
    let pred_i64_min =
        FieldPredicate::parse(&format!("id:{}", i64::MIN), MatcherOptions::default()).unwrap();
    assert!(
        !pred_i64_min.matches_text_cell("-9223372036854775809"),
        "i64::MIN (-9223372036854775808) must NOT match i64::MIN - 1 (-9223372036854775809)"
    );

    let pred_u64_over =
        FieldPredicate::parse("id:18446744073709551616", MatcherOptions::default()).unwrap();
    assert!(
        !pred_u64_over.matches_text_cell("18446744073709551617"),
        "2^64 (18446744073709551616) must NOT match 2^64 + 1 (18446744073709551617)"
    );

    // 2. End-to-end on Arrow Decimal128(38, 0) via `search_record_batch_where`
    let schema = Arc::new(Schema::new(vec![Field::new(
        "dec_id",
        DataType::Decimal128(38, 0),
        false,
    )]));
    let dec_arr = Decimal128Array::from(vec![
        18_446_744_073_709_551_616_i128,
        18_446_744_073_709_551_617_i128,
    ])
    .with_precision_and_scale(38, 0)
    .unwrap();
    let batch = RecordBatch::try_new(schema, vec![Arc::new(dec_arr)]).unwrap();
    let mut matched_rows = Vec::new();
    let pred_dec =
        FieldPredicate::parse("dec_id:18446744073709551616", MatcherOptions::default()).unwrap();
    search_record_batch_where(
        Path::new("dec.parquet"),
        &batch,
        0,
        &[pred_dec],
        &[],
        None,
        &mut |ev| {
            if let SearchEvent::Match {
                kind: MatchKind::Value { row, .. },
                ..
            } = ev
            {
                matched_rows.push(row);
            }
        },
    );
    assert_eq!(
        matched_rows,
        vec![0],
        "Decimal128(38,0) query for 2^64 must match ONLY row 0, not row 1 (2^64 + 1)"
    );

    // 3. End-to-end on CSV file
    let dir = tempdir().unwrap();
    let csv = dir.path().join("big_ids.csv");
    fs::write(
        &csv,
        "id\n18446744073709551616\n18446744073709551617\n-9223372036854775808\n-9223372036854775809\n",
    )
    .unwrap();
    let csv_evs = collect_events(&SearchConfig::new_where(
        vec!["id:18446744073709551616".to_owned()],
        vec![csv],
    ));
    let csv_rows: Vec<u64> = csv_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { row, .. },
                ..
            } => Some(*row),
            _ => None,
        })
        .collect();
    assert_eq!(
        csv_rows,
        vec![0],
        "CSV --where id:18446744073709551616 must match ONLY row 0"
    );
}
