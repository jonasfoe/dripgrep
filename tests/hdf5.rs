#![allow(unused_imports)]

mod common;
use common::*;

fn build_anndata_sample_bytes() -> Vec<u8> {
    use hdf5_pure::{AttrValue, DeflateLevel, FileBuilder};

    let mut fb = FileBuilder::new();
    fb.set_attr("title", AttrValue::VarLenString("PBMC Atlas".to_owned()));

    fb.create_group_with("obs", |obs| {
        obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        obs.set_attr("_index", AttrValue::String("_index".to_owned()));
        obs.set_attr(
            "column-order",
            AttrValue::StringArray(vec![
                "sample_id".to_owned(),
                "cell_type".to_owned(),
                "legacy_cluster".to_owned(),
                "n_genes".to_owned(),
            ]),
        );
        obs.create_dataset("_index")
            .with_vlen_strings(&["cell_1", "cell_2", "cell_3"]);
        obs.create_dataset("sample_id")
            .with_vlen_strings(&["s1_berlin", "s2_munich", "s3_berlin"])
            .with_chunks(&[2])
            .with_deflate(DeflateLevel::try_from(6u8).unwrap());
        obs.create_dataset("n_genes")
            .with_data(&[1200i32, 1500, 900])
            .with_chunks(&[2])
            .with_lzf();
        obs.create_group_with("cell_type", |ct| {
            ct.set_attr("encoding-type", AttrValue::String("categorical".to_owned()));
            ct.create_dataset("categories")
                .with_vlen_strings(&["T-cell", "B-cell", "NK-cell"]);
            ct.create_dataset("codes").with_data(&[0i8, 1, -1]);
            Ok(())
        })?;
        obs.create_group_with("__categories", |lc| {
            lc.create_dataset("legacy_cluster")
                .with_strings(&["C0_alpha", "C1_beta"])?;
            Ok(())
        })?;
        obs.create_dataset("legacy_cluster")
            .with_data(&[0i32, 1, 0]);
        Ok(())
    })
    .unwrap();

    fb.create_group_with("var", |var| {
        var.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        var.set_attr("_index", AttrValue::String("_index".to_owned()));
        var.create_dataset("_index")
            .with_vlen_strings(&["CD3D", "MS4A1"]);
        var.create_dataset("gene_symbol")
            .with_strings(&["CD3D_T", "MS4A1_B"])?;
        Ok(())
    })
    .unwrap();

    fb.create_dataset("X")
        .with_data(&[1.5f32, 2.5, 3.25, 4.75, 5.5, 6.25])
        .with_shape(&[3, 2]);

    fb.create_group_with("uns", |uns| {
        uns.set_attr("protocol", AttrValue::String("10x-v3-chemistry".to_owned()));
        Ok(())
    })
    .unwrap();

    fb.create_group_with("mod", |m| {
        m.create_group_with("rna", |rna| {
            rna.create_group_with("obs", |obs| {
                obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
                obs.create_dataset("_index")
                    .with_vlen_strings(&["rna_cell_1", "rna_cell_2"]);
                obs.create_dataset("assay")
                    .with_strings(&["scRNA-seq", "scRNA-seq"])?;
                Ok(())
            })?;
            Ok(())
        })?;
        Ok(())
    })
    .unwrap();

    fb.finish().unwrap()
}

fn build_compound_h5_bytes() -> Vec<u8> {
    use hdf5_pure::{
        CharacterSet, CompoundTypeBuilder, Datatype, FileBuilder, StringPadding, StringType,
    };

    let dt = CompoundTypeBuilder::new()
        .i64_field("id")
        .f64_field("score")
        .field(
            "label",
            Datatype::String(StringType::new(
                std::num::NonZeroU32::new(16).unwrap(),
                StringPadding::NullPad,
                CharacterSet::Utf8,
            )),
        )
        .build()
        .unwrap();

    let mut raw = Vec::new();
    let rows: &[(i64, f64, &str)] = &[(101, 4.5, "alpha_hit"), (202, 9.25, "beta_miss")];
    for &(id, score, label) in rows {
        raw.extend_from_slice(&id.to_le_bytes());
        raw.extend_from_slice(&score.to_le_bytes());
        let mut buf = [0u8; 16];
        let bytes = label.as_bytes();
        buf[..bytes.len()].copy_from_slice(bytes);
        raw.extend_from_slice(&buf);
    }

    let mut fb = FileBuilder::new();
    fb.create_dataset("events")
        .with_compound_data(Datatype::Compound(dt), raw, rows.len() as u64);
    fb.finish().unwrap()
}

#[test]
fn hdf5_anndata_search_schema_tables_metadata_values_and_filters() {
    let dir = tempdir().unwrap();
    let h5ad_path = dir.path().join("pbmc.h5ad");
    fs::write(&h5ad_path, build_anndata_sample_bytes()).unwrap();

    // Default value search finds categorical label, deflate string, legacy categorical, and nested mod/rna/obs
    let mut cfg = SearchConfig::new("T-cell|berlin|C1_beta|scRNA", vec![h5ad_path.clone()]);
    let evs = collect_events(&cfg);

    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, value, .. },
                ..
            } if t == "obs" && column == "cell_type" && value == "T-cell"
        )),
        "expected categorical value hit in obs.cell_type: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 2, column, value, .. },
                ..
            } if t == "obs" && column == "sample_id" && value == "s3_berlin"
        )),
        "expected deflate-chunked string hit in obs.sample_id: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, value, .. },
                ..
            } if t == "obs" && column == "legacy_cluster" && value == "C1_beta"
        )),
        "expected legacy __categories hit in obs.legacy_cluster: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { column, value, .. },
                ..
            } if t == "mod/rna/obs" && column == "assay" && value == "scRNA-seq"
        )),
        "expected nested mod/rna/obs hit: {evs:?}"
    );

    // Dense 2D matrix X values are skipped by default unless --all-types is set
    let default_num_cfg = SearchConfig::new("4\\.75|1500", vec![h5ad_path.clone()]);
    let default_num_evs = collect_events(&default_num_cfg);
    assert!(
        !default_num_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { .. },
                ..
            }
        )),
        "numeric matrix/column values should be skipped without --all-types: {default_num_evs:?}"
    );

    let mut all_types_cfg = SearchConfig::new("4\\.75|1500", vec![h5ad_path.clone()]);
    all_types_cfg.all_types = true;
    let all_types_evs = collect_events(&all_types_cfg);
    assert!(
        all_types_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { value, .. },
                ..
            } if t == "X" && value == "4.75"
        )),
        "expected 2D matrix X hit with --all-types: {all_types_evs:?}"
    );
    assert!(
        all_types_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, value, .. },
                ..
            } if t == "obs" && column == "n_genes" && value == "1500"
        )),
        "expected LZF-chunked i32 hit in obs.n_genes with --all-types: {all_types_evs:?}"
    );

    // Schema-only, tables-only, and metadata-only scopes
    let mut schema_cfg = SearchConfig::new("cell_type|gene_symbol", vec![h5ad_path.clone()]);
    schema_cfg.scope = SearchScope::schema_only();
    let schema_evs = collect_events(&schema_cfg);
    assert!(
        schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if t == "obs" && column == "cell_type" && data_type == "categorical"
        )),
        "expected schema match for obs.cell_type: {schema_evs:?}"
    );
    assert!(
        schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Schema { column, .. },
                ..
            } if t == "var" && column == "gene_symbol"
        )),
        "expected schema match for var.gene_symbol: {schema_evs:?}"
    );

    let mut table_cfg = SearchConfig::new("mod/rna/obs|^X$", vec![h5ad_path.clone()]);
    table_cfg.scope = SearchScope::tables_only();
    let table_evs = collect_events(&table_cfg);
    assert!(
        table_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Table { object_type, .. },
                ..
            } if t == "mod/rna/obs" && object_type == "group"
        )),
        "expected group table match for mod/rna/obs: {table_evs:?}"
    );
    assert!(
        table_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Table { object_type, .. },
                ..
            } if t == "X" && object_type == "dataset"
        )),
        "expected dataset table match for X: {table_evs:?}"
    );

    let mut meta_cfg = SearchConfig::new("PBMC Atlas|10x-v3", vec![h5ad_path.clone()]);
    meta_cfg.scope = SearchScope::metadata_only();
    let meta_evs = collect_events(&meta_cfg);
    assert!(
        meta_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: None,
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if key == "title" && value == "PBMC Atlas"
        )),
        "expected root metadata match: {meta_evs:?}"
    );
    assert!(
        meta_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if t == "uns" && key == "protocol" && value == "10x-v3-chemistry"
        )),
        "expected uns group metadata match: {meta_evs:?}"
    );

    // Column filtering (-c / --icolumn)
    cfg.icolumns = vec!["CELL_TYPE".to_owned()];
    let filtered_evs = collect_events(&cfg);
    let value_cols: Vec<String> = filtered_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { column, .. },
                ..
            } => Some(column.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(value_cols, vec!["cell_type".to_owned()]);

    // Typed --where multi-predicate same-row AND + categorical/int matching
    let where_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--where",
            "cell_type:T-cell",
            "--where",
            "n_genes:1200",
            "--json",
            h5ad_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(where_out.status.success());
    let where_stdout = String::from_utf8(where_out.stdout).unwrap();
    assert!(where_stdout.contains("T-cell"));
    assert!(where_stdout.contains("1200"));
    assert!(!where_stdout.contains("B-cell"));

    // Typed --where zero-row skip when required column is missing or contradicts
    let zero_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--where",
            "cell_type:T-cell",
            "--where",
            "n_genes:1500",
            "--json",
            h5ad_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(zero_out.status.code(), Some(1));
    let zero_matches: Vec<Value> = String::from_utf8(zero_out.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["type"] == "match")
        .collect();
    assert!(
        zero_matches.is_empty(),
        "expected zero hits for non-matching row AND"
    );

    // -m limit + -j 1 vs -j 4 parity
    let mut lim_cfg = SearchConfig::new("berlin", vec![h5ad_path.clone()]);
    lim_cfg.max_count = Some(1);
    lim_cfg.threads = 1;
    let lim_j1 = collect_events(&lim_cfg);
    let j1_matches = lim_j1
        .iter()
        .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
        .count();
    assert_eq!(j1_matches, 1);

    let mut full_j1 = SearchConfig::new("T-cell|berlin|CD3D", vec![h5ad_path.clone()]);
    full_j1.threads = 1;
    let mut full_j4 = full_j1.clone();
    full_j4.threads = 4;
    assert_eq!(
        collect_events(&full_j1).len(),
        collect_events(&full_j4).len()
    );
}

#[test]
fn hdf5_compound_netcdf4_corrupt_and_zip_archive() {
    let dir = tempdir().unwrap();

    // 1. Compound dataset (.h5)
    let comp_path = dir.path().join("telemetry.h5");
    fs::write(&comp_path, build_compound_h5_bytes()).unwrap();

    let mut comp_schema = SearchConfig::new("score|label", vec![comp_path.clone()]);
    comp_schema.scope = SearchScope::schema_only();
    let comp_schema_evs = collect_events(&comp_schema);
    assert!(
        comp_schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if t == "events" && column == "score" && data_type == "float64"
        )),
        "expected compound schema match: {comp_schema_evs:?}"
    );

    let comp_where = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--where",
            "id:101",
            "--where",
            "label:alpha_hit",
            "--json",
            comp_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(comp_where.status.success());
    let comp_stdout = String::from_utf8(comp_where.stdout).unwrap();
    assert!(comp_stdout.contains("alpha_hit"));
    assert!(!comp_stdout.contains("beta_miss"));

    // 2. NetCDF-4 (HDF5 magic .nc) works; explicit NetCDF-3 emits UnsupportedFormat (never Corrupt)
    // and directory walk skips NetCDF-3 silently while recording it in discovery.skipped_unsupported.
    let nc4_path = dir.path().join("climate_v4.nc");
    fs::write(&nc4_path, build_anndata_sample_bytes()).unwrap();
    let nc3_path = dir.path().join("climate_v3.nc");
    fs::write(&nc3_path, b"CDF\x01\x00\x00\x00\x00classic_netcdf3_bytes").unwrap();

    let nc_evs = collect_events(&SearchConfig::new(
        "berlin",
        vec![nc4_path.clone(), nc3_path.clone()],
    ));
    assert!(
        nc_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, kind: MatchKind::Value { value, .. }, .. }
                if path == &nc4_path && value == "s1_berlin"
        )),
        "expected NetCDF-4 HDF5 match: {nc_evs:?}"
    );
    assert!(
        nc_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                path,
                code: Some(WarningCode::UnsupportedFormat),
                ..
            } if path == &nc3_path
        )),
        "explicit classic NetCDF-3 .nc should emit UnsupportedFormat warning: {nc_evs:?}"
    );
    assert!(
        !nc_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                path,
                code: Some(WarningCode::Corrupt),
                ..
            } if path == &nc3_path
        )),
        "classic NetCDF-3 .nc must not emit Corrupt warning: {nc_evs:?}"
    );

    let nc_dir = tempfile::tempdir().unwrap();
    fs::write(
        nc_dir.path().join("climate_v4.nc"),
        build_anndata_sample_bytes(),
    )
    .unwrap();
    fs::write(
        nc_dir.path().join("climate_v3.nc"),
        b"CDF\x01\x00\x00\x00\x00classic_netcdf3_bytes",
    )
    .unwrap();
    let nc_walk_cfg = SearchConfig::new("berlin", vec![nc_dir.path().to_path_buf()]);
    let mut nc_walk_evs = Vec::new();
    let nc_walk_sum = search_paths(&nc_walk_cfg, &mut |ev| nc_walk_evs.push(ev)).unwrap();
    assert_eq!(
        nc_walk_sum.warnings, 0,
        "directory walk should skip classic NetCDF-3 silently: {nc_walk_evs:?}"
    );
    assert_eq!(
        nc_walk_sum.discovery.skipped_unsupported.get(".nc"),
        Some(&1)
    );

    // 3. Corrupt .h5 emits non-fatal WarningCode::Corrupt
    let corrupt_path = dir.path().join("broken.h5");
    fs::write(&corrupt_path, b"not-an-hdf5-file-header").unwrap();
    let corrupt_evs = collect_events(&SearchConfig::new("anything", vec![corrupt_path]));
    assert!(
        corrupt_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::Corrupt),
                ..
            }
        )),
        "expected non-fatal WarningCode::Corrupt for broken .h5: {corrupt_evs:?}"
    );

    // 4. .h5ad inside a .zip archive (-t hdf5 / default search) preserves archive_path
    let zip_path = dir.path().join("bundle.zip");
    fs::write(
        &zip_path,
        build_stored_zip(&[("nested/experiment.h5ad", &build_anndata_sample_bytes())]),
    )
    .unwrap();
    let zip_evs = collect_events(&SearchConfig::new(
        "T-cell|PBMC Atlas",
        vec![zip_path.clone()],
    ));
    assert!(
        zip_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                table: Some(t),
                kind: MatchKind::Value { value, .. },
            } if path == &zip_path
                && archive_path == &vec!["nested/experiment.h5ad".to_owned()]
                && t == "obs"
                && value == "T-cell"
        )),
        "expected archived .h5ad value match with archive_path: {zip_evs:?}"
    );
    assert!(
        zip_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if path == &zip_path
                && archive_path == &vec!["nested/experiment.h5ad".to_owned()]
                && key == "title"
                && value == "PBMC Atlas"
        )),
        "expected archived .h5ad metadata match with archive_path: {zip_evs:?}"
    );
}

#[test]
fn hdf5_where_respects_schema_only() {
    let dir = tempdir().unwrap();
    let comp_path = dir.path().join("telemetry.h5");
    fs::write(&comp_path, build_compound_h5_bytes()).unwrap();

    let mut cfg = SearchConfig::new_where(vec!["id:101".to_owned()], vec![comp_path]);
    cfg.scope = SearchScope::schema_only();
    let evs = collect_events(&cfg);
    assert!(
        !evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { .. },
                ..
            }
        )),
        "HDF5 --where must respect --schema-only: {evs:?}"
    );
}

#[test]
fn hdf5_group_depth_cap_emits_depth_truncated_warning() {
    use hdf5_pure::{FileBuilder, GroupBuilder};

    fn add_nested(gb: &mut GroupBuilder, remaining: usize) -> Result<(), hdf5_pure::FormatError> {
        if remaining == 0 {
            gb.create_dataset("leaf")
                .with_vlen_strings(&["unreachable_deep"]);
            return Ok(());
        }
        gb.create_group_with(&format!("g{remaining}"), |sub| {
            add_nested(sub, remaining - 1)
        })
    }

    let mut fb = FileBuilder::new();
    fb.create_dataset("top").with_vlen_strings(&["shallow_hit"]);
    fb.create_group_with("root_g", |sub| add_nested(sub, 33))
        .unwrap();
    let bytes = fb.finish().unwrap();

    let dir = tempdir().unwrap();
    let h5_path = dir.path().join("deep_groups.h5");
    fs::write(&h5_path, bytes).unwrap();

    let evs = collect_events(&SearchConfig::new("shallow_hit", vec![h5_path.clone()]));
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                kind: MatchKind::Value { value, .. },
                ..
            } if path == &h5_path && value == "shallow_hit"
        )),
        "expected shallow dataset match: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                path,
                code: Some(WarningCode::DepthTruncated),
                message,
                ..
            } if path == &h5_path && message.contains("HDF5 groups")
        )),
        "expected DepthTruncated warning for >32 nested HDF5 groups: {evs:?}"
    );
}

#[test]
fn hdf5_compound_vlen_classifies_types_and_warns_without_silent_drop() {
    use hdf5_pure::{
        CharacterSet, CompoundTypeBuilder, Datatype, FileBuilder, FixedPointType, StringPadding,
        StringType, VariableLengthType,
    };

    let vlen_str_dt = Datatype::VariableLength(VariableLengthType::string(
        StringPadding::NullTerminate,
        CharacterSet::Utf8,
    ));
    let vlen_seq_dt = Datatype::VariableLength(VariableLengthType::sequence(Datatype::FixedPoint(
        FixedPointType::i32(),
    )));
    let dt = CompoundTypeBuilder::new()
        .i64_field("id")
        .field(
            "label",
            Datatype::String(StringType::new(
                std::num::NonZeroU32::new(16).unwrap(),
                StringPadding::NullPad,
                CharacterSet::Utf8,
            )),
        )
        .field("notes", vlen_str_dt)
        .field("tags", vlen_seq_dt)
        .build()
        .unwrap();

    // Fixed-width slots: 8 (i64) + 16 (fixed string) + 16 (vlen string ref) + 16 (vlen seq ref) = 56 bytes
    let mut record = vec![0u8; 56];
    record[0..8].copy_from_slice(&42i64.to_le_bytes());
    let label = b"alpha_hit";
    record[8..8 + label.len()].copy_from_slice(label);

    // hdf5-pure 0.49 rejects raw non-empty bytes for compounds containing VariableLength fields
    // without staged heap refs; emit a 0-row vlen compound OHDR, append the 1-row payload, and
    // patch Dataspace dim0 (0 -> 1) + Contiguous Data Layout (addr, size) + checksums.
    let mut fb = FileBuilder::new();
    fb.create_dataset("events")
        .with_compound_data(Datatype::Compound(dt), Vec::new(), 0);
    let mut bytes = fb.finish().unwrap();

    let payload_offset = bytes.len() as u64;
    let payload_len = record.len() as u64;
    bytes.extend_from_slice(&record);
    let eof_addr = bytes.len() as u64;

    let ds_ohdr = bytes
        .windows(4)
        .enumerate()
        .skip(4)
        .filter(|(_, w)| w == b"OHDR")
        .nth(1)
        .map(|(idx, _)| idx)
        .expect("locate dataset OHDR");
    // Walk dataset OHDR v2 messages to locate Dataspace (0x0001) and Data Layout (0x0008).
    let flags = bytes[ds_ohdr + 5];
    let mut pos = ds_ohdr + 6;
    if (flags & 0x20) != 0 {
        pos += 16;
    }
    if (flags & 0x10) != 0 {
        pos += 4;
    }
    let chunk0_size_len = 1usize << (flags & 0x03);
    let chunk0_size = match chunk0_size_len {
        1 => usize::from(bytes[pos]),
        2 => usize::from(u16::from_le_bytes(bytes[pos..pos + 2].try_into().unwrap())),
        4 => u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize,
        8 => u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap()) as usize,
        _ => unreachable!(),
    };
    let mut cur = pos + chunk0_size_len;
    let end = cur + chunk0_size;
    let attr_creation_order = (flags & 0x04) != 0;
    let mut patched_dim = false;
    let mut patched_layout = false;
    while cur + 4 <= end {
        let msg_type = bytes[cur];
        let msg_size = usize::from(u16::from_le_bytes(
            bytes[cur + 1..cur + 3].try_into().unwrap(),
        ));
        let body = cur + 4 + if attr_creation_order { 2 } else { 0 };
        if msg_type == 0x01 && msg_size >= 12 {
            // Dataspace v2: ver=2, rank=1, flags=0, type=1, dim0=0
            let dim_pos = body + 4;
            assert_eq!(&bytes[dim_pos..dim_pos + 8], &0u64.to_le_bytes());
            bytes[dim_pos..dim_pos + 8].copy_from_slice(&1u64.to_le_bytes());
            patched_dim = true;
        } else if msg_type == 0x08 && msg_size >= 18 {
            // Contiguous Data Layout v3/v4: ver, class=1, addr (8B), size (8B)
            assert_eq!(bytes[body + 1], 1, "expected contiguous layout");
            let addr_pos = body + 2;
            assert_eq!(&bytes[addr_pos..addr_pos + 8], &u64::MAX.to_le_bytes());
            bytes[addr_pos..addr_pos + 8].copy_from_slice(&payload_offset.to_le_bytes());
            bytes[addr_pos + 8..addr_pos + 16].copy_from_slice(&payload_len.to_le_bytes());
            patched_layout = true;
        }
        cur = body + msg_size;
    }
    assert!(patched_dim, "locate dataspace message");
    assert!(patched_layout, "locate contiguous layout message");

    repatch_v2_ohdr_checksum(&mut bytes, ds_ohdr);
    // Superblock v2/v3: EOF address at [28..36], checksum at [44..48]
    assert!(bytes[8] == 2 || bytes[8] == 3);
    bytes[28..36].copy_from_slice(&eof_addr.to_le_bytes());
    let sb_cksum = hdf5_lookup3(&bytes[..44]);
    bytes[44..48].copy_from_slice(&sb_cksum.to_le_bytes());

    let dir = tempdir().unwrap();
    let h5_path = dir.path().join("compound_vlen.h5");
    fs::write(&h5_path, bytes).unwrap();

    // 1. Schema search classifies vlen string as "string" and vlen sequence as "array"
    let mut schema_cfg = SearchConfig::new("notes|tags", vec![h5_path.clone()]);
    schema_cfg.scope = SearchScope::schema_only();
    let schema_evs = collect_events(&schema_cfg);
    assert!(
        schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if column == "notes" && data_type == "string"
        )),
        "expected vlen string schema type 'string': {schema_evs:?}"
    );
    assert!(
        schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if column == "tags" && data_type == "array"
        )),
        "expected vlen sequence schema type 'array': {schema_evs:?}"
    );

    // 2. Default pattern search still finds sibling fixed string and warns on notes (not tags)
    let default_evs = collect_events(&SearchConfig::new("alpha_hit", vec![h5_path.clone()]));
    assert!(
        default_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { column, value, .. },
                ..
            } if column == "label" && value == "alpha_hit"
        )),
        "expected sibling label match: {default_evs:?}"
    );
    assert!(
        default_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::UnsupportedFormat),
                message,
                ..
            } if message.contains("notes") && !message.contains("tags")
        )),
        "expected UnsupportedFormat warning for notes only by default: {default_evs:?}"
    );

    // 3. --all-types warns on both notes and tags
    let mut all_cfg = SearchConfig::new("alpha_hit", vec![h5_path.clone()]);
    all_cfg.all_types = true;
    let all_evs = collect_events(&all_cfg);
    assert!(
        all_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::UnsupportedFormat),
                message,
                ..
            } if message.contains("notes") && message.contains("tags")
        )),
        "expected UnsupportedFormat warning for both notes and tags with --all-types: {all_evs:?}"
    );

    // 4. --where notes:foo warns instead of silently dropping
    let where_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--where", "notes:foo", "--json", h5_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(where_out.status.code(), Some(1));
    let where_stdout = String::from_utf8(where_out.stdout).unwrap();
    assert!(
        where_stdout.contains("unsupported_format") && where_stdout.contains("notes"),
        "expected unsupported_format warning for --where notes:foo: {where_stdout}"
    );
}

fn hdf5_lookup3(data: &[u8]) -> u32 {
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

fn repatch_v2_ohdr_checksum(bytes: &mut [u8], ohdr_offset: usize) {
    assert_eq!(&bytes[ohdr_offset..ohdr_offset + 4], b"OHDR");
    let flags = bytes[ohdr_offset + 5];
    let mut pos = ohdr_offset + 6;
    if (flags & 0x20) != 0 {
        pos += 16;
    }
    if (flags & 0x10) != 0 {
        pos += 4;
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
    let cksum = hdf5_lookup3(&bytes[ohdr_offset..cksum_pos]);
    bytes[cksum_pos..cksum_pos + 4].copy_from_slice(&cksum.to_le_bytes());
}
