# Third-Party Notices

`dripgrep` incorporates or links third-party open-source software components. The notices and license attributions for the primary components are included below.

---

## Apache Arrow & Apache Parquet (`arrow-rs`)

`arrow-array`, `arrow-cast`, `arrow-ipc`, `arrow-schema`, and `parquet` are licensed under the **Apache License, Version 2.0** (with `arrow-array` dual-licensed `Apache-2.0 AND MIT`).

### Upstream `NOTICE.txt` (reproduced per Apache-2.0 Section 4(d))

```text
Apache Arrow
Copyright 2016-2026 The Apache Software Foundation

This product includes software developed at
The Apache Software Foundation (http://www.apache.org/).

This product includes software from the chronoutil crate (MIT)
 * Copyright (c) 2020-2022 Oliver Margetts
 * https://github.com/olliemath/chronoutil

This product includes software from the compact-thrift project (Apache 2.0)
 * Copyright Jörn Horstmann
 * https://github.com/jhorstmann/compact-thrift
```

Apache Arrow®, Apache Parquet®, and Apache® are registered trademarks or trademarks of the Apache Software Foundation.

---

## DuckDB (`duckdb` / `libduckdb-sys`)

* **License:** MIT License
* **Copyright:** Copyright (c) 2018-2026 Stichting DuckDB Foundation / DuckDB Contributors
* **Source:** https://github.com/duckdb/duckdb and https://github.com/duckdb/duckdb-rs

---

## `ripgrep` Ecosystem Crates (`ignore`, `globset`, `csv`)

`dripgrep` directly uses `ignore`, `globset`, and `csv` from Andrew Gallant (`BurntSushi`) and follows `ripgrep`'s CLI design, exit codes, and streaming `--json` event model.

* **License:** Unlicense OR MIT
* **Copyright:** Copyright (c) Andrew Gallant
* **Source:** https://github.com/BurntSushi/ripgrep and https://github.com/BurntSushi/rust-csv

---

## SQLite (`rusqlite` / `libsqlite3-sys`)

* **`rusqlite` License:** MIT License (Copyright (c) 2014-2026 The rusqlite developers)
* **SQLite Core:** Dedicated to the Public Domain (https://www.sqlite.org/copyright.html)
* **Source:** https://github.com/rusqlite/rusqlite

---

## `calamine` (Excel `.xlsx` Reader)

* **License:** MIT License
* **Copyright:** Copyright (c) Johann Tuffe (`tafia`) and calamine contributors
* **Source:** https://github.com/tafia/calamine

---

## `msoffice-crypto` (OOXML Encryption / Decryption)

* **License:** MIT OR Apache-2.0
* **Copyright:** Copyright (c) 2026 Slurp9187
* **Source:** https://github.com/Slurp9187/msoffice-crypto
* **Upstream notice:** Incorporates derivations from `herumi/msoffice` (BSD 3-Clause License, Copyright (c) 2007-2015 Cybozu Labs, Inc.) and references `msoffcrypto-tool` / `office-crypto` (MIT License).

---

## `hdf5-pure` (Pure-Rust HDF5 Reader)

* **License:** MIT OR Apache-2.0
* **Source:** https://crates.io/crates/hdf5-pure

---

## Additional Core Rust Dependencies

* **`bzip2` / `libbz2-rs-sys`** — MIT OR Apache-2.0 / Zlib (https://github.com/trifectatechfoundation/bzip2-rs)
* **`clap`** — MIT OR Apache-2.0 (https://github.com/clap-rs/clap)
* **`flate2`** — MIT OR Apache-2.0 (https://github.com/rust-lang/flate2-rs)
* **`lzma-rust2`** — Apache-2.0 (https://github.com/hasenbanck/lzma-rust2)
* **`regex`** — MIT OR Apache-2.0 (https://github.com/rust-lang/regex)
* **`serde` / `serde_json`** — MIT OR Apache-2.0 (https://github.com/serde-rs/serde)
* **`sevenz-rust2`** — Apache-2.0 (https://github.com/hasenbanck/sevenz-rust)
* **`tar`** — MIT OR Apache-2.0 (https://github.com/alexcrichton/tar-rs)
* **`thiserror`** — MIT OR Apache-2.0 (https://github.com/dtolnay/thiserror)
* **`zip`** — MIT (https://github.com/zip-rs/zip2)
* **`zstd`** — MIT (https://github.com/gyscos/zstd-rs)
