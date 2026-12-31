//! # genomicsqlite
//!
//! Genomics Extension for SQLite
//!
//! Installation & programming guide: [https://mlin.github.io/GenomicSQLite/](https://mlin.github.io/GenomicSQLite/)
use rusqlite::{params, Connection, LoadExtensionGuard, OpenFlags, Result};
use std::collections::HashMap;
use std::env;
#[cfg(feature = "bundle_libgenomicsqlite")]
use std::fs::File;
#[cfg(feature = "bundle_libgenomicsqlite")]
use std::io::prelude::*;
use std::path::Path;
use std::sync::Once;
use tempfile::TempDir;

/// JSON object for tuning options and reference-sequence metadata
/// (serde_json::Map). Keys serialize in insertion order (serde_json's
/// preserve_order feature): the meta_json text is stored verbatim in the
/// database, so its key order is part of the stored data.
pub type Object = serde_json::Map<String, serde_json::Value>;

/* Helper functions for bundling libgenomicsqlite.{so,dylib} into the compilation unit */

// extract slice into basename under a temp directory
#[cfg(feature = "bundle_libgenomicsqlite")]
fn extract_libgenomicsqlite_impl(
    bytes: &[u8],
    basename: &str,
) -> std::io::Result<(String, TempDir)> {
    let tmp = tempfile::tempdir()?;
    let libpath = match tmp.path().join(basename).to_str() {
        Some(p) => p.to_string(),
        None => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "tempdir",
            ))
        }
    };
    {
        let mut file = File::create(&libpath)?;
        file.write_all(bytes)?;
    }
    Ok((libpath, tmp))
}

#[cfg(feature = "bundle_libgenomicsqlite")]
fn extract_libgenomicsqlite(bytes: &[u8], filename: &str) -> (String, TempDir) {
    match extract_libgenomicsqlite_impl(bytes, filename) {
        Ok(ans) => ans,
        Err(_) => panic!("genomicsqlite: could not extract bundled libgenomicsqlite; check temporary space and permissions")
    }
}

// build.rs names the target-matched library in GENOMICSQLITE_BUNDLED_LIB.
// Embed it only when selected; other builds use an external library.

#[cfg(all(feature = "bundle_libgenomicsqlite", bundled_lib))]
fn bundle_libgenomicsqlite() -> Option<(String, TempDir)> {
    Some(extract_libgenomicsqlite(
        include_bytes!(concat!("../", env!("GENOMICSQLITE_BUNDLED_LIB"))),
        // Package paths include a target directory; extracted copies use the plain filename.
        env!("GENOMICSQLITE_BUNDLED_LIB")
            .rsplit('/')
            .next()
            .unwrap(),
    ))
}

// The complement of the bundled build above: the feature is off, or the
// compilation target is not one the release bundles. Fall back to the normal
// library search.
#[cfg(not(all(feature = "bundle_libgenomicsqlite", bundled_lib)))]
fn bundle_libgenomicsqlite() -> Option<(String, TempDir)> {
    None
}

// Serialize a JSON object to the text form taken by the extension's SQL
// functions. Serializing serde_json's own Map/Value tree cannot fail.
fn dump_json(obj: &Object) -> String {
    serde_json::to_string(obj).expect("JSON object serialization is infallible")
}

// helper for simple queries
fn query1str<P>(conn: &Connection, sql: &str, params: P) -> Result<String>
where
    P: rusqlite::Params,
{
    let ans: Result<String> = conn.query_row(sql, params, |row| row.get(0));
    ans
}

// The LIBGENOMICSQLITE override: set and nonempty (after trimming) wins;
// empty or whitespace-only means unset (selection policy: docs/bindings.md).
fn libgenomicsqlite_override(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

static START: Once = Once::new();

/// Open a [rusqlite::Connection] for a compressed database with the [ConnectionMethods] available.
///
/// # Arguments
///
/// * `path` - Database filename
/// * `flags` - SQLite open mode flags, as in [rusqlite::Connection::open_with_flags]
/// * `config` - [GenomicSQLite tuning options](https://mlin.github.io/GenomicSQLite/guide/#tuning-options),
///              as JSON keys & values; may be empty `Object::new()` to use defaults
///
/// # Examples
///
/// ```
/// use genomicsqlite::ConnectionMethods;
/// let conn = genomicsqlite::open(
///     "/tmp/rustdoc_example.genomicsqlite",
///     rusqlite::OpenFlags::SQLITE_OPEN_CREATE | rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
///     &genomicsqlite::Object::new()
/// );
/// println!("GenomicSQLite {}", conn.unwrap().genomicsqlite_version());
/// ```
pub fn open<P: AsRef<Path>>(path: P, flags: OpenFlags, config: &Object) -> Result<Connection> {
    // once: load libgenomicsqlite extension
    START.call_once(|| {
        let mut _tmpdir;
        // Decide where to load libgenomicsqlite from, remembering how it was
        // obtained, so a load failure can say exactly what was tried.
        let (libgenomicsqlite, libgenomicsqlite_source) =
            match libgenomicsqlite_override(env::var("LIBGENOMICSQLITE").ok()) {
            Some(v) => (v, "path from the LIBGENOMICSQLITE environment variable"),
            None => match bundle_libgenomicsqlite() {
                Some((ans, td)) => {
                    _tmpdir = td;
                    (ans, "copy bundled into the genomicsqlite crate")
                }
                None => (
                    "libgenomicsqlite".to_string(),
                    "bare library name, to be searched by the system loader \
                     (no bundled copy available for this target)",
                ),
            },
        };
        let memconn = Connection::open_in_memory().unwrap();
        unsafe {
            let _guard = LoadExtensionGuard::new(&memconn).unwrap();
            match memconn.load_extension(libgenomicsqlite.clone(), None::<&str>) {
                Err(err) => panic!(
                    "genomicsqlite: failed to load_extension(\"{}\") [{}]: {}\n\
                     genomicsqlite needs a loadable libgenomicsqlite shared library. To provide one:\n\
                     - set the LIBGENOMICSQLITE environment variable to the path of a locally built libgenomicsqlite, or\n\
                     - install libgenomicsqlite where the system library loader can find it.",
                    libgenomicsqlite, libgenomicsqlite_source, err
                ),
                Ok(()) => (),
            }
        }
    });

    // generate config & connection strings
    let memconn = Connection::open_in_memory().unwrap();
    let config_json_str = dump_json(config);
    let uri: String = query1str(
        &memconn,
        "SELECT genomicsqlite_uri(?,?)",
        params![path.as_ref().to_str().unwrap(), &config_json_str],
    )?;

    // open GenomicSQLite connection
    let conn = Connection::open_with_flags(uri, flags | OpenFlags::SQLITE_OPEN_URI)?;

    // generate and execute tuning SQL script
    let tuning_sql = query1str(
        &conn,
        "SELECT genomicsqlite_tuning_sql(?)",
        params![&config_json_str],
    )?;
    conn.execute_batch(&tuning_sql)?;

    Ok(conn)
}

/// Genomic reference sequence metadata
#[derive(Clone)]
pub struct RefSeq {
    pub rid: i64,
    pub name: String,
    pub length: i64,
    pub assembly: Option<String>,
    pub refget_id: Option<String>,
    pub meta_json: Object,
}

/// Methods for GenomicSQLite [rusqlite::Connection]s; see [Programming Guide](https://mlin.github.io/GenomicSQLite/guide/)
/// for each method's semantics. The methods can also be invoked on an open
/// [rusqlite::Transaction], via its implicit `Deref<Target=Connection>`.
pub trait ConnectionMethods {
    /// Get Genomics Extension version
    fn genomicsqlite_version(&self) -> String;

    /// Generate SQL command to attach another GenomicSQLite database to an existing connection
    fn genomicsqlite_attach_sql<P: AsRef<Path>>(
        &self,
        path: P,
        schema_name: &str,
        config: &Object,
    ) -> Result<String>;

    /// Generate SQL command to `VACUUM INTO` the database into a new file
    fn genomicsqlite_vacuum_into_sql<P: AsRef<Path>>(
        &self,
        path: P,
        config: &Object,
    ) -> Result<String>;

    /// Generate SQL script to create Genomic Range Index for a table
    fn create_genomic_range_index_sql(
        &self,
        table_name: &str,
        chromosome: &str,
        begin_pos: &str,
        end_pos: &str,
    ) -> Result<String>;
    fn create_genomic_range_index_sql_with_floor(
        &self,
        table_name: &str,
        chromosome: &str,
        begin_pos: &str,
        end_pos: &str,
        floor: i64,
    ) -> Result<String>;

    /// Generate SQL script to add a reference assembly to the stored metadata
    fn put_reference_assembly_sql(&self, assembly: &str) -> Result<String>;
    fn put_reference_assembly_sql_with_schema(
        &self,
        assembly: &str,
        schema: &str,
    ) -> Result<String>;

    /// Generate SQL script to add one reference sequence to the stored metadata. Set `rid: -1` to
    /// let the database generate a value.
    fn put_reference_sequence_sql(&self, refseq: &RefSeq) -> Result<String>;
    fn put_reference_sequence_sql_with_schema(
        &self,
        refseq: &RefSeq,
        schema: &str,
    ) -> Result<String>;

    /// Read the stored reference sequence metadata into a lookup table keyed by `rid`
    fn get_reference_sequences_by_rid(&self) -> Result<HashMap<i64, RefSeq>>;
    fn get_reference_sequences_by_rid_with_options(
        &self,
        assembly: Option<&str>,
        schema: Option<&str>,
    ) -> Result<HashMap<i64, RefSeq>>;

    /// Read the stored reference sequence metadata into a lookup table keyed by `name`
    fn get_reference_sequences_by_name(&self) -> Result<HashMap<String, RefSeq>>;
    fn get_reference_sequences_by_name_with_options(
        &self,
        assembly: Option<&str>,
        schema: Option<&str>,
    ) -> Result<HashMap<String, RefSeq>>;
}

impl ConnectionMethods for Connection {
    fn genomicsqlite_version(&self) -> String {
        query1str(self, "SELECT genomicsqlite_version()", []).unwrap()
    }

    fn genomicsqlite_attach_sql<P: AsRef<Path>>(
        &self,
        path: P,
        schema_name: &str,
        config: &Object,
    ) -> Result<String> {
        query1str(
            self,
            "SELECT genomicsqlite_attach_sql(?,?,?)",
            params![path.as_ref().to_str(), schema_name, dump_json(config)],
        )
    }

    fn genomicsqlite_vacuum_into_sql<P: AsRef<Path>>(
        &self,
        path: P,
        config: &Object,
    ) -> Result<String> {
        query1str(
            self,
            "SELECT genomicsqlite_vacuum_into_sql(?,?)",
            params![path.as_ref().to_str(), dump_json(config)],
        )
    }

    fn create_genomic_range_index_sql(
        &self,
        table_name: &str,
        chromosome: &str,
        begin_pos: &str,
        end_pos: &str,
    ) -> Result<String> {
        self.create_genomic_range_index_sql_with_floor(
            table_name, chromosome, begin_pos, end_pos, -1,
        )
    }

    fn create_genomic_range_index_sql_with_floor(
        &self,
        table_name: &str,
        chromosome: &str,
        begin_pos: &str,
        end_pos: &str,
        floor: i64,
    ) -> Result<String> {
        query1str(
            self,
            "SELECT create_genomic_range_index_sql(?,?,?,?,?)",
            params![table_name, chromosome, begin_pos, end_pos, floor],
        )
    }

    fn put_reference_assembly_sql(&self, assembly: &str) -> Result<String> {
        self.put_reference_assembly_sql_with_schema(assembly, "")
    }

    fn put_reference_assembly_sql_with_schema(
        &self,
        assembly: &str,
        schema: &str,
    ) -> Result<String> {
        query1str(
            self,
            "SELECT put_genomic_reference_assembly_sql(?,?)",
            params![assembly, schema],
        )
    }

    fn put_reference_sequence_sql(&self, refseq: &RefSeq) -> Result<String> {
        self.put_reference_sequence_sql_with_schema(refseq, "")
    }

    fn put_reference_sequence_sql_with_schema(
        &self,
        refseq: &RefSeq,
        schema: &str,
    ) -> Result<String> {
        query1str(
            self,
            "SELECT put_genomic_reference_sequence_sql(?,?,?,?,?,?,?)",
            params![
                refseq.name,
                refseq.length,
                refseq.assembly,
                refseq.refget_id,
                dump_json(&refseq.meta_json),
                refseq.rid,
                schema
            ],
        )
    }

    fn get_reference_sequences_by_rid(&self) -> Result<HashMap<i64, RefSeq>> {
        self.get_reference_sequences_by_rid_with_options(None, None)
    }

    fn get_reference_sequences_by_rid_with_options(
        &self,
        assembly: Option<&str>,
        schema: Option<&str>,
    ) -> Result<HashMap<i64, RefSeq>> {
        let sql = format!(
            "SELECT
                _gri_rid,
                gri_refseq_name, gri_refseq_length,
                gri_assembly, gri_refget_id,
                gri_refseq_meta_json
             FROM {}_gri_refseq{}",
            schema.map_or("".to_string(), |s| { s.to_string() + "." }),
            assembly.map_or("", |_| " WHERE gri_assembly = ?")
        );
        let mut stmt = self.prepare(&sql)?;
        let assembly_param = params![assembly];
        let refseqs = stmt.query_map(assembly.map_or(params![], |_| &assembly_param), |row| {
            let meta_json_str: String = row.get(5)?;
            Ok(RefSeq {
                rid: row.get(0)?,
                name: row.get(1)?,
                length: row.get(2)?,
                assembly: row.get(3)?,
                refget_id: row.get(4)?,
                meta_json: match serde_json::from_str::<serde_json::Value>(&meta_json_str) {
                    Ok(serde_json::Value::Object(obj)) => Ok(obj),
                    _ => Err(rusqlite::Error::ModuleError(
                        "genomicsqlite::get_reference_sequences_by_rid: invalid meta_json"
                            .to_string(),
                    )),
                }?,
            })
        })?;
        let mut ans = HashMap::new();
        for res in refseqs {
            let refseq = res?;
            ans.insert(refseq.rid, refseq);
        }
        Ok(ans)
    }

    fn get_reference_sequences_by_name(&self) -> Result<HashMap<String, RefSeq>> {
        self.get_reference_sequences_by_name_with_options(None, None)
    }

    fn get_reference_sequences_by_name_with_options(
        &self,
        assembly: Option<&str>,
        schema: Option<&str>,
    ) -> Result<HashMap<String, RefSeq>> {
        let mut ans = HashMap::new();
        for (_, refseq) in self
            .get_reference_sequences_by_rid_with_options(assembly, schema)?
            .drain()
        {
            if ans.contains_key(&refseq.name) {
                return Err(rusqlite::Error::ModuleError(
                    "genomicsqlite::get_reference_sequences_by_name: duplicate name; \
                     try filtering by assembly"
                        .to_string(),
                ));
            }
            ans.insert(refseq.name.clone(), refseq);
        }
        Ok(ans)
    }
}

#[cfg(test)]
mod tests {
    use super::ConnectionMethods;
    use rusqlite::OpenFlags;

    #[test]
    fn override_semantics() {
        // LIBGENOMICSQLITE: unset, empty, and whitespace-only all mean no
        // override; a nonempty value wins, trimmed (docs/bindings.md).
        assert_eq!(super::libgenomicsqlite_override(None), None);
        assert_eq!(super::libgenomicsqlite_override(Some(String::new())), None);
        assert_eq!(
            super::libgenomicsqlite_override(Some("  ".to_string())),
            None
        );
        assert_eq!(
            super::libgenomicsqlite_override(Some(" /x/libgenomicsqlite.so ".to_string())),
            Some("/x/libgenomicsqlite.so".to_string())
        );
    }

    #[test]
    fn json_object_key_order() {
        // Serialization must preserve insertion order (serde_json's
        // preserve_order feature): meta_json text is stored verbatim in
        // the database, so reordering keys would rewrite stored data.
        let mut obj = super::Object::new();
        obj.insert("b".to_string(), serde_json::Value::from(1));
        obj.insert("a".to_string(), serde_json::Value::from(2));
        assert_eq!(super::dump_json(&obj), "{\"b\":1,\"a\":2}");

        // and the order survives the parse path used for stored meta_json
        let back = match serde_json::from_str::<serde_json::Value>("{\"b\":1,\"a\":2}") {
            Ok(serde_json::Value::Object(obj)) => obj,
            _ => panic!("expected a JSON object"),
        };
        assert_eq!(super::dump_json(&back), "{\"b\":1,\"a\":2}");
    }

    #[test]
    fn smoke_test() {
        let dbfn = format!(
            "/tmp/genomicsqlite_rust_smoke_test.{}.db",
            uuid::Uuid::new_v4()
        );
        let mut config = super::Object::new();
        config.insert("threads".to_string(), serde_json::Value::from(3));
        let mut conn = super::open(
            dbfn,
            OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_READ_WRITE,
            &config,
        )
        .unwrap();

        // check that tuning SQL applied successfully
        let mut ans: i64 = conn
            .query_row("PRAGMA threads", [], |row| row.get(0))
            .unwrap();
        assert_eq!(ans, 3);

        // begin transaction
        {
            let txn = conn.transaction().unwrap();

            // load table & create GRI
            txn.execute_batch(
                "CREATE TABLE feature(rid INTEGER, beg INTEGER, end INTEGER);
                INSERT INTO feature VALUES(3, 12, 34);
                INSERT INTO feature VALUES(3, 0, 23);
                INSERT INTO feature VALUES(3, 34, 56)",
            )
            .unwrap();
            let gri_sql = txn
                .create_genomic_range_index_sql("feature", "rid", "beg", "end")
                .unwrap();
            txn.execute_batch(&gri_sql).unwrap();

            txn.commit().unwrap();
        }

        // GRI query
        ans = conn
            .query_row(
                "SELECT COUNT(*) FROM genomic_range_rowids('feature',3,34,34)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(ans, 2);

        // reference genome stuff
        conn.execute_batch(
            &conn
                .put_reference_assembly_sql("GRCh38_no_alt_analysis_set")
                .unwrap(),
        )
        .unwrap();
        let refseqs = conn.get_reference_sequences_by_name().unwrap();
        let chr3 = refseqs.get("chr3").unwrap();
        assert_eq!(chr3.name, "chr3");
        assert_eq!(chr3.rid, 3);
        assert_eq!(chr3.length, 198295559);
    }

    #[test]
    fn refseq_by_name_duplicate_test() {
        let dbfn = format!(
            "/tmp/genomicsqlite_rust_dup_test.{}.db",
            uuid::Uuid::new_v4()
        );
        let config = super::Object::new();
        let conn = super::open(
            dbfn,
            OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_READ_WRITE,
            &config,
        )
        .unwrap();

        // populate a reference assembly (also creates _gri_refseq)
        conn.execute_batch(
            &conn
                .put_reference_assembly_sql("GRCh38_no_alt_analysis_set")
                .unwrap(),
        )
        .unwrap();

        // add a second assembly reusing the name chr3 (inserted directly:
        // put_reference_sequence_sql is not used here)
        conn.execute_batch(
            "INSERT INTO _gri_refseq(_gri_rid, gri_refseq_name, gri_refseq_length, \
             gri_assembly, gri_refget_id, gri_refseq_meta_json) \
             VALUES(9001, 'chr3', 424242, 'DuplicateAssembly', NULL, '{}')",
        )
        .unwrap();

        // by-rid still returns both chr3 entries
        let by_rid = conn.get_reference_sequences_by_rid().unwrap();
        assert_eq!(by_rid.get(&3).unwrap().length, 198295559);
        assert_eq!(by_rid.get(&9001).unwrap().length, 424242);

        // unfiltered by-name must reject the duplicate name, not drop one silently
        let res = conn.get_reference_sequences_by_name();
        assert!(res.is_err(), "duplicate names must be rejected");
        let err = res.err().unwrap();
        assert!(
            format!("{}", err).contains("duplicate name"),
            "unexpected error: {}",
            err
        );

        // by-name filtered to either assembly succeeds
        let filtered = conn
            .get_reference_sequences_by_name_with_options(Some("GRCh38_no_alt_analysis_set"), None)
            .unwrap();
        assert_eq!(filtered.get("chr3").unwrap().rid, 3);
        let filtered = conn
            .get_reference_sequences_by_name_with_options(Some("DuplicateAssembly"), None)
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered.get("chr3").unwrap().length, 424242);
    }

    #[test]
    fn put_reference_sequence_sql_test() {
        let dbfn = format!(
            "/tmp/genomicsqlite_rust_refseq_test.{}.db",
            uuid::Uuid::new_v4()
        );
        let config = super::Object::new();
        let conn = super::open(
            dbfn,
            OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_READ_WRITE,
            &config,
        )
        .unwrap();

        // The programming guide's example: register chr17, letting the
        // database assign the rid.
        let chr17 = super::RefSeq {
            rid: -1,
            name: "chr17".to_string(),
            length: 83257441,
            assembly: None,
            refget_id: None,
            meta_json: super::Object::new(),
        };
        let ref_sql = conn.put_reference_sequence_sql(&chr17).unwrap();
        conn.execute_batch(&ref_sql).unwrap();

        let by_name = conn.get_reference_sequences_by_name().unwrap();
        let stored = by_name.get("chr17").unwrap();
        assert_eq!(stored.length, 83257441);
        assert_eq!(stored.assembly, None);
        assert_eq!(stored.refget_id, None);

        // the assigned rid keys the same entry in the by-rid view
        let by_rid = conn.get_reference_sequences_by_rid().unwrap();
        assert_eq!(by_rid.len(), 1);
        assert_eq!(by_rid.get(&stored.rid).unwrap().name, "chr17");
        assert_eq!(by_rid.get(&stored.rid).unwrap().length, 83257441);
    }

    #[test]
    fn put_reference_sequence_meta_json_test() {
        let dbfn = format!(
            "/tmp/genomicsqlite_rust_meta_json_test.{}.db",
            uuid::Uuid::new_v4()
        );
        let config = super::Object::new();
        let conn = super::open(
            dbfn,
            OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_READ_WRITE,
            &config,
        )
        .unwrap();

        // Non-empty meta_json, keys inserted out of alphabetical order:
        // reading it back must return the same object, key order
        // included, exercising the parse of the stored meta_json text
        // (the other refseq tests store only empty metadata).
        let mut meta_json = super::Object::new();
        meta_json.insert("species".to_string(), serde_json::Value::from("human"));
        meta_json.insert(
            "accession".to_string(),
            serde_json::Value::from("GCA_000001405.29"),
        );
        meta_json.insert("release".to_string(), serde_json::Value::from(110));
        let chr1 = super::RefSeq {
            rid: -1,
            name: "chr1".to_string(),
            length: 248956422,
            assembly: None,
            refget_id: None,
            meta_json,
        };
        let ref_sql = conn.put_reference_sequence_sql(&chr1).unwrap();
        conn.execute_batch(&ref_sql).unwrap();

        let by_rid = conn.get_reference_sequences_by_rid().unwrap();
        assert_eq!(by_rid.len(), 1);
        let stored = by_rid.values().next().unwrap();
        assert_eq!(stored.name, "chr1");
        assert_eq!(stored.length, 248956422);
        assert_eq!(stored.meta_json, chr1.meta_json);
        assert_eq!(
            super::dump_json(&stored.meta_json),
            "{\"species\":\"human\",\"accession\":\"GCA_000001405.29\",\"release\":110}"
        );
    }

    #[test]
    fn web_test() {
        let config = super::Object::new();
        let conn = super::open(
            "https://github.com/mlin/sqlite_zstd_vfs/releases/download/web-test-db-v1/TxDb.Hsapiens.UCSC.hg38.knownGene.vacuum.genomicsqlite",
            OpenFlags::SQLITE_OPEN_READ_ONLY,
            &config,
        ).unwrap();
        let ans: i64 = conn
            .query_row("SELECT COUNT(1) FROM sqlite_master", [], |row| row.get(0))
            .unwrap();
        assert_eq!(ans, 12);
    }
}
