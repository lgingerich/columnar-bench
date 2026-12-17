pub mod json;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};

pub const HITS_VIEW_DDL: &str = r#"CREATE VIEW hits AS
SELECT * EXCEPT ("EventDate"),
       CAST(CAST("EventDate" AS INTEGER) AS DATE) AS "EventDate"
FROM hits_raw"#;

pub const HITS_VIEW_PASSTHROUGH_DDL: &str = "CREATE VIEW hits AS SELECT * FROM hits_raw";

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Suite {
    Tpch,
    Clickbench,
    Searchbench,
    Blockchain,
    Jsonbench,
}

#[derive(Args, Debug, Clone)]
pub struct CommonConvertArgs {
    #[arg(long)]
    pub input: PathBuf,
    #[arg(long)]
    pub output: PathBuf,
    /// Cast Binary/LargeBinary/BinaryView columns to Utf8 (needed for ClickBench hits.parquet)
    #[arg(long)]
    pub binary_as_string: bool,
    #[arg(long)]
    pub report: Option<PathBuf>,
}

#[derive(Args, Debug, Clone)]
pub struct CommonBenchArgs {
    #[arg(long, value_enum)]
    pub suite: Suite,
    #[arg(long)]
    pub data_dir: PathBuf,
    #[arg(long)]
    pub queries_dir: PathBuf,
    /// Comma-separated query numbers (e.g. 1,6,14). Defaults to all queries in queries_dir.
    #[arg(long)]
    pub queries: Option<String>,
    #[arg(long, default_value_t = 1)]
    pub warmup: usize,
    #[arg(long, default_value_t = 3)]
    pub iterations: usize,
    #[arg(long)]
    pub partitions: Option<usize>,
    #[arg(long)]
    pub output: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConvertReport {
    pub format: String,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub conversion_secs: f64,
    pub files: Vec<FileStat>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileStat {
    pub name: String,
    pub input_bytes: u64,
    pub output_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub suite: Suite,
    pub format: String,
    pub engine: String,
    pub warmup: usize,
    pub iterations: usize,
    pub data_bytes: u64,
    pub queries: Vec<QueryReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryReport {
    pub query: usize,
    pub times_ms: Vec<f64>,
    pub median_ms: Option<f64>,
    pub min_ms: Option<f64>,
    pub mean_ms: Option<f64>,
    pub row_count: Option<usize>,
    pub error: Option<String>,
}

pub fn dir_size_bytes(path: &Path) -> Result<u64> {
    if path.is_file() {
        return Ok(fs::metadata(path)?.len());
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path)? {
        let p = entry?.path();
        if p.is_dir() {
            total += dir_size_bytes(&p)?;
        } else {
            total += fs::metadata(&p)?.len();
        }
    }
    Ok(total)
}

pub fn collect_files_by_ext(input: &Path, ext: &str) -> Result<Vec<PathBuf>> {
    if input.is_file() {
        return Ok(vec![input.to_path_buf()]);
    }
    let mut files = Vec::new();
    for entry in fs::read_dir(input).with_context(|| format!("reading {}", input.display()))? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some(ext) {
            files.push(path);
        } else if path.is_dir() {
            // Support subdirectory-per-table layout (e.g. hits_partitioned/)
            for sub in fs::read_dir(&path)? {
                let sub_path = sub?.path();
                if sub_path.is_file()
                    && sub_path.extension().and_then(|e| e.to_str()) == Some(ext)
                {
                    files.push(sub_path);
                }
            }
        }
    }
    files.sort();
    if files.is_empty() {
        bail!("no .{ext} files found under {}", input.display());
    }
    Ok(files)
}

pub fn collect_parquet_files(input: &Path) -> Result<Vec<PathBuf>> {
    collect_files_by_ext(input, "parquet")
}

pub fn resolve_hits_target(data_dir: &Path, filename: &str) -> PathBuf {
    let single = data_dir.join(filename);
    if single.exists() {
        single
    } else {
        data_dir.to_path_buf()
    }
}

pub fn discover_table_entries(data_dir: &Path, file_ext: &str) -> Result<Vec<(String, PathBuf)>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(data_dir).with_context(|| format!("reading {}", data_dir.display()))? {
        let path = entry?.path();
        if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some(file_ext) {
            let name = path
                .file_stem()
                .and_then(|s| s.to_str())
                .context("invalid table filename")?
                .to_string();
            entries.push((name, path));
        } else if path.is_dir() {
            let has_matching = fs::read_dir(&path)?
                .filter_map(|e| e.ok())
                .any(|e| {
                    let p = e.path();
                    p.is_file() && p.extension().and_then(|ext| ext.to_str()) == Some(file_ext)
                });
            if has_matching {
                let name = path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .context("invalid table dirname")?
                    .to_string();
                entries.push((name, path));
            }
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(entries)
}

fn discover_queries(queries_dir: &Path, filter: Option<&str>) -> Result<Vec<(usize, PathBuf)>> {
    if let Some(csv) = filter {
        let mut out = Vec::new();
        for tok in csv.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let q: usize = tok
                .parse()
                .with_context(|| format!("invalid query id {tok}"))?;
            let plain = queries_dir.join(format!("q{q}.sql"));
            let padded = queries_dir.join(format!("q{q:02}.sql"));
            let path = if plain.exists() {
                plain
            } else if padded.exists() {
                padded
            } else {
                bail!("query file not found: {}", plain.display());
            };
            out.push((q, path));
        }
        return Ok(out);
    }

    let mut out = Vec::new();
    for entry in fs::read_dir(queries_dir)? {
        let path = entry?.path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        if let Some(stem) = path.file_stem().and_then(|s| s.to_str())
            && let Some(num_str) = stem.strip_prefix('q')
            && let Ok(num) = num_str.parse::<usize>()
        {
            out.push((num, path));
        }
    }
    out.sort_by_key(|(n, _)| *n);
    Ok(out)
}

fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    while let Some(c) = chars.next() {
        if in_single_quote {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_single_quote = false;
                }
            }
        } else if in_double_quote {
            current.push(c);
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    current.push(chars.next().unwrap());
                } else {
                    in_double_quote = false;
                }
            }
        } else {
            match c {
                '\'' => {
                    in_single_quote = true;
                    current.push(c);
                }
                '"' => {
                    in_double_quote = true;
                    current.push(c);
                }
                '-' if chars.peek() == Some(&'-') => {
                    chars.next();
                    while let Some(&nc) = chars.peek() {
                        if nc == '\n' {
                            break;
                        }
                        chars.next();
                    }
                }
                '/' if chars.peek() == Some(&'*') => {
                    chars.next();
                    while let Some(bc) = chars.next() {
                        if bc == '*' && chars.peek() == Some(&'/') {
                            chars.next();
                            break;
                        }
                    }
                    current.push(' ');
                }
                ';' => {
                    let trimmed = current.trim();
                    if !trimmed.is_empty() {
                        stmts.push(trimmed.to_string());
                    }
                    current.clear();
                }
                _ => current.push(c),
            }
        }
    }

    let trimmed = current.trim();
    if !trimmed.is_empty() {
        stmts.push(trimmed.to_string());
    }
    stmts
}

fn compute_timing_stats(times_ms: &[f64]) -> (Option<f64>, Option<f64>, Option<f64>) {
    if times_ms.is_empty() {
        return (None, None, None);
    }
    let mut sorted = times_ms.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    let med = if n % 2 == 0 {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    } else {
        sorted[n / 2]
    };
    let min = sorted[0];
    let mean = times_ms.iter().sum::<f64>() / n as f64;
    (Some(med), Some(min), Some(mean))
}

pub fn write_json_or_stdout<T: Serialize>(report: &T, output_path: Option<&Path>) -> Result<()> {
    let json = serde_json::to_string_pretty(report)?;
    if let Some(p) = output_path {
        if let Some(parent) = p.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(p, &json)?;
    } else {
        println!("{json}");
    }
    Ok(())
}

fn is_ddl_statement(stmt: &str) -> bool {
    let first_word = stmt.split_whitespace().next().unwrap_or("");
    first_word.eq_ignore_ascii_case("CREATE") || first_word.eq_ignore_ascii_case("DROP")
}

fn is_drop_statement(stmt: &str) -> bool {
    let first_word = stmt.split_whitespace().next().unwrap_or("");
    first_word.eq_ignore_ascii_case("DROP")
}

pub async fn run_query_suite<F>(
    format_label: &str,
    queries_dir: &Path,
    queries_filter: Option<&str>,
    warmup: usize,
    iterations: usize,
    mut exec_stmt: F,
) -> Result<Vec<QueryReport>>
where
    F: AsyncFnMut(&str) -> std::result::Result<usize, String>,
{
    let queries = discover_queries(queries_dir, queries_filter)?;
    let mut results = Vec::with_capacity(queries.len());

    for (qnum, qpath) in queries {
        let raw_sql = fs::read_to_string(&qpath)?;
        let stmts = split_sql_statements(&raw_sql);
        let mut times_ms = Vec::with_capacity(iterations);
        let mut row_count = None;
        let mut err_msg = None;

        for run_idx in 0..(warmup + iterations) {
            let t0 = Instant::now();
            let mut last_rows = 0usize;
            let mut query_rows: Option<usize> = None;
            let mut run_err = None;
            for (stmt_idx, stmt) in stmts.iter().enumerate() {
                match exec_stmt(stmt).await {
                    Ok(rows) => {
                        last_rows = rows;
                        if !is_ddl_statement(stmt) {
                            query_rows = Some(rows);
                        }
                    }
                    Err(e) => {
                        run_err = Some(e);
                        for cleanup_stmt in &stmts[stmt_idx + 1..] {
                            if is_drop_statement(cleanup_stmt) {
                                let _ = exec_stmt(cleanup_stmt).await;
                            }
                        }
                        break;
                    }
                }
            }
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            if let Some(e) = run_err {
                err_msg = Some(e);
                break;
            }
            if run_idx >= warmup {
                times_ms.push(elapsed_ms);
                row_count = Some(query_rows.unwrap_or(last_rows));
            }
        }

        let (median_ms, min_ms, mean_ms) = compute_timing_stats(&times_ms);
        if let Some(ref e) = err_msg {
            eprintln!("[{format_label}:q{qnum}] ERROR: {e}");
        } else {
            eprintln!(
                "[{format_label}:q{qnum}] median={:.2}ms min={:.2}ms rows={}",
                median_ms.unwrap_or(0.0),
                min_ms.unwrap_or(0.0),
                row_count.unwrap_or(0)
            );
        }

        results.push(QueryReport {
            query: qnum,
            times_ms,
            median_ms,
            min_ms,
            mean_ms,
            row_count,
            error: err_msg,
        });
    }

    Ok(results)
}

pub async fn run_convert_pipeline<F>(
    format_label: &str,
    args: &CommonConvertArgs,
    dst_ext: &str,
    mut convert_one: F,
) -> Result<()>
where
    F: AsyncFnMut(&Path, &Path) -> Result<()>,
{
    fs::create_dir_all(&args.output)?;
    let files = collect_parquet_files(&args.input)?;
    let start = Instant::now();
    let mut total_in = 0u64;
    let mut total_out = 0u64;
    let mut stats = Vec::with_capacity(files.len());

    for src in &files {
        let rel = if args.input.is_dir() {
            src.strip_prefix(&args.input).unwrap_or(src)
        } else {
            Path::new(src.file_name().context("invalid input filename")?)
        };
        let mut rel_dst = rel.to_path_buf();
        rel_dst.set_extension(dst_ext);
        let dst = args.output.join(&rel_dst);
        if let Some(parent) = dst.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        eprintln!(
            "[convert:{format_label}] {} -> {}",
            src.display(),
            dst.display()
        );
        convert_one(src, &dst).await?;

        let in_bytes = fs::metadata(src)?.len();
        let out_bytes = dir_size_bytes(&dst)?;
        total_in += in_bytes;
        total_out += out_bytes;
        stats.push(FileStat {
            name: rel_dst.to_string_lossy().to_string(),
            input_bytes: in_bytes,
            output_bytes: out_bytes,
        });
    }

    let report = ConvertReport {
        format: format_label.to_string(),
        input_bytes: total_in,
        output_bytes: total_out,
        conversion_secs: start.elapsed().as_secs_f64(),
        files: stats,
    };
    write_json_or_stdout(&report, args.report.as_deref())
}

pub async fn run_and_report_suite<F>(
    format_label: &str,
    engine: &str,
    args: &CommonBenchArgs,
    exec_stmt: F,
) -> Result<()>
where
    F: AsyncFnMut(&str) -> std::result::Result<usize, String>,
{
    let results = run_query_suite(
        format_label,
        &args.queries_dir,
        args.queries.as_deref(),
        args.warmup,
        args.iterations,
        exec_stmt,
    )
    .await?;

    let report = BenchReport {
        suite: args.suite,
        format: format_label.to_string(),
        engine: engine.to_string(),
        warmup: args.warmup,
        iterations: args.iterations,
        data_bytes: dir_size_bytes(&args.data_dir)?,
        queries: results,
    };
    write_json_or_stdout(&report, args.output.as_deref())
}

#[macro_export]
macro_rules! define_binary_as_string_transforms {
    () => {
        fn transform_field(field: &::arrow::datatypes::Field) -> ::arrow::datatypes::Field {
            ::arrow::datatypes::Field::new(
                field.name(),
                transform_data_type(field.data_type()),
                field.is_nullable(),
            )
            .with_metadata(field.metadata().clone())
        }

        fn transform_data_type(
            dt: &::arrow::datatypes::DataType,
        ) -> ::arrow::datatypes::DataType {
            match dt {
                ::arrow::datatypes::DataType::Binary => ::arrow::datatypes::DataType::Utf8,
                ::arrow::datatypes::DataType::LargeBinary => {
                    ::arrow::datatypes::DataType::LargeUtf8
                }
                ::arrow::datatypes::DataType::BinaryView => ::arrow::datatypes::DataType::Utf8View,
                ::arrow::datatypes::DataType::Struct(fields) => {
                    ::arrow::datatypes::DataType::Struct(
                        fields
                            .iter()
                            .map(|f| ::std::sync::Arc::new(transform_field(f)))
                            .collect(),
                    )
                }
                ::arrow::datatypes::DataType::List(field) => ::arrow::datatypes::DataType::List(
                    ::std::sync::Arc::new(transform_field(field)),
                ),
                ::arrow::datatypes::DataType::LargeList(field) => {
                    ::arrow::datatypes::DataType::LargeList(::std::sync::Arc::new(
                        transform_field(field),
                    ))
                }
                ::arrow::datatypes::DataType::Map(field, sorted) => {
                    ::arrow::datatypes::DataType::Map(
                        ::std::sync::Arc::new(transform_field(field)),
                        *sorted,
                    )
                }
                other => other.clone(),
            }
        }

        fn transform_schema(
            schema: &::arrow::datatypes::Schema,
            binary_as_string: bool,
        ) -> ::arrow::datatypes::SchemaRef {
            if !binary_as_string {
                return ::std::sync::Arc::new(schema.clone());
            }
            let fields: ::std::vec::Vec<::std::sync::Arc<::arrow::datatypes::Field>> = schema
                .fields()
                .iter()
                .map(|f| ::std::sync::Arc::new(transform_field(f)))
                .collect();
            ::std::sync::Arc::new(::arrow::datatypes::Schema::new_with_metadata(
                fields,
                schema.metadata().clone(),
            ))
        }

        fn transform_batch(
            batch: ::arrow::record_batch::RecordBatch,
            target_schema: &::arrow::datatypes::SchemaRef,
            binary_as_string: bool,
        ) -> ::std::result::Result<::arrow::record_batch::RecordBatch, ::arrow::error::ArrowError> {
            if !binary_as_string {
                return ::std::result::Result::Ok(batch);
            }
            let cast_opts = ::arrow::compute::CastOptions {
                safe: false,
                ..::std::default::Default::default()
            };
            let mut cols: ::std::vec::Vec<::arrow::array::ArrayRef> =
                ::std::vec::Vec::with_capacity(batch.num_columns());
            for (col, field) in batch.columns().iter().zip(target_schema.fields()) {
                if col.data_type() != field.data_type() {
                    cols.push(::arrow::compute::cast_with_options(
                        col,
                        field.data_type(),
                        &cast_opts,
                    )?);
                } else {
                    cols.push(col.clone());
                }
            }
            ::arrow::record_batch::RecordBatch::try_new(target_schema.clone(), cols)
        }
    };
}

#[macro_export]
macro_rules! register_clickbench_hits_view {
    ($ctx:expr) => {{
        let ctx = $ctx;
        let schema = ctx.table("hits_raw").await?.schema().clone();
        let needs_date_cast = schema
            .field_with_unqualified_name("EventDate")
            .map(|f| {
                matches!(
                    f.data_type(),
                    ::arrow::datatypes::DataType::UInt16
                        | ::arrow::datatypes::DataType::Int16
                        | ::arrow::datatypes::DataType::Int32
                )
            })
            .unwrap_or(false);
        let ddl = if needs_date_cast {
            $crate::HITS_VIEW_DDL
        } else {
            $crate::HITS_VIEW_PASSTHROUGH_DDL
        };
        ctx.sql(ddl).await?.collect().await?;
    }};
}

#[macro_export]
macro_rules! register_json_functions {
    ($ctx:expr) => {{
        use ::std::sync::Arc;
        use ::arrow::array::{
            Array, Int64Builder, LargeStringArray, StringArray, StringBuilder, StringViewArray,
        };
        use ::arrow::datatypes::DataType;
        use ::datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
        use ::datafusion::logical_expr::{
            ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
        };

        fn extract_path_keys(args: &[ColumnarValue]) -> DfResult<Vec<String>> {
            if args.is_empty() {
                return Err(DataFusionError::Execution(
                    "json_get_* requires at least one path key argument".to_string(),
                ));
            }
            let mut keys = Vec::with_capacity(args.len());
            for arg in args {
                match arg {
                    ColumnarValue::Scalar(
                        ScalarValue::Utf8(Some(s))
                        | ScalarValue::LargeUtf8(Some(s))
                        | ScalarValue::Utf8View(Some(s)),
                    ) => keys.push(s.clone()),
                    other => {
                        return Err(DataFusionError::Execution(format!(
                            "json_get_* path arguments must be non-null string literals, got {other:?}"
                        )));
                    }
                }
            }
            Ok(keys)
        }

        fn eval_str_col<F>(arr: &dyn Array, mut f: F) -> DfResult<()>
        where
            F: FnMut(Option<&str>),
        {
            match arr.data_type() {
                DataType::Utf8 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| DataFusionError::Internal("expected StringArray".into()))?;
                    for i in 0..a.len() {
                        f(if a.is_null(i) { None } else { Some(a.value(i)) });
                    }
                }
                DataType::LargeUtf8 => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<LargeStringArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("expected LargeStringArray".into())
                        })?;
                    for i in 0..a.len() {
                        f(if a.is_null(i) { None } else { Some(a.value(i)) });
                    }
                }
                DataType::Utf8View => {
                    let a = arr
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("expected StringViewArray".into())
                        })?;
                    for i in 0..a.len() {
                        f(if a.is_null(i) { None } else { Some(a.value(i)) });
                    }
                }
                dt => {
                    return Err(DataFusionError::Execution(format!(
                        "json_get_* expects Utf8/LargeUtf8/Utf8View input, got {dt}"
                    )));
                }
            }
            Ok(())
        }

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct JsonGetStrUdf {
            signature: Signature,
        }

        impl JsonGetStrUdf {
            fn new() -> Self {
                Self {
                    signature: Signature::variadic_any(Volatility::Immutable),
                }
            }
        }

        impl ScalarUDFImpl for JsonGetStrUdf {
            fn name(&self) -> &str {
                "json_get_str"
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
                Ok(DataType::Utf8)
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
                let keys = extract_path_keys(&args.args[1..])?;
                let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
                match &args.args[0] {
                    ColumnarValue::Array(arr) => {
                        let mut builder = StringBuilder::with_capacity(arr.len(), arr.len() * 24);
                        eval_str_col(arr.as_ref(), |opt| match opt {
                            Some(s) => match $crate::json::extract_json_str(s, &key_refs) {
                                Some(v) => builder.append_value(v),
                                None => builder.append_null(),
                            },
                            None => builder.append_null(),
                        })?;
                        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
                    }
                    ColumnarValue::Scalar(
                        ScalarValue::Utf8(opt)
                        | ScalarValue::LargeUtf8(opt)
                        | ScalarValue::Utf8View(opt),
                    ) => {
                        let out = opt
                            .as_deref()
                            .and_then(|s| $crate::json::extract_json_str(s, &key_refs));
                        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(out)))
                    }
                    other => Err(DataFusionError::Execution(format!(
                        "json_get_str expects string input, got {other:?}"
                    ))),
                }
            }
        }

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct JsonGetIntUdf {
            signature: Signature,
        }

        impl JsonGetIntUdf {
            fn new() -> Self {
                Self {
                    signature: Signature::variadic_any(Volatility::Immutable),
                }
            }
        }

        impl ScalarUDFImpl for JsonGetIntUdf {
            fn name(&self) -> &str {
                "json_get_int"
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
                Ok(DataType::Int64)
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
                let keys = extract_path_keys(&args.args[1..])?;
                let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
                match &args.args[0] {
                    ColumnarValue::Array(arr) => {
                        let mut builder = Int64Builder::with_capacity(arr.len());
                        eval_str_col(arr.as_ref(), |opt| match opt {
                            Some(s) => match $crate::json::extract_json_int(s, &key_refs) {
                                Some(v) => builder.append_value(v),
                                None => builder.append_null(),
                            },
                            None => builder.append_null(),
                        })?;
                        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
                    }
                    ColumnarValue::Scalar(
                        ScalarValue::Utf8(opt)
                        | ScalarValue::LargeUtf8(opt)
                        | ScalarValue::Utf8View(opt),
                    ) => {
                        let out = opt
                            .as_deref()
                            .and_then(|s| $crate::json::extract_json_int(s, &key_refs));
                        Ok(ColumnarValue::Scalar(ScalarValue::Int64(out)))
                    }
                    other => Err(DataFusionError::Execution(format!(
                        "json_get_int expects string input, got {other:?}"
                    ))),
                }
            }
        }

        let ctx = $ctx;
        ctx.register_udf(ScalarUDF::from(JsonGetStrUdf::new()));
        ctx.register_udf(ScalarUDF::from(JsonGetIntUdf::new()));
    }};
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_sql_and_strips_line_comments() {
        let sql = "-- header comment\nSELECT 1; -- inline\n\nSELECT 2;\n";
        assert_eq!(split_sql_statements(sql), vec!["SELECT 1", "SELECT 2"]);
    }

    #[test]
    fn splits_sql_preserves_quotes_and_strips_block_comments() {
        let sql = "SELECT 'a--b;c', 'it''s; -- ok', \"col;name\" FROM t /* block; -- comment */ WHERE x = \"a\"\"b\";\nSELECT/*c*/2;";
        assert_eq!(
            split_sql_statements(sql),
            vec![
                "SELECT 'a--b;c', 'it''s; -- ok', \"col;name\" FROM t   WHERE x = \"a\"\"b\"",
                "SELECT 2"
            ]
        );
    }

    #[test]
    fn computes_timing_stats() {
        assert_eq!(compute_timing_stats(&[]), (None, None, None));
        let (med, min, mean) = compute_timing_stats(&[30.0, 10.0, 20.0]);
        assert_eq!(med, Some(20.0));
        assert_eq!(min, Some(10.0));
        assert_eq!(mean, Some(20.0));

        let (med_even, min_even, mean_even) = compute_timing_stats(&[40.0, 10.0, 30.0, 20.0]);
        assert_eq!(med_even, Some(25.0));
        assert_eq!(min_even, Some(10.0));
        assert_eq!(mean_even, Some(25.0));
    }

    #[test]
    fn writes_json_to_bare_relative_filename() {
        let dir = std::env::temp_dir().join(format!(
            "bench-common-bare-output-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let prev_dir = std::env::current_dir().unwrap();
        std::env::set_current_dir(&dir).unwrap();
        let res = write_json_or_stdout(&serde_json::json!({"ok": true}), Some(Path::new("report.json")));
        std::env::set_current_dir(&prev_dir).unwrap();

        res.unwrap();
        let written = fs::read_to_string(dir.join("report.json")).unwrap();
        assert!(written.contains("\"ok\": true"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn discovers_queries_plain_and_zero_padded() {
        let dir = std::env::temp_dir().join(format!("bench-common-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("q01.sql"), "SELECT 1;").unwrap();
        fs::write(dir.join("q10.sql"), "SELECT 10;").unwrap();
        fs::write(dir.join("notes.txt"), "ignored").unwrap();

        let all = discover_queries(&dir, None).unwrap();
        assert_eq!(all.iter().map(|(n, _)| *n).collect::<Vec<_>>(), vec![1, 10]);

        let filtered = discover_queries(&dir, Some("1, 10")).unwrap();
        assert_eq!(
            filtered.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
            vec![1, 10]
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn discovers_table_entries_and_resolves_hits_target() {
        let dir = std::env::temp_dir().join(format!(
            "bench-common-tables-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("lineitem")).unwrap();
        fs::create_dir_all(dir.join("empty_dir")).unwrap();
        fs::write(dir.join("orders.parquet"), b"x").unwrap();
        fs::write(dir.join("lineitem").join("part-0.parquet"), b"y").unwrap();
        fs::write(dir.join("notes.txt"), b"z").unwrap();

        let entries = discover_table_entries(&dir, "parquet").unwrap();
        assert_eq!(
            entries.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            vec!["lineitem", "orders"]
        );

        let files = collect_files_by_ext(&dir, "parquet").unwrap();
        assert_eq!(files.len(), 2);

        assert_eq!(resolve_hits_target(&dir, "hits.parquet"), dir);
        let hits = dir.join("hits.parquet");
        fs::write(&hits, b"h").unwrap();
        assert_eq!(resolve_hits_target(&dir, "hits.parquet"), hits);

        let _ = fs::remove_dir_all(&dir);
    }
}
