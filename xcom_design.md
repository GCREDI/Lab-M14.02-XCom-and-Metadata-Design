# XCom and Metadata Design
## Author: [Tu Nombre]
## Date: [Hoy]
## Module: M14 – Advanced Orchestration

## Part 1: XCom vs External Storage Classification

| # | Data Item | Size Estimate | Classification | Reasoning |
|---|-----------|---------------|----------------|-----------|
| 1 | Row count from an extract task (e.g., `1500`) | ~10 bytes | XCom | Tiny integer, classic metadata |
| 2 | File path string (e.g., `s3://bucket/data/2025-06-15/output.parquet`) | ~60 bytes | XCom | Short string pointing to data location |
| 3 | A Pandas DataFrame with 100K rows and 20 columns | ~10 MB | External Storage | Too large for metadata DB, use S3/GCS |
| 4 | Partition date string (e.g., `2025-06-15`) | ~10 bytes | XCom | Small string, pipeline metadata |
| 5 | Error message from a failed validation (e.g., `"Column 'email' has 15 nulls"`) | ~50 bytes | XCom | Short diagnostic string |
| 6 | Model accuracy score (e.g., `0.94`) | ~8 bytes | XCom | Single float value |
| 7 | Full SQL query results (50K rows, 10 columns) | ~25 MB | External Storage | Large dataset, not metadata |
| 8 | S3 bucket name (e.g., `my-data-lake-prod`) | ~20 bytes | XCom | Short configuration string |
| 9 | Customer list with 50,000 records (JSON array) | ~15 MB | External Storage | Large payload, store externally |
| 10 | Status flag (e.g., `"success"` or `"failure"`) | ~8 bytes | XCom | Tiny enum-like value |
| 11 | Configuration JSON with 3 key-value pairs | ~50 bytes | XCom | Small config object |
| 12 | Processed CSV file contents (500 rows) | ~200 KB | External Storage | File contents stored as file, pass path |

---

## Part 2: XCom Key Design for ETL Pipeline

### Naming Convention
All XCom keys follow `{task_name}_{data_description}`

### XCom Contract

| XCom Key | Value Type | Example Value | Producer | Consumer(s) |
|----------|-----------|---------------|----------|-------------|
| `extract_row_count` | int | 1500 | extract | validate, notify |
| `extract_file_path` | string | `s3://bucket/raw/2025-06-15/data.parquet` | extract | validate |
| `extract_timestamp` | string | `2025-06-15T03:22:41Z` | extract | notify |
| `validate_status` | string | "passed" | validate | transform, notify |
| `validate_error_count` | int | 0 | validate | transform, notify |
| `validate_error_summary` | string | "No errors found" | validate | notify |
| `transform_file_path` | string | `s3://bucket/processed/2025-06-15/data.parquet` | transform | load |
| `transform_row_count` | int | 1450 | transform | load |
| `transform_columns_added` | list | ["full_name", "country_code"] | transform | load |
| `load_rows_inserted` | int | 1450 | load | notify |
| `load_table_name` | string | "customer_data" | load | notify |
| `load_duration` | float | 12.5 | load | notify |

### Design Questions
1. **Why does `notify` consume from almost every task?**  
   Para enviar un resumen completo del pipeline en email/Slack, necesita metadatos de cada etapa.

2. **Should `validate_error_summary` be a string or a list?**  
   String es simple para reportes. Lista puede ser más estructurada para procesamiento automatizado. Trade-off: complejidad vs legibilidad.

3. **What happens if `extract` fails and pushes no XCom values?**  
   Downstream tasks deben manejar `None` y lanzar errores claros en vez de fallos silenciosos.

4. **Could you replace all individual XCom keys with a single JSON dict per task?**  
   Pros: reduce acoplamiento, menos keys; Cons: mayor payload, menos granularidad, más difícil depurar cambios parciales.

### XCom Data Flow

extract ──┬── extract_row_count ──────→ validate, notify
├── extract_file_path ──────→ validate
└── extract_timestamp ─────→ notify

validate ─┬── validate_status ────────→ transform, notify
├── validate_error_count ───→ transform, notify
└── validate_error_summary ─→ notify

transform ─┬── transform_file_path ─→ load
├── transform_row_count ─→ load
└── transform_columns_added → load

load ─────┬── load_rows_inserted ─→ notify
├── load_table_name ───→ notify
└── load_duration ─────→ notify


---

## Part 3: Identify XCom Anti-Patterns

### Anti-Pattern 1: Pushing a DataFrame

```python
# FIXED: push only file path
def extract_data(**context):
    df = pd.read_csv("s3://bucket/raw/transactions.csv")
    df.to_parquet("s3://bucket/processed/transactions.parquet")
    context["ti"].xcom_push(key="raw_data_path", value="s3://bucket/processed/transactions.parquet")

    # FIXED: save results externally
results = database.execute("SELECT * FROM customers WHERE region='US'")
save_path = "s3://bucket/query_results/customers_2025-06-15.json"
write_to_s3(save_path, results)
context["ti"].xcom_push(key="query_results_path", value=save_path)

# FIXED: explicit None checks
def transform_data(**context):
    row_count = context["ti"].xcom_pull(task_ids="extract", key="row_count")
    if row_count is None:
        raise ValueError("XCom key 'row_count' not found from 'extract'")
    file_path = context["ti"].xcom_pull(task_ids="extract", key="file_path")
    if file_path is None:
        raise ValueError("XCom key 'file_path' not found from 'extract'")
    df = pd.read_csv(file_path)

    # FIXED: consolidate into structured dict
def task_a(**context):
    metadata = {
        "source_path": "s3://bucket/data/2025-06-15/output.parquet",
        "row_count": 1500,
        "partition_date": "2025-06-15"
    }
    context["ti"].xcom_push(key="task_a_output", value=metadata)

def task_b(**context):
    metadata = context["ti"].xcom_pull(task_ids="task_a", key="task_a_output")
    if metadata is None:
        raise ValueError("No output metadata from task_a")
    process_data(
        source_path=metadata["source_path"],
        row_count=metadata["row_count"],
        partition_date=metadata["partition_date"]
    )

    