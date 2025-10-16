 (cd "$(git rev-parse --show-toplevel)" && git apply --3way <<'EOF' 
diff --git a/oracle_to_postgres_etl.py b/oracle_to_postgres_etl.py
new file mode 100644
index 0000000000000000000000000000000000000000..c96104888d5e4e03aee4186e6a09b2eab8007859
--- /dev/null
+++ b/oracle_to_postgres_etl.py
@@ -0,0 +1,279 @@
+"""Oracle to PostgreSQL ETL Scheduler
+
+This module extracts data from an Oracle database and loads it into a
+PostgreSQL warehouse. It includes structured logging, graceful error
+handling, and a scheduler that runs the ETL process twice daily.
+
+Sample credentials, users, and table names are baked into the default
+configuration to make the script easier to demo. Provide environment
+variables to override these defaults in real deployments.
+"""
+from __future__ import annotations
+
+import logging
+import os
+import sys
+from contextlib import contextmanager
+from dataclasses import dataclass
+from datetime import datetime
+from typing import Iterable, List, Sequence
+
+try:
+    # oracledb is the modern replacement for cx_Oracle.  We try to import
+    # it first and fall back to cx_Oracle if necessary.
+    import oracledb as cx_oracle  # type: ignore
+except ImportError:  # pragma: no cover - handled gracefully when missing
+    import cx_Oracle as cx_oracle  # type: ignore
+
+import psycopg2
+from apscheduler.schedulers.blocking import BlockingScheduler
+from apscheduler.triggers.cron import CronTrigger
+from psycopg2.extras import execute_values
+
+
+LOG_FILE = os.environ.get("ETL_LOG_FILE", "etl.log")
+
+
+# ---------------------------------------------------------------------------
+# Default sample configuration
+# ---------------------------------------------------------------------------
+
+
+DEFAULT_ORACLE_CONFIG = OracleConfig(
+    user="hr_readonly",
+    password="hr_readonly_password",
+    dsn="oracle-scan.example.com:1521/ORCLCDB",
+    query=(
+        """
+        SELECT employee_id, first_name, last_name, email, hire_date
+        FROM HR.EMPLOYEES
+        WHERE hire_date >= TRUNC(SYSDATE) - 1
+        ORDER BY hire_date DESC
+        """.strip()
+    ),
+)
+
+
+DEFAULT_POSTGRES_CONFIG = PostgresConfig(
+    user="dw_loader",
+    password="dw_loader_password",
+    host="postgres.example.com",
+    port=5432,
+    database="analytics_dw",
+    table="dw.employee_dim",
+    columns=(
+        "employee_id",
+        "first_name",
+        "last_name",
+        "email",
+        "hire_date",
+    ),
+)
+
+
+def setup_logging() -> None:
+    """Configure logging to stdout and a rotating file."""
+    logger = logging.getLogger()
+    if logger.handlers:
+        # Prevent duplicate handlers when running in environments that reuse
+        # the interpreter.
+        return
+
+    logger.setLevel(logging.INFO)
+
+    formatter = logging.Formatter(
+        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
+        datefmt="%Y-%m-%d %H:%M:%S",
+    )
+
+    stream_handler = logging.StreamHandler(sys.stdout)
+    stream_handler.setFormatter(formatter)
+    logger.addHandler(stream_handler)
+
+    file_handler = logging.FileHandler(LOG_FILE)
+    file_handler.setFormatter(formatter)
+    logger.addHandler(file_handler)
+
+
+@dataclass
+class OracleConfig:
+    user: str
+    password: str
+    dsn: str
+    query: str
+
+
+@dataclass
+class PostgresConfig:
+    user: str
+    password: str
+    host: str
+    port: int
+    database: str
+    table: str
+    columns: Sequence[str]
+
+
+def get_env_or_default(name: str, default: str) -> str:
+    value = os.environ.get(name)
+    if value is None or value.strip() == "":
+        return default
+    return value
+
+
+def load_oracle_config() -> OracleConfig:
+    return OracleConfig(
+        user=get_env_or_default("ORACLE_USER", DEFAULT_ORACLE_CONFIG.user),
+        password=get_env_or_default("ORACLE_PASSWORD", DEFAULT_ORACLE_CONFIG.password),
+        dsn=get_env_or_default("ORACLE_DSN", DEFAULT_ORACLE_CONFIG.dsn),
+        query=get_env_or_default("ORACLE_QUERY", DEFAULT_ORACLE_CONFIG.query),
+    )
+
+
+def load_postgres_config() -> PostgresConfig:
+    columns_env = os.environ.get("PG_COLUMNS")
+    if columns_env and columns_env.strip():
+        columns = [col.strip() for col in columns_env.split(",") if col.strip()]
+    else:
+        columns = list(DEFAULT_POSTGRES_CONFIG.columns)
+
+    return PostgresConfig(
+        user=get_env_or_default("PG_USER", DEFAULT_POSTGRES_CONFIG.user),
+        password=get_env_or_default("PG_PASSWORD", DEFAULT_POSTGRES_CONFIG.password),
+        host=get_env_or_default("PG_HOST", DEFAULT_POSTGRES_CONFIG.host),
+        port=int(get_env_or_default("PG_PORT", str(DEFAULT_POSTGRES_CONFIG.port))),
+        database=get_env_or_default("PG_DATABASE", DEFAULT_POSTGRES_CONFIG.database),
+        table=get_env_or_default("PG_TABLE", DEFAULT_POSTGRES_CONFIG.table),
+        columns=columns,
+    )
+
+
+@contextmanager
+def oracle_connection(config: OracleConfig):
+    """Context manager that yields an Oracle connection."""
+    connection = None
+    try:
+        connection = cx_oracle.connect(
+            user=config.user,
+            password=config.password,
+            dsn=config.dsn,
+        )
+        yield connection
+    finally:
+        if connection is not None:
+            try:
+                connection.close()
+            except cx_oracle.Error:
+                logging.getLogger(__name__).exception("Failed to close Oracle connection")
+
+
+@contextmanager
+def postgres_connection(config: PostgresConfig):
+    """Context manager that yields a PostgreSQL connection."""
+    connection = None
+    try:
+        connection = psycopg2.connect(
+            user=config.user,
+            password=config.password,
+            host=config.host,
+            port=config.port,
+            dbname=config.database,
+        )
+        yield connection
+    finally:
+        if connection is not None:
+            try:
+                connection.close()
+            except psycopg2.Error:
+                logging.getLogger(__name__).exception("Failed to close Postgres connection")
+
+
+def extract_data(config: OracleConfig) -> List[Sequence]:
+    """Extract data from Oracle using the configured query."""
+    logger = logging.getLogger(__name__)
+    logger.info("Connecting to Oracle for data extraction")
+    with oracle_connection(config) as connection:
+        cursor = connection.cursor()
+        try:
+            cursor.execute(config.query)
+            rows = cursor.fetchall()
+            logger.info("Extracted %d rows from Oracle", len(rows))
+            return rows
+        except cx_oracle.Error as exc:
+            logger.exception("Oracle extraction failed")
+            raise RuntimeError("Oracle extraction failed") from exc
+        finally:
+            cursor.close()
+
+
+def load_data(config: PostgresConfig, rows: Iterable[Sequence]) -> None:
+    """Load iterable of rows into Postgres using execute_values."""
+    logger = logging.getLogger(__name__)
+    rows = list(rows)
+    if not rows:
+        logger.warning("No rows to load into Postgres; skipping load step")
+        return
+
+    placeholders = ", ".join(config.columns)
+    sql = f"INSERT INTO {config.table} ({placeholders}) VALUES %s"
+
+    logger.info("Loading %d rows into PostgreSQL table '%s'", len(rows), config.table)
+    with postgres_connection(config) as connection:
+        try:
+            with connection.cursor() as cursor:
+                execute_values(cursor, sql, rows)
+            connection.commit()
+            logger.info("Load into PostgreSQL completed successfully")
+        except psycopg2.Error as exc:
+            connection.rollback()
+            logger.exception("Failed to load data into PostgreSQL")
+            raise RuntimeError("PostgreSQL load failed") from exc
+
+
+def run_etl() -> None:
+    """Run the full ETL pipeline."""
+    logger = logging.getLogger(__name__)
+    logger.info("Starting ETL job")
+    start_time = datetime.utcnow()
+
+    try:
+        oracle_cfg = load_oracle_config()
+        postgres_cfg = load_postgres_config()
+        rows = extract_data(oracle_cfg)
+        load_data(postgres_cfg, rows)
+    except Exception:
+        logger.exception("ETL job failed")
+        raise
+    else:
+        elapsed = datetime.utcnow() - start_time
+        logger.info("ETL job completed in %s", elapsed)
+
+
+def schedule_jobs() -> None:
+    """Configure the APScheduler to run the ETL twice daily."""
+    scheduler = BlockingScheduler()
+
+    # Run at 06:00 and 18:00 UTC by default. Adjust the cron trigger as needed
+    # to match local time requirements.
+    trigger = CronTrigger(hour="6,18", minute=0)
+    scheduler.add_job(run_etl, trigger=trigger, id="oracle_to_postgres_etl", max_instances=1)
+
+    logging.getLogger(__name__).info("Scheduler started; ETL will run at 06:00 and 18:00 UTC")
+    scheduler.start()
+
+
+if __name__ == "__main__":
+    setup_logging()
+
+    mode = os.environ.get("ETL_MODE", "run_once").lower()
+    if mode == "schedule":
+        try:
+            schedule_jobs()
+        except Exception:
+            logging.getLogger(__name__).exception("Scheduler encountered an unrecoverable error")
+            sys.exit(1)
+    else:
+        try:
+            run_etl()
+        except Exception:
+            sys.exit(1)
 
EOF
)
