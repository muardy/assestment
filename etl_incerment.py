import pymysql
import clickhouse_connect
from datetime import datetime, timedelta, timezone

# ==========================================
# Timezone WIB
# ==========================================
WIB = timezone(timedelta(hours=7))

def to_wib_dt(dt):
    """Convert MySQL datetime (naive) → Python datetime WIB"""
    if dt is None:
        return None
    if isinstance(dt, datetime):
        if dt.tzinfo is None:
            return dt.replace(tzinfo=WIB)
        return dt.astimezone(WIB)
    return dt


# ==========================================
# MySQL Connection
# ==========================================
mysql = pymysql.connect(
    host="localhost",
    user="root",
    password="pass123",
    port=3307,
    database="ewallet_bro",
    cursorclass=pymysql.cursors.DictCursor,
    init_command="SET time_zone = '+07:00';"
)

# ==========================================
# ClickHouse Connection
# ==========================================
ch = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="admin",
    password="admin123"
)

# ==========================================
# Mapping
# ==========================================
FULL_TABLES = {
    "users": ["user_id", "full_name", "email", "phone", "created_at"],
    "merchants": ["merchant_id", "merchant_name", "category", "sharing_fee", "created_at"],
    "payment_method": ["payment_method_id", "method_name", "created_at"]
}

INCREMENTAL_TABLES = {
    "transaction": {
        "dest": "transactions",
        "cols": ["trx_id", "user_id", "merchant_id", "payment_method_id",
                 "trx_date", "amount", "fee_bro", "status", "created_at"]
    }
}


# ==========================================
# Helper
# ==========================================
def mysql_to_ch_type(mysql_type):
    t = mysql_type.lower()
    if "bigint" in t: return "Int64"
    if "int" in t: return "Int32"
    if "decimal" in t: return "Decimal(18,2)"
    if "float" in t or "double" in t: return "Float64"
    if "datetime" in t or "timestamp" in t: return "DateTime"
    if "date" in t: return "Date"
    return "String"


# ==========================================
# --- Full Load ---
# ==========================================
for source_table, cols in FULL_TABLES.items():
    dest_table = source_table
    print(f"\n=== Processing {source_table} → {dest_table} ===")

    with mysql.cursor() as cur:
        cur.execute(f"DESCRIBE `{source_table}`")
        schema = {col['Field']: col['Type'] for col in cur.fetchall()}

    ddl_cols = []
    for col in cols:
        if col in schema:
            ddl_cols.append(f"`{col}` {mysql_to_ch_type(schema[col])}")
        else:
            ddl_cols.append(f"`{col}` DateTime")

    ddl_create = f"""
        CREATE TABLE {dest_table} (
            {', '.join(ddl_cols)}
        )
        ENGINE = MergeTree()
        ORDER BY tuple()
    """

    ch.command(f"DROP TABLE IF EXISTS {dest_table}")
    ch.command(ddl_create)

    src_mysql_cols = ", ".join([c for c in cols if c in schema])

    with mysql.cursor() as cur:
        cur.execute(f"SELECT {src_mysql_cols} FROM `{source_table}`")
        rows = cur.fetchall()

    now_wib = datetime.now(WIB)

    final_rows = []
    for row in rows:
        r = []
        for c in cols:
            if c == "created_at":
                r.append(now_wib)          # OVERRIDE created_at
            elif c not in row:
                r.append(now_wib)
            else:
                r.append(to_wib_dt(row[c]))
        final_rows.append(tuple(r))

    ch.insert(dest_table, final_rows, column_names=cols)
    print(f"✔ Inserted {len(final_rows)} rows → {dest_table}")


# ==========================================
# --- Incremental Load ---
# ==========================================
for source_table, config in INCREMENTAL_TABLES.items():
    dest_table = config["dest"]
    cols = config["cols"]

    print(f"\n=== Processing {source_table} → {dest_table} (Incremental) ===")

    with mysql.cursor() as cur:
        cur.execute(f"DESCRIBE `{source_table}`")
        schema = {col['Field']: col['Type'] for col in cur.fetchall()}

    with mysql.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT DATE(trx_date) AS trx_date_only
            FROM `transaction`
            WHERE DATE(trx_date) BETWEEN '2025-01-01' AND '2025-11-18'
        """)
        dates = [row['trx_date_only'] for row in cur.fetchall()]

    for trx_date in dates:
        trx_date_str = str(trx_date)
        print(f"Processing trx_date = {trx_date_str}")

        # delete old partition
        ch.command(f"ALTER TABLE {dest_table} DELETE WHERE toDate(trx_date) = '{trx_date_str}'")

        src_mysql_cols = ", ".join([c for c in cols if c in schema])

        with mysql.cursor() as cur:
            cur.execute(f"""
                SELECT {src_mysql_cols}
                FROM `{source_table}`
                WHERE DATE(trx_date) = '{trx_date_str}'
            """)
            rows = cur.fetchall()

        if not rows:
            print(f"⚠ No data for {trx_date_str}")
            continue

        now_wib = datetime.now(WIB)

        final_rows = []
        for row in rows:
            r = []
            for c in cols:
                if c == "created_at":
                    r.append(now_wib)     # OVERRIDE incremental created_at
                elif c not in row:
                    r.append(now_wib)
                else:
                    r.append(to_wib_dt(row[c]))
            final_rows.append(tuple(r))

        ch.insert(dest_table, final_rows, column_names=cols)
        print(f"✔ Inserted {len(final_rows)} rows → {dest_table} for {trx_date_str}")

print("\n=== ETL COMPLETE ===")
