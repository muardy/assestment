import pymysql
import clickhouse_connect

# ==========================================
# MySQL Connection
# ==========================================
mysql = pymysql.connect(
    host="localhost",
    user="root",
    password="pass123",
    port=3307,
    database="ewallet_bro",
    cursorclass=pymysql.cursors.DictCursor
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
# TABLE MAPPING (Source → Destination)
# ==========================================
MAPPING = {
    "users": {
        "dest": "users",
        "cols": {
            "user_id": "user_id",
            "full_name": "full_name",
            "email": "email",
            "phone": "phone"
        }
    },
    "merchants": {
        "dest": "merchants",
        "cols": {
            "merchant_id": "merchant_id",
            "merchant_name": "merchant_name",
            "category": "category",
            "sharing_fee": "sharing_fee"
        }
    },
    "payment_method": {
        "dest": "payment_method",
        "cols": {
            "payment_method_id": "payment_method_id",
            "method_name": "method_name"
        }
    },
    "transaction": {
        "dest": "transactions",
        "cols": {
            "trx_id": "trx_id",
            "user_id": "user_id",
            "merchant_id": "merchant_id",
            "payment_method_id": "payment_method_id",
            "trx_date": "trx_date",
            "amount": "amount",
            "fee_bro": "fee_bro",
            "status": "status",
            "created_at": "created_at"
        }
    }
}

# ==========================================
# Helper: Convert MySQL types → ClickHouse types
# ==========================================
def mysql_to_ch_type(mysql_type):
    mysql_type = mysql_type.lower()

    if "bigint" in mysql_type:
        return "Int64"
    if "int" in mysql_type:
        return "Int32"
    if "decimal" in mysql_type:
        return "Decimal(18,2)"
    if "float" in mysql_type or "double" in mysql_type:
        return "Float64"
    if "datetime" in mysql_type or "timestamp" in mysql_type:
        return "DateTime"
    if "date" in mysql_type:
        return "Date"
    return "String"  # fallback


# ==========================================
# ETL PROCESS
# ==========================================
for source_table, config in MAPPING.items():
    dest_table = config["dest"]
    column_map = config["cols"]

    print(f"\n=== Processing {source_table} → {dest_table} ===")

    # === Fetch MySQL schema ===
    with mysql.cursor() as cur:
        cur.execute(f"DESCRIBE `{source_table}`")
        schema = cur.fetchall()

    # === Build DDL for ClickHouse ===
    ddl_cols = []
    for col in schema:
        col_name = col["Field"]
        if col_name in column_map:
            ch_type = mysql_to_ch_type(col["Type"])
            ddl_cols.append(f"`{column_map[col_name]}` {ch_type}")

    ddl_create = f"""
CREATE TABLE {dest_table} (
    {', '.join(ddl_cols)}
) ENGINE = MergeTree()
ORDER BY tuple();
"""

    # ==========================================
    # DROP then CREATE (single statement each)
    # ==========================================
    print("Dropping destination table...")
    try:
        ch.command(f"DROP TABLE IF EXISTS {dest_table}")
        print(f"✔ Dropped: {dest_table}")
    except Exception as e:
        print(f"⚠ Drop error: {e}")

    print("Creating destination table...")
    try:
        ch.command(ddl_create)
        print(f"✔ Created table: {dest_table}")
    except Exception as e:
        print(f"❌ CREATE error: {e}")
        continue

    # ==========================================
    # Extract Data from MySQL
    # ==========================================
    src_cols_sql = ", ".join(column_map.keys())

    with mysql.cursor() as cur:
        cur.execute(f"SELECT {src_cols_sql} FROM `{source_table}`")
        rows = cur.fetchall()

    if not rows:
        print("⚠ No data to insert")
        continue

    # ==========================================
    # Transform for ClickHouse
    # ==========================================
    dest_cols = list(column_map.values())
    final_rows = [tuple(row[src] for src in column_map.keys()) for row in rows]

    # ==========================================
    # Insert into ClickHouse
    # ==========================================
    try:
        ch.insert(dest_table, final_rows, column_names=dest_cols)
        print(f"✔ Inserted {len(final_rows)} rows → {dest_table}")
    except Exception as e:
        print(f"❌ Insert error: {e}")

print("\n=== ETL COMPLETE ===")
