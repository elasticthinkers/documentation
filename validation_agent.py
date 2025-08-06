import json
import psycopg2
import requests
from datetime import datetime
import os
from psycopg2.extras import RealDictCursor
import pandas as pd

LAMBDA_SECRET_API = "https://pil9maduj9.execute-api.us-east-1.amazonaws.com/default/get_secrets"

def get_secrets():
    payload = {
        "key": ["FLASK_SERVER", "BEDROCK_MODEL_ID", "AWS_REGION", 
                "RDS_DB_HOST", "RDS_DB_PORT", "RDS_DB_NAME", "RDS_DB_USER", "RDS_DB_PASSWORD",
                "NEON_DB_URL", "NOTIFY_AGENT_API", "LOG_AGENT_API"]
    }
    response = requests.post(LAMBDA_SECRET_API, json=payload)
    response.raise_for_status()
    return response.json()

def compare_table_schemas(neon_conn_str, rds_config, source_table, target_table):
    def get_table_schema(cursor, table_name):
        query = """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_name = %s
            ORDER BY ordinal_position;
        """
        cursor.execute(query, (table_name,))
        return cursor.fetchall()

    try:
        # Connect to NeonDB
        print("Connecting to NeonDB...")
        neon_conn = psycopg2.connect(neon_conn_str)
        neon_cursor = neon_conn.cursor()
        neon_schema = get_table_schema(neon_cursor, source_table)
        print(f"✅ Retrieved schema for {source_table} from NeonDB")

        # Connect to Amazon RDS
        print("Connecting to Amazon RDS...")
        rds_conn = psycopg2.connect(**rds_config)
        rds_cursor = rds_conn.cursor()
        rds_schema = get_table_schema(rds_cursor, target_table)
        print(f"✅ Retrieved schema for {target_table} from RDS")

        # Compare schema length
        if len(neon_schema) != len(rds_schema):
            msg = f"❌ Mismatch in number of columns: NeonDB has {len(neon_schema)}, RDS has {len(rds_schema)}"
            print(msg)
            return False, msg

        # Compare columns
        mismatch = False
        details = []
        for i in range(len(neon_schema)):
            neon_col, neon_type = neon_schema[i]
            rds_col, rds_type = rds_schema[i]
            if neon_col != rds_col or neon_type != rds_type:
                mismatch = True
                diff = f"❌ Mismatch at column {i+1}: NeonDB: {neon_col} ({neon_type}), RDS: {rds_col} ({rds_type})"
                print(diff)
                details.append(diff)

        if mismatch:
            return False, "\n".join(details)
        
        print("✅ Table schemas are identical")
        return True, "✅ Table schemas are identical"

    except Exception as e:
        print(f"❌ Schema check failed due to exception: {str(e)}")
        return False, f"Exception during schema check: {str(e)}"
    finally:
        if 'neon_cursor' in locals(): neon_cursor.close()
        if 'neon_conn' in locals(): neon_conn.close()
        if 'rds_cursor' in locals(): rds_cursor.close()
        if 'rds_conn' in locals(): rds_conn.close()

def compare_row_counts(neon_conn_str, rds_config, source_table, target_table, primary_keys):
    print("⚙️ Connecting to both databases for row count check...")

    try:
        # Connect to NeonDB
        print("Connecting to NeonDB...")
        neon_conn = psycopg2.connect(neon_conn_str)
        neon_cursor = neon_conn.cursor(cursor_factory=RealDictCursor)
        print(f"✅ NeonDB connected")

        # Connect to Amazon RDS
        print("Connecting to Amazon RDS...")
        rds_conn = psycopg2.connect(**rds_config)
        rds_cursor = rds_conn.cursor(cursor_factory=RealDictCursor)
        print(f"✅ RDS connected")

        # Step 1: Count rows
        neon_cursor.execute(f"SELECT COUNT(*) FROM {source_table}")
        neon_count = neon_cursor.fetchone()['count']

        rds_cursor.execute(f"SELECT COUNT(*) FROM {target_table}")
        rds_count = rds_cursor.fetchone()['count']

        print(f"📊 NeonDB count: {neon_count}, RDS count: {rds_count}")

        if neon_count == rds_count:
            print("✅ Row counts match.")
            return True, "✅ Row counts match"

        # Step 2: Fetch all PKs
        print("🔍 Row count mismatch. Checking primary key differences...")
        pk_columns = ', '.join(primary_keys)

        neon_cursor.execute(f"SELECT {pk_columns} FROM {source_table}")
        neon_rows = neon_cursor.fetchall()

        rds_cursor.execute(f"SELECT {pk_columns} FROM {target_table}")
        rds_rows = rds_cursor.fetchall()

        neon_pks = {tuple(row[pk] for pk in primary_keys) for row in neon_rows}
        rds_pks = {tuple(row[pk] for pk in primary_keys) for row in rds_rows}

        missing_pks = neon_pks - rds_pks
        extra_pks = rds_pks - neon_pks

        issues = []
        if missing_pks:
            issues.append(f"❌ Missing rows in RDS: {len(missing_pks)}")
            for pk_tuple in list(missing_pks)[:5]:  # show only first 5
                pk_condition = " AND ".join(f"{pk} = %s" for pk in primary_keys)
                neon_cursor.execute(
                    f"SELECT * FROM {source_table} WHERE {pk_condition}",
                    pk_tuple
                )
                row = neon_cursor.fetchone()
                issues.append(f"🔸 Missing PK: {pk_tuple} → Row: {row}")
        
        if extra_pks:
            issues.append(f"⚠️ Extra rows in RDS not in NeonDB: {len(extra_pks)}")
            for pk_tuple in list(extra_pks)[:5]:
                pk_condition = " AND ".join(f"{pk} = %s" for pk in primary_keys)
                rds_cursor.execute(
                    f"SELECT * FROM {target_table} WHERE {pk_condition}",
                    pk_tuple
                )
                row = rds_cursor.fetchone()
                issues.append(f"🔸 Extra PK: {pk_tuple} → Row: {row}")

        full_detail = "\n".join(issues)
        return False, full_detail

    except Exception as e:
        return False, f"❌ Exception during row count comparison: {str(e)}"

    finally:
        neon_cursor.close()
        rds_cursor.close()
        neon_conn.close()
        rds_conn.close()

def compare_row_data(neon_conn_str, rds_config, table_name, primary_keys):
    try:
        # Connect to both databases
        # Connect to NeonDB
        print("Connecting to NeonDB...")
        neon_conn = psycopg2.connect(neon_conn_str)
        print(f"✅ NeonDB connected")

        # Connect to Amazon RDS
        print("Connecting to Amazon RDS...")
        rds_conn = psycopg2.connect(**rds_config)
        print(f"✅ RDS connected")

        print("📥 Loading table data into DataFrames...")
        neon_df = pd.read_sql(f"SELECT * FROM {table_name}", neon_conn)
        rds_df = pd.read_sql(f"SELECT * FROM {table_name}", rds_conn)
        total_rows = len(neon_df)
        total_columns = len(neon_df.columns)
        volume_count = total_rows * total_columns
        neon_conn.close()
        rds_conn.close()

        # Set composite key
        neon_df.set_index(primary_keys, inplace=True)
        rds_df.set_index(primary_keys, inplace=True)

        common_keys = neon_df.index.intersection(rds_df.index)

        mismatches = []
        total_value_mismatches = 0
        columns_with_mismatches = set()

        for key in common_keys:
            neon_row = neon_df.loc[key]
            rds_row = rds_df.loc[key]

            if isinstance(neon_row, pd.Series):
                differing_cols = []
                for col in neon_df.columns:
                    val1, val2 = neon_row[col], rds_row[col]
                    if pd.isna(val1) and pd.isna(val2):
                        continue
                    if val1 != val2:
                        differing_cols.append(col)
                        columns_with_mismatches.add(col)
                        total_value_mismatches += 1

                if differing_cols:
                    mismatches.append({
                        "primary_key": list(key),
                        "differing_columns": differing_cols
                    })

        return {
            "matched": len(mismatches) == 0,
            "mismatched_rows": mismatches,
            "metrics": {
                "row_count": total_rows,
                "column_count": total_columns,
                "volume_count": volume_count
                "total_row_mismatches": len(mismatches),
                "total_column_mismatches": len(columns_with_mismatches),
                "total_value_mismatches": total_value_mismatches
            }
        }

    except Exception as e:
        return {
            "matched": False,
            "error": str(e),
            "mismatched_rows": [],
            "metrics": {
                "total_row_mismatches": 0,
                "total_column_mismatches": 0,
                "total_value_mismatches": 0
            }
        }


def lambda_handler(event, context):
    print("⚙️ Validator Agent triggered...")
    start_time = datetime.utcnow()
    
    try:
        run_id = event["run_id"]
        source_table = event["source_table"]
        target_table = event["target_table"]
        primary_keys = event["primary_key"]

        print(f"➡️ Run ID: {run_id}")
        print(f"📋 Source Table: {source_table} | Target Table: {target_table}")
        print(f"🔑 Primary Keys: {primary_keys}")

        # Load secrets
        secrets = get_secrets()
        print("🔐 Secrets retrieved successfully")

        # Prepare connection strings
        rds_config = {
            'host': secrets["RDS_DB_HOST"],
            'port': int(secrets["RDS_DB_PORT"]),
            'dbname': secrets["RDS_DB_NAME"],
            'user': secrets["RDS_DB_USER"],
            'password': secrets["RDS_DB_PASSWORD"]
        }
        neon_conn_str = secrets["NEON_DB_URL"]

        notify_api = secrets["NOTIFY_AGENT_API"]
        log_api = secrets["LOG_AGENT_API"]

        # Stage 1 - Schema Check
        print("🚦 Stage 1: Schema Validation")
        success, result = compare_table_schemas(neon_conn_str, rds_config, source_table, target_table)

        
        if not success:
            end_time = datetime.utcnow()
            duration = (end_time - start_time).total_seconds()

            notify_body = {
                "type": "issue",
                "timestamp": end_time.isoformat() + "Z",
                "agent": "validation-agent",
                "source_table": source_table,
                "target_table": target_table,
                "details": result
            }

            log_body = {
                "run_id": run_id,
                "log_add": {
                    "agent": "validation-agent",
                    "start_time": start_time.isoformat(),
                    "end_time": end_time.isoformat(),
                    "status": "success",
                    "result": "failed",
                    "details": result
                }
            }

            print("📤 Posting to Notify Agent...")
            requests.post(notify_api, json=notify_body)

            print("📝 Logging to Log Agent...")
            requests.post(log_api, json=log_body)

            return {
                "duration": duration,
                "next_agent": "remediation-agent",
                "issue": "schema",
                "issue_details": result
        }

        # ✅ Proceed to Stage 2: Row Count Validation
        print("🚦 Stage 2: Row Count Validation")
        # Prepare connection strings
        rds_config = {
            'host': secrets["RDS_DB_HOST"],
            'port': int(secrets["RDS_DB_PORT"]),
            'dbname': secrets["RDS_DB_NAME"],
            'user': secrets["RDS_DB_USER"],
            'password': secrets["RDS_DB_PASSWORD"]
        }
        neon_conn_str = secrets["NEON_DB_URL"]

        success, result = compare_row_counts(
        # Prepare connection strings
            rds_config=rds_config,
            neon_conn_str=neon_conn_str,
            source_table=source_table,
            target_table=target_table,
            primary_keys=primary_keys
        )

        if not success:
            end_time = datetime.utcnow()
            duration = (end_time - start_time).total_seconds()

            notify_body = {
                "type": "issue",
                "timestamp": end_time.isoformat() + "Z",
                "agent": "validation-agent",
                "source_table": source_table,
                "target_table": target_table,
                "details": result
            }

            log_body = {
                "run_id": run_id,
                "log_add": {
                    "agent": "validation-agent",
                    "start_time": start_time.isoformat(),
                    "end_time": end_time.isoformat(),
                    "status": "success",
                    "result": "failed",
                    "details": result
                }
            }

            print("📤 Posting to Notify Agent (row count issue)...")
            requests.post(notify_api, json=notify_body)

            print("📝 Logging to Log Agent (row count issue)...")
            requests.post(log_api, json=log_body)

            return {
                "duration": duration,
                "next_agent": "remediation-agent",
                "issue": "row-count",
                "issue_details": result
            }

        # ✅ Row count matched
        print("✅ Stage 2 passed. Proceed to Stage 3.")
        # ✅ Stage 3: Row Data Comparison
        print("🚦 Stage 3: Row Data Validation")
        # Prepare connection strings
        rds_config = {
            'host': secrets["RDS_DB_HOST"],
            'port': int(secrets["RDS_DB_PORT"]),
            'dbname': secrets["RDS_DB_NAME"],
            'user': secrets["RDS_DB_USER"],
            'password': secrets["RDS_DB_PASSWORD"]
        }
        neon_conn_str = secrets["NEON_DB_URL"]

        comparison_result = compare_row_data(
            neon_conn_str=neon_conn_str,
            rds_config=rds_config,
            table_name=source_table,
            primary_keys=primary_keys
        )

        end_time = datetime.utcnow()
        duration = (end_time - start_time).total_seconds()

        if not comparison_result["matched"]:
            issue_details = {
                "mismatches": comparison_result["mismatched_rows"],
                "metrics": comparison_result["metrics"]
            }

            notify_body = {
                "type": "issue",
                "timestamp": end_time.isoformat() + "Z",
                "agent": "validation-agent",
                "source_table": source_table,
                "target_table": target_table,
                "details": json.dumps(issue_details, indent=2)
            }

            log_body = {
                "run_id": run_id,
                "log_add": {
                    "agent": "validation-agent",
                    "start_time": start_time.isoformat(),
                    "end_time": end_time.isoformat(),
                    "status": "success",
                    "result": "failed",
                    "details": json.dumps(issue_details, indent=2)
                }
            }

            print("📤 Posting to Notify Agent (row data issue)...")
            requests.post(notify_api, json=notify_body)

            print("📝 Logging to Log Agent (row data issue)...")
            requests.post(log_api, json=log_body)

            return {
                "duration": duration,
                "next_agent": "remediation-agent",
                "issue": "row-data",
                "issue_details": issue_details,
            }

        # ✅ All rows matched
        print("🎉 Row data validation successful. Tables are fully matched.")

        log_body = {
            "run_id": run_id,
            "log_add": {
                "agent": "validation-agent",
                "start_time": start_time.isoformat(),
                "end_time": end_time.isoformat(),
                "status": "success",
                "result": "success",
                "details": "Tables are matching, no mismatch found"
            }
        }

        requests.post(log_api, json=log_body)

        return {
            "duration": duration,
            "next_agent": "quality-rule-agent",
        }


    except Exception as e:
        print(f"❌ Lambda execution failed: {str(e)}")
        return {
            "status": "error",
            "message": str(e)
        }