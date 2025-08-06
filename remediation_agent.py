import json
import time
import requests
import psycopg2
import ast
from datetime import datetime
import boto3

LAMBDA_SECRET_API = "https://pil9maduj9.execute-api.us-east-1.amazonaws.com/default/get_secrets"

def get_secrets():
    print("📦 Fetching secrets...")
    payload = {
        "key": ["AWS_REGION", "AWS_SESSION_TOKEN","AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "FLASK_SERVER", "BEDROCK_MODEL_ID", "AWS_REGION", "RDS_DB_HOST", "RDS_DB_PORT", "RDS_DB_NAME", "RDS_DB_USER", "RDS_DB_PASSWORD", "NEON_DB_URL", "NOTIFY_AGENT_API", "LOG_AGENT_API"
        ]
    }
    response = requests.post(LAMBDA_SECRET_API, json=payload)
    response.raise_for_status()
    print("✅ Secrets retrieved successfully.")
    return response.json()

secrets = get_secrets()
model_id = secrets["BEDROCK_MODEL_ID"]
region_name = secrets["AWS_REGION"]
client = boto3.client("bedrock-runtime", region_name=region_name)

def get_table_schema(cursor, table_name):
    print(f"📑 Getting schema for table: {table_name}")
    cursor.execute(f"""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_name = %s
        ORDER BY ordinal_position;
    """, (table_name,))
    schema = cursor.fetchall()
    print(f"✅ Retrieved schema: {schema}")
    return schema

def apply_schema_fix(source_schema, target_schema, target_table, rds_cursor):
    print("🔧 Applying schema fix...")
    queries = []
    source_cols = {col: dtype for col, dtype in source_schema}
    target_cols = {col: dtype for col, dtype in target_schema}

    for src_col, src_dtype in source_cols.items():
        if src_col not in target_cols:
            queries.append(f"ALTER TABLE {target_table} ADD COLUMN {src_col} {src_dtype};")
        elif target_cols[src_col] != src_dtype:
            queries.append(f"ALTER TABLE {target_table} ALTER COLUMN {src_col} TYPE {src_dtype};")

    details = "\n".join(queries)
    for query in queries:
        print(f"📤 Running: {query}")
        rds_cursor.execute(query)

    print("✅ Schema fix applied.")
    return details

def call_bedrock(input_json):
    print("🤖 Calling Amazon Bedrock for strategy recommendation...")
    prompt = f"""
    You are a smart data remediation engine.

    Given this input table comparison result:

    {json.dumps(input_json, indent=2)}

    Available remediation strategies are:
    1. fix_values - Fix only mismatched values
    2. refresh_columns - Refresh only mismatched columns
    3. refresh_rows - Refresh only mismatched rows
    4. load_missing - Load missing rows between source and target
    5. full_refresh - Reload full table from source

    Which strategy is the most efficient based on the mismatch metrics, and why? Return only the strategy name in lowercase like:
    {{
      "best_strategy": "fix_values"
    }}
    """
    try:
        
        native_request = {
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 100000,
            "temperature": 0.2,
            "messages": [
                {
                "role": "user",
                "content": [{"type": "text", "text": prompt}],
                }
            ],
        }

        # Convert the native request to JSON.
        request = json.dumps(native_request)

        # Invoke the model with the request.
        response = client.invoke_model(modelId=model_id, body=request)
        model_response = json.loads(response["body"].read())
        response_body = model_response["content"][0]["text"]

        print(f"✅ Bedrock recommended strategy: {result.get('best_strategy')}")
        return result.get("best_strategy")
    except Exception as e:
        print(f"⚠️ Bedrock failed: {e}")
        return None

def fallback_rule_based_strategy(input_json):
    print("📊 Using fallback rule-based strategy...")
    metrics = input_json["issue_details"]["metrics"]
    total_rows = metrics["row_count"]
    total_columns = metrics["column_count"]
    value_mismatches = metrics["total_value_mismatches"]
    row_mismatches = metrics["total_row_mismatches"]
    column_mismatches = metrics["total_column_mismatches"]

    strategies = {
        "fix_values": value_mismatches,
        "refresh_columns": row_mismatches * column_mismatches,
        "refresh_rows": row_mismatches * total_columns,
        "load_missing": row_mismatches * total_columns,
        "full_refresh": total_rows * total_columns
    }

    best = min(strategies, key=strategies.get)
    print(f"✅ Fallback selected: {best}")
    return best

def choose_best_strategy(input_json):
    strategy = call_bedrock(input_json)
    valid = {"fix_values", "refresh_columns", "refresh_rows", "load_missing", "full_refresh"}
    if strategy in valid:
        return {"strategy_selected": strategy, "source": "bedrock"}
    else:
        fallback = fallback_rule_based_strategy(input_json)
        return {"strategy_selected": fallback, "source": "fallback"}

def generate_fix_queries_with_bedrock(input_json, strategy):
    print("✏️ Generating SQL fix queries using Bedrock...")
    prompt = f"""
    You are an expert SQL agent.

    Given the following mismatch details and selected strategy, generate SQL queries that should be run on Amazon RDS (PostgreSQL compatible) to apply the fix.

    Use this format:
    [
      {{
        "query": "<SQL_QUERY_STRING>",
        "description": "What this query does"
      }}
    ]

    📊 Mismatch JSON:
    {json.dumps(input_json, indent=2)}

    🔧 Selected strategy: "{strategy}"

    Assume the table name is the value of "target_table" and primary keys are composite of columns "order_id" and "item_id".

    Only include valid SQL statements for RDS. Do not include explanations outside the JSON.
    """

    try:
        
        native_request = {
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 100000,
            "temperature": 0.1,
            "messages": [
                {
                "role": "user",
                "content": [{"type": "text", "text": prompt}],
                }
            ],
        }

        # Convert the native request to JSON.
        request = json.dumps(native_request)

        # Invoke the model with the request.
        response = client.invoke_model(modelId=model_id, body=request)
        model_response = json.loads(response["body"].read())
        queries = model_response["content"][0]["text"]

        print(f"✅ Generated {len(queries)} SQL fix queries.")
        return queries
    except Exception as e:
        print(f"❌ Bedrock query generation failed: {e}")
        return [{"query": "--", "description": "Bedrock failed", "error": str(e)}]

def run_fix_queries_on_rds(queries, db_config):
    print("🚀 Executing fix queries on Amazon RDS...")
    results = []
    try:
        conn = psycopg2.connect(**db_config)
        conn.autocommit = True
        cur = conn.cursor()

        for q in queries:
            try:
                print(f"▶️ Running query: {q['query']}")
                cur.execute(q["query"])
                results.append({"query": q["query"], "status": "success"})
            except Exception as e:
                print(f"❌ Query failed: {str(e)}")
                results.append({"query": q["query"], "status": "failed", "error": str(e)})

        cur.close()
        conn.close()
        print("✅ Query execution completed.")
    except Exception as e:
        print(f"❌ Connection to RDS failed: {str(e)}")
        results.append({"error": "connection_failed", "details": str(e)})

    return results

def lambda_handler(event, context):
    print("🚀 Lambda remediation agent triggered.")
    start_time = datetime.utcnow().isoformat()
    start = time.time()

    body = json.loads(event['body'])
    run_id = body["run_id"]
    source_table = body["source_table"]
    target_table = body["target_table"]
    primary_key = body["primary_key"]
    issue_type = body["issue"]
    issue_details = body["issue_details"]
    print(f"ℹ️ Run ID: {run_id}, Issue: {issue_type}")

    rds_config = {
        'host': secrets["RDS_DB_HOST"],
        'port': int(secrets["RDS_DB_PORT"]),
        'dbname': secrets["RDS_DB_NAME"],
        'user': secrets["RDS_DB_USER"],
        'password': secrets["RDS_DB_PASSWORD"]
    }
    neon_conn_str = secrets["NEON_DB_URL"]

    try:
        neon_conn = psycopg2.connect(neon_conn_str)
        neon_cursor = neon_conn.cursor()
        rds_conn = psycopg2.connect(**rds_config)
        rds_cursor = rds_conn.cursor()

        source_schema = get_table_schema(neon_cursor, source_table)
        target_schema = get_table_schema(rds_cursor, target_table)

        # 1. Schema Mismatch
        if issue_type == "schema":
            print("🔍 Resolving schema mismatch...")
            fix_details = apply_schema_fix(source_schema, target_schema, target_table, rds_cursor)
            rds_conn.commit()
            result = "success"

        # 2. Row Count Mismatch
        elif issue_type == "row-count":
            print("🔍 Resolving row count mismatch...")
            missing_rows = []
            for line in issue_details.split('\n'):
                if line.strip().startswith("🔸 Missing PK:"):
                    try:
                        row_data = line.split("→ Row: ")[-1].strip()
                        row_dict = ast.literal_eval(row_data)
                        missing_rows.append(row_dict)
                    except Exception as e:
                        print(f"⚠️ Failed to parse row: {line} — {str(e)}")

            inserted_rows = []
            for row in missing_rows:
                cols = ', '.join(row.keys())
                placeholders = ', '.join(['%s'] * len(row))
                values = list(row.values())
                insert_query = f"INSERT INTO {target_table} ({cols}) VALUES ({placeholders});"
                try:
                    rds_cursor.execute(insert_query, values)
                    inserted_rows.append(row)
                except Exception as e:
                    print(f"❌ Failed to insert row: {row} — {str(e)}")

            rds_conn.commit()
            fix_details = f"✅ Inserted {len(inserted_rows)} missing rows."
            result = "success" if inserted_rows else "fail"

        # 3. Row Data Mismatch
        elif issue_type == "row-data":
            print("🔍 Resolving row data mismatch...")
            strategy_result = choose_best_strategy(body)
            strategy = strategy_result["strategy_selected"]
            print(f"📌 Selected strategy: {strategy} (via {strategy_result['source']})")

            queries = generate_fix_queries_with_bedrock(body, strategy)
            execution_results = run_fix_queries_on_rds(queries, rds_config)
            fix_details = json.dumps(execution_results, indent=2)
            result = "success" if all(r.get("status") == "success" for r in execution_results) else "fail"

        else:
            fix_details = f"Issue type '{issue_type}' not supported."
            result = "fail"

        status = "success"

    except Exception as e:
        fix_details = f"❌ Exception occurred: {str(e)}"
        result = "fail"
        status = "fail"
        print(fix_details)

    finally:
        try:
            neon_cursor.close()
            neon_conn.close()
            rds_cursor.close()
            rds_conn.close()
            print("🔒 Closed all DB connections.")
        except:
            pass

    end_time = datetime.utcnow().isoformat()
    duration = round(time.time() - start, 2)

    # Notify
    notify_payload = {
        "type": "fix",
        "timestamp": end_time + "Z",
        "agent": "remediation-agent",
        "source_table": source_table,
        "target_table": target_table,
        "details": fix_details
    }
    try:
        print("📢 Sending notification to Notify Agent...")
        requests.post(secrets["NOTIFY_AGENT_API"], json=notify_payload)
    except Exception as e:
        print("❌ Notify Agent error:", str(e))

    # Log
    log_payload = {
        "run_id": run_id,
        "log_add": {
            "agent": "remediation-agent",
            "start_time": start_time,
            "end_time": end_time,
            "status": status,
            "result": result,
            "details": fix_details
        }
    }
    try:
        print("📝 Sending logs to Log Agent...")
        requests.post(secrets["LOG_AGENT_API"], json=log_payload)
    except Exception as e:
        print("❌ Log Agent error:", str(e))

    print("✅ Remediation Agent complete.")
    return {
        "statusCode": 200,
        "body": json.dumps({
            "duration": duration,
            "next_agent": "validation-agent"
        })
    }