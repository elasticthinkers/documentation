import boto3
import json
import yaml
import os
import datetime
import time
import psycopg2
import requests
from io import BytesIO

import boto3
import requests
import os

# Lambda API Gateway endpoint to fetch secrets
LAMBDA_SECRET_API = "https://pil9maduj9.execute-api.us-east-1.amazonaws.com/default/get_secrets"

# Fetch secrets from Lambda
def get_secrets():
    payload = {
            "key": ["AWS_REGION", 
            "AWS_SESSION_TOKEN", 
            "AWS_ACCESS_KEY_ID", 
            "AWS_SECRET_ACCESS_KEY", 
            "AWS_S3_BUCKET_NAME",
            "BEDROCK_MODEL_ID",
            "FLASK_SERVER",
            "RDS_DB_HOST",
            "RDS_DB_PORT",
            "RDS_DB_NAME",
            "RDS_DB_USER",
            "RDS_DB_PASSWORD",
            "LOG_AGENT_API"
        ]
    }
    response = requests.post(LAMBDA_SECRET_API, json=payload)
    response.raise_for_status()
    return response.json()

# Load secrets
SECRETS = get_secrets()

# AWS Configs
AWS_REGION = SECRETS["AWS_REGION"]
BUCKET_NAME = SECRETS["AWS_S3_BUCKET_NAME"]
BEDROCK_MODEL_ID = SECRETS["BEDROCK_MODEL_ID"]
SENDER_MAIL = SECRETS["SENDER_MAIL"]
FLASK_SERVER = SECRETS["FLASK_SERVER"]
LOG_AGENT_URL = SECRETS["LOG_AGENT_API"]

# AWS clients
s3_client = boto3.client(
    "s3",
    aws_access_key_id=SECRETS["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=SECRETS["AWS_SECRET_ACCESS_KEY"],
    aws_session_token=SECRETS["AWS_SESSION_TOKEN"]
)
client = boto3.client("bedrock-runtime", region_name=AWS_REGION)

# S3 Paths
RULES_PATH = "tables/rules/"
RESULTS_PATH = "tables/rules-result/"

# RDS connection
DB_CONFIG = {
    'host': SECRETS["RDS_DB_HOST"],
    'port': int(SECRETS["RDS_DB_PORT"]),
    'dbname': SECRETS["RDB_NAME"],
    'user': SECRETS["RDS_DB_USER"],
    'password': SECRETS["RDS_DB_PASSWORD"]
}

# === Lambda Handler ===
def lambda_handler(event, context):
    start_time = datetime.datetime.utcnow()
    try:
        body = json.loads(event.get("body", "{}"))
        source_table = body.get("source-table")
        target_table = body.get("target_table")
        run_id = body.get("run_id")
        rule_file_key = f"{RULES_PATH}{target_table}_rules.yaml"
        result_file_key = f"{RESULTS_PATH}{target_table}_rules_result.jsonl"

        # Fetch rule file
        try:
            rule_obj = s3.get_object(Bucket=BUCKET_NAME, Key=rule_file_key)
            rule_file = yaml.safe_load(rule_obj['Body'].read())
        except s3.exceptions.NoSuchKey:
            return {"status": "error", "reason": f"Rules file not found: {rule_file_key}"}

        # Flatten rules
        rules = []
        for scope in ['table-level', 'column-level', 'row-level']:
            rules += [
                (rule_no, rule_data)
                for rule_no, rule_data in rule_file.get(scope, {}).items()
            ]

        # Normalize 'column' to 'key'
        for _, rule in rules:
            if 'column' in rule:
                rule['key'] = rule['column']

        # Connect to RDS
        connection = connect_to_rds()
        cursor = connection.cursor()

        results = []
        fail_count = 0

        for rule_no, rule in rules:
            query = generate_query_from_bedrock(rule, target_table)
            if not query:
                continue

            cursor.execute(query)
            result_data = cursor.fetchone()
            result = result_data[0] if result_data else None

            passed = evaluate_rule_result(rule, result)
            status = "pass" if passed else "fail"
            if status == "fail":
                fail_count += 1

            result_entry = {
                "Rule no": rule_no,
                "Rule": rule,
                "Query": query,
                "Result": str(result),
                "Final status": status,
                "Time stamp": datetime.datetime.utcnow().isoformat()
            }
            results.append(result_entry)

        # Read existing results
        try:
            existing_obj = s3.get_object(Bucket=BUCKET_NAME, Key=result_file_key)
            existing_data = existing_obj['Body'].read().decode().splitlines()
        except s3.exceptions.NoSuchKey:
            existing_data = []

        final_result_data = existing_data + [json.dumps(res) for res in results]
        s3.put_object(Bucket=BUCKET_NAME, Key=result_file_key, Body='\n'.join(final_result_data).encode())

# Time and status
end_time = datetime.datetime.utcnow()
failing_rules = [f"Rule {res['Rule no']}" for res in results if res['Final status'] == 'fail']
status_text = "all rules given are passed" if fail_count == 0 else f"Rules which are failing: {', '.join(failing_rules)}"

# CloudWatch-style payload
log_payload = {
    "run_id": run_id,
    "log_add": {
        "agent": "quality-rule-agent",
        "start_time": start_time.isoformat(),
        "end_time": end_time.isoformat(),
        "status": "success",
        "result": "passed" if fail_count == 0 else "failed",
        "details": status_text
    }
}

# Send to log agent
requests.post(LOG_AGENT_URL, json=log_payload)

# Return execution result
return {
    "status": "success",
    "fail_count": fail_count,
    "rules_checked": len(rules),
    "details": results,
    "run_id": run_id
}
    except Exception as e:
        return {"status": "error", "reason": str(e)}

# === Connect to RDS ===
def connect_to_rds():
    return psycopg2.connect(
        host=DB_CONFIG['host'],
        port=DB_CONFIG['port'],
        dbname=DB_CONFIG['dbname'],
        user=DB_CONFIG['user'],
        password=DB_CONFIG['password']
    )

# === Evaluate Rule ===
def evaluate_rule_result(rule, result):
    try:
        if 'criteria' in rule and 'value' in rule:
            value = rule['value']
            if value is None:
                return result == 0 if rule['criteria'] == "!=" else result > 0
            if rule['criteria'] == "=":
                return result == value
            elif rule['criteria'] == "!=":
                return result != value
            elif rule['criteria'] == ">":
                return result > value
            elif rule['criteria'] == "<":
                return result < value
            elif rule['criteria'] == ">=":
                return result >= value
            elif rule['criteria'] == "<=":
                return result <= value
        elif rule.get('key') == 'duplicates':
            return result == 0 if rule['criteria'] == "!=" else result > 0
        elif 'data-type' in rule:
            return result[1] == rule['data-type']
        elif 'allowed_values' in rule:
            return result == 0
        elif 'allowed_pattern' in rule:
            return result == 0
        return True
    except:
        return False

# === Generate SQL Query using Bedrock Claude 3.5 with Fallback ===
def generate_query_from_bedrock(rule, table_name):
    if 'key' not in rule:
        return None

    prompt = build_bedrock_prompt(rule, table_name)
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
        query = model_response["content"][0]["text"].strip()
        
        return query
    except Exception as e:
        # Fallback query logic
        if rule.get('criteria') in ('!=', '=') and rule.get('key') == 'null':
            return f"SELECT COUNT(*) FROM {table_name} WHERE {rule['key']} IS NULL"
        elif rule.get('key') == 'duplicates':
            return f"SELECT COUNT(*) FROM (SELECT COUNT(*) FROM {table_name} GROUP BY * HAVING COUNT(*) > 1) AS dup"
        elif 'aggregate' in rule:
            return f"SELECT {rule['aggregate']}({rule['key']}) FROM {table_name}"
        elif 'data-type' in rule:
            return f"""
                SELECT column_name, data_type 
                FROM information_schema.columns 
                WHERE table_name = '{table_name}' AND column_name = '{rule['key']}'
            """
        elif 'value' in rule:
            val = 'NULL' if rule['value'] is None else f"'{rule['value']}'"
            return f"SELECT COUNT(*) FROM {table_name} WHERE {rule['key']} {rule['criteria']} {val}"
        elif 'allowed_values' in rule:
            allowed = ', '.join([f"'{v}'" for v in rule['allowed_values']])
            return f"SELECT COUNT(*) FROM {table_name} WHERE {rule['key']} NOT IN ({allowed})"
        elif 'allowed_pattern' in rule:
            return f"SELECT COUNT(*) FROM {table_name} WHERE {rule['key']} !~ '{rule['allowed_pattern']}'"
        return None

# === Prompt Builder for Bedrock Claude 3.5 ===
def build_bedrock_prompt(rule, table_name):
    examples = f"""
Example 1:
Rule: {{ "key": "amount", "aggregate": "sum", "criteria": "=", "value": 10000 }}
SQL: SELECT SUM(amount) FROM transactions;

Example 2:
Rule: {{ "key": "status", "criteria": "!=", "value": "inactive" }}
SQL: SELECT COUNT(*) FROM transactions WHERE status != 'inactive';

Example 3:
Rule: {{ "key": "cost", "data-type": "double", "criteria": "=" }}
SQL: SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'transactions' AND column_name = 'cost';

Example 4:
Rule: {{ "key": "transaction_date", "criteria": "!=", "value": null }}
SQL: SELECT COUNT(*) FROM transactions WHERE transaction_date IS NULL;

Example 5:
Rule: {{ "key": "duplicates", "criteria": "!=" }}
SQL: SELECT COUNT(*) FROM (SELECT COUNT(*) FROM transactions GROUP BY * HAVING COUNT(*) > 1) AS dup;

Example 6:
Rule: {{ "key": "email", "allowed_pattern": "^[\\\\w.-]+@[\\\\w.-]+\\\\.\\\\w{{2,}}$" }}
SQL: SELECT COUNT(*) FROM transactions WHERE email !~ '^[\\\\w.-]+@[\\\\w.-]+\\\\.\\\\w{{2,}}$';

Example 7:
Rule: {{ "key": "country", "allowed_values": ["USA", "Canada", "UK", "India"] }}
SQL: SELECT COUNT(*) FROM transactions WHERE country NOT IN ('USA', 'Canada', 'UK', 'India');

Example 8:
Rule: {{ "key": "is_active", "allowed_values": [true, false] }}
SQL: SELECT COUNT(*) FROM transactions WHERE is_active NOT IN (true, false);

---

Now generate SQL query for:
Table name: {table_name}
Rule: {json.dumps(rule)}

Only return SQL. No explanation.
"""
    return examples
