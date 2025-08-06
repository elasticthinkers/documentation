import json
import requests

LAMBDA_SECRET_API = "https://pil9maduj9.execute-api.us-east-1.amazonaws.com/default/get_secrets"

def get_secrets():
    payload = {
        "key": ["FLASK_SERVER"]
    }
    response = requests.post(LAMBDA_SECRET_API, json=payload)
    response.raise_for_status()
    return response.json()

def lambda_handler(event, context):
    try:
        # Step 1: Fetch FLASK_SERVER from secrets manager
        secrets = get_secrets()
        flask_server = secrets["FLASK_SERVER"]
        if not flask_server:
            raise ValueError("FLASK_SERVER not found in secrets")

        # Step 2: GET evaluation data
        read_url = f"http://{flask_server}/evaluation/read/all"
        read_response = requests.get(read_url)
        read_response.raise_for_status()
        eval_data = read_response.json()

        if eval_data.get("status") != "success" or "data" not in eval_data:
            raise ValueError("Invalid response from evaluation read endpoint")

        records = eval_data["data"]
        total_tables = eval_data["count"]

        # Step 3: Aggregate values
        total_row_mismatch = sum(r["rows_mismatch_count"] for r in records)
        total_column_mismatch = sum(r["columns_mismatch_count"] for r in records)
        total_volume_mismatch = sum(r["value_mismatch_count"] for r in records)

        total_validator_run_count = sum(r["validator_agent_run_count"] for r in records)
        total_remediation_run_count = sum(r["remediation_agent_count"] for r in records)

        total_duration_validator = sum(r["validator_agent_total_duration"] for r in records)
        total_duration_remediation = sum(r["remediation_agent_total_duration"] for r in records)
        total_duration_quality_rule = sum(r["quality_rule_agent_total_duration"] for r in records)

        # Step 4: Compute averages
        avg_row_mismatch_per_table = round(total_row_mismatch / total_tables)
        avg_column_mismatch_per_table = round(total_column_mismatch / total_tables)
        avg_volume_mismatch_per_table = round(total_volume_mismatch / total_tables)

        avg_run_count_validator_agent_per_table = round(total_validator_run_count / total_tables)
        avg_run_count_remediation_agent_per_table = round(total_remediation_run_count / total_tables)

        avg_duration_validator_agent_per_table = round(total_duration_validator / total_tables)
        avg_duration_remediation_agent_per_table = round(total_duration_remediation / total_tables)
        avg_duration_quality_rule_agent_per_table = round(total_duration_quality_rule / total_tables)

        # Step 5: POST update to /evaluation/update
        update_url = f"http://{flask_server}/evaluation/update"
        payload = {
            "agent": "evaluation",
            "avg_row_mismatch_per_table": avg_row_mismatch_per_table,
            "avg_column_mismatch_per_table": avg_column_mismatch_per_table,
            "avg_volume_mismatch_per_table": avg_volume_mismatch_per_table,
            "avg_run_count_validator_agent_per_table": avg_run_count_validator_agent_per_table,
            "avg_run_count_remediation_agent_per_table": avg_run_count_remediation_agent_per_table,
            "avg_duration_validator_agent_per_table": avg_duration_validator_agent_per_table,
            "avg_duration_remediation_agent_per_table": avg_duration_remediation_agent_per_table,
            "avg_duration_quality_rule_agent_per_table": avg_duration_quality_rule_agent_per_table
        }

        update_response = requests.post(update_url, json=payload)
        update_response.raise_for_status()

        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Evaluation metrics updated successfully",
                "response": update_response.json()
            })
        }

    except Exception as e:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)})
        }