import json
import boto3
import requests
from datetime import datetime

# AWS Clients
logs_client = boto3.client('logs')

# Constants
LOG_GROUP = '/migrateguard/logs'
LAMBDA_SECRET_API = "https://pil9maduj9.execute-api.us-east-1.amazonaws.com/default/get_secrets"

# Fetch secrets from another Lambda
def get_secrets():
    payload = {
            "key": ["FLASK_SERVER","BEDROCK_MODEL_ID","AWS_REGION"]
    }
    response = requests.post(LAMBDA_SECRET_API, json=payload)
    response.raise_for_status()
    return response.json()

secrets = get_secrets()
model_id = secrets["BEDROCK_MODEL_ID"]
AWS_REGION = secrets["AWS_REGION"]

# Create a Bedrock Runtime client in the AWS Region of your choice.
client = boto3.client("bedrock-runtime", region_name=AWS_REGION)

# Function to enhance log details via Bedrock Claude
def enhance_log_details(details):
    prompt = f"""
    Convert the following system log detail into a professional, user-friendly message:

    "{details}"

    Response:
    """
    # Format the request payload using the model's native structure.
    native_request = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 100000,
        "temperature": 0.5,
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

    return response_body

# Send log to CloudWatch
def send_to_cloudwatch(run_id, log_data):
    try:
        logs_client.create_log_group(logGroupName=LOG_GROUP)
    except logs_client.exceptions.ResourceAlreadyExistsException:
        pass

    try:
        logs_client.create_log_stream(logGroupName=LOG_GROUP, logStreamName=run_id)
    except logs_client.exceptions.ResourceAlreadyExistsException:
        pass

    try:
        response = logs_client.describe_log_streams(
            logGroupName=LOG_GROUP, logStreamNamePrefix=run_id
        )
        token = response['logStreams'][0].get('uploadSequenceToken')
    except Exception:
        token = None

    event = {
        'logGroupName': LOG_GROUP,
        'logStreamName': run_id,
        'logEvents': [{
            'timestamp': int(datetime.utcnow().timestamp() * 1000),
            'message': json.dumps(log_data)
        }]
    }

    if token:
        event['sequenceToken'] = token

    logs_client.put_log_events(**event)

# Main Lambda handler
def lambda_handler(event, context):
    try:
        # Parse input
        body = json.loads(event.get("body", "{}"))
        log_data = body.get("log_add")

        if not run_id or not log_data:
            return {
                "statusCode": 400,
                "body": json.dumps({"error": "Missing 'run_id' or 'log'"})
            }

        # Enhance details using Bedrock
        if "details" in log_data:
            try:
                log_data["details"] = enhance_log_details(log_data["details"])
            except Exception as e:
                # Log enhancement failure, proceed with original details
                log_data["details"] = f"{log_data['details']} (original - enhancement failed: {str(e)})"


        
        # Fetch FLASK_SERVER URL
        flask_server_url = secrets.get("FLASK_SERVER")

        if not flask_server_url:
            return {
                "statusCode": 500,
                "body": json.dumps({"error": "FLASK_SERVER not found in secrets"})
            }

        # Send log to Flask server
        response = requests.put(
            f"{flask_server_url}/log/update/logarray",
            json=log_data,
            timeout=10
        )
        response.raise_for_status()

        # Log to CloudWatch
        send_to_cloudwatch(run_id, log_data)

        return {
            "statusCode": 200,
            "body": json.dumps({
                "message": "Log successfully processed",
                "flask_response": response.json()
            })
        }

    except requests.exceptions.RequestException as e:
        return {
            "statusCode": 502,
            "body": json.dumps({"error": "Failed to reach Flask server", "details": str(e)})
        }

    except Exception as e:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": "Internal error", "details": str(e)})
        }