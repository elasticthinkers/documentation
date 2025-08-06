import json
import requests
import boto3
import yaml
from botocore.exceptions import ClientError
from datetime import datetime

# Lambda API Gateway endpoint to fetch secrets
LAMBDA_SECRET_API = "https://pil9maduj9.execute-api.us-east-1.amazonaws.com/default/get_secrets"

# Fetch secrets from Lambda
def get_secrets():
    payload = {
            "key": ["AWS_SESSION_TOKEN","AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_S3_BUCKET_NAME", "SENDER_MAIL", "BEDROCK_MODEL_ID"]
        } 
    response = requests.post(LAMBDA_SECRET_API, json=payload)
    response.raise_for_status()
    return response.json()

SECRETS = get_secrets()
S3_BUCKET = SECRETS["AWS_S3_BUCKET_NAME"]
SENDER_EMAIL = SECRETS["SENDER_MAIL"]
BEDROCK_MODEL_ID = SECRETS["BEDROCK_MODEL_ID"]
S3_KEY = "notification/notifiers_list.yaml"
model_id = secrets["BEDROCK_MODEL_ID"]
AWS_REGION = secrets["AWS_REGION"]

# --- AWS Clients ---
client = boto3.client("bedrock-runtime", region_name=AWS_REGION)

s3_client = boto3.client(
    "s3",
    aws_access_key_id=SECRETS["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=SECRETS["AWS_SECRET_ACCESS_KEY"],
    aws_session_token=SECRETS["AWS_SESSION_TOKEN"]
)

ses_client = boto3.client(
    "ses",
    aws_access_key_id=SECRETS["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=SECRETS["AWS_SECRET_ACCESS_KEY"],
    aws_session_token=SECRETS["AWS_SESSION_TOKEN"]
)

# --- Load notifier config from S3 YAML ---
def load_notifier_list():
    try:
        response = s3_client.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
        return yaml.safe_load(response['Body'].read())
    except ClientError as e:
        print(f"Error loading notifier list: {e}")
        return None

# --- Determine recipients ---
def get_recipients(notifier_type, notifier_data):
    recipients = {"Name": [], "Email": []}
    if notifier_type == "issue":
        for section in ["Issue", "Both"]:
            recipients["Name"].extend(notifier_data.get(section, {}).get("Name", []))
            recipients["Email"].extend(notifier_data.get(section, {}).get("Email", []))
    elif notifier_type == "fixed":
        for section in ["Fix", "Both"]:
            recipients["Name"].extend(notifier_data.get(section, {}).get("Name", []))
            recipients["Email"].extend(notifier_data.get(section, {}).get("Email", []))
    return recipients

# --- Generate message from Bedrock ---
def generate_message_bedrock(notify_type, agent, details, timestamp, source_table, target_table, recipient_names):
    system_prompt = "You are MigrateGuard Notifier Agent. Generate themed, professional notifications."
    user_prompt = f"""
Notification Type: {"Fix" if notify_type == "fixed" else "Issue"}
Agent: {agent}
Timestamp: {timestamp}
Source Table: {source_table}
Target Table: {target_table}
Details: {details}
Recipients: {', '.join(recipient_names)}

Rules:
- Start with "Hi [names]"
- Use urgent tone for issues, positive tone for fixes
- Include:
  - Type
  - Source Table
  - Target Table
  - Description
  - Agent
  - Timestamp
- End with: "Thank you, MigrateGuard"
- No markdown or HTML
"""
    try:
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

    except Exception as e:
        print(f"Bedrock error: {e}")
        return (
            f"Hi {', '.join(recipient_names)}\n\n"
            f"Type: {notify_type.capitalize()}\n"
            f"Source Table: {source_table}\n"
            f"Target Table: {target_table}\n"
            f"Description: {details}\n"
            f"From Agent: {agent}\n"
            f"Timestamp: {timestamp}\n\n"
            f"Thank you,\nMigrateGuard"
        )

# --- HTML Email Formatter ---
def generate_html_email(message_text, notify_type):
    header_color = "#D9534F" if notify_type == "issue" else "#5CB85C"
    title_text = "🚨 Issue Alert" if notify_type == "issue" else "✅ Fix Notification"

    html = f"""
    <html>
    <body style="font-family: Arial, sans-serif;">
      <div style="padding: 20px; border: 1px solid #ddd; border-radius: 8px; max-width: 600px; margin: auto;">
        <h2 style="color: {header_color};">{title_text}</h2>
        <pre style="white-space: pre-wrap;">{message_text}</pre>
        <p style="color: #888; font-size: 12px;">Sent by MigrateGuard Notifier Agent</p>
      </div>
    </body>
    </html>
    """
    return html

# --- Email Sender ---
def send_email(subject, text_body, html_body, recipients):
    try:
        response = ses_client.send_email(
            Source=SENDER_EMAIL,
            Destination={'ToAddresses': recipients},
            Message={
                'Subject': {'Data': subject},
                'Body': {
                    'Text': {'Data': text_body},
                    'Html': {'Data': html_body}
                }
            }
        )
        print("SES response:", response)
        return True
    except ClientError as e:
        print("SES send error:", e.response['Error'])
        return False

# --- Lambda Handler ---
def lambda_handler(event, context):
    # Parse input body
    if 'body' in event:
        try:
            event = json.loads(event['body'])
        except Exception as e:
            return {"statusCode": 400, "body": json.dumps({"error": "Malformed JSON body", "details": str(e)})}

    notify_type = event.get("type")
    timestamp = event.get("timestamp", datetime.utcnow().isoformat() + "Z")
    agent = event.get("agent", "UnknownAgent")
    details = event.get("details", "No details provided")
    source_table = event.get("source_table", "UnknownSourceTable")
    target_table = event.get("target_table", "UnknownTargetTable")

    if notify_type not in ["issue", "fixed"]:
        return {"statusCode": 400, "body": json.dumps({"error": "Invalid type. Must be 'issue' or 'fixed'"})}

    notifier_data = load_notifier_list()
    if not notifier_data:
        return {"statusCode": 500, "body": json.dumps({"error": "Failed to load notifier list"})}

    recipients = get_recipients(notify_type, notifier_data)
    if not recipients["Email"]:
        return {"statusCode": 404, "body": json.dumps({"error": "No recipients found"})}

    message_text = generate_message_bedrock(
        notify_type, agent, details, timestamp,
        source_table, target_table, recipients["Name"]
    )
    html_body = generate_html_email(message_text, notify_type)
    subject = f"MigrateGuard Notification: {'Fix' if notify_type == 'fixed' else 'Issue'}"
    success = send_email(subject, message_text, html_body, recipients["Email"])

    return {
        "statusCode": 200 if success else 500,
        "body": json.dumps({
            "status": "success" if success else "failed",
            "recipients": recipients["Email"]
        })
    }