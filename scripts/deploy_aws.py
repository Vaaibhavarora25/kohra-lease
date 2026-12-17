"""Package Kohra Lease pure-Python bundle, upload to S3, and deploy CloudFormation stack."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT / "src" / "kohra"
DIST_ZIP = ROOT / "dist" / "kohra_lambda.zip"
TEMPLATE_PATH = ROOT / "infra" / "template.yaml"
STACK_NAME = os.environ.get("KOHRA_STACK_NAME", "kohra-lease")
PROFILE = os.environ.get("AWS_PROFILE", "aws-project")
REGION = os.environ.get("AWS_REGION", "ap-southeast-2")


def build_zip() -> tuple[Path, str]:
    """Create deterministic Lambda zip containing kohra/ package and static UI."""
    DIST_ZIP.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(DIST_ZIP, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(SRC_DIR.rglob("*")):
            if file_path.is_dir() or "__pycache__" in file_path.parts:
                continue
            arcname = Path("kohra") / file_path.relative_to(SRC_DIR)
            info = zipfile.ZipInfo(str(arcname).replace("\\", "/"), date_time=(2026, 12, 17, 0, 0, 0))
            info.external_attr = 0o644 << 16
            zf.writestr(info, file_path.read_bytes())
    digest = hashlib.sha256(DIST_ZIP.read_bytes()).hexdigest()[:12]
    return DIST_ZIP, digest


def ensure_deploy_bucket(session: boto3.Session, account_id: str) -> str:
    """Create or reuse regional artifact bucket in ap-southeast-2."""
    bucket = f"kohra-deploy-{account_id}-{REGION}"
    s3 = session.client("s3", region_name=REGION)
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(
            Bucket=bucket,
            CreateBucketConfiguration={"LocationConstraint": REGION},
        )
    return bucket


def deploy() -> dict[str, str]:
    """Upload bundle to S3, deploy CloudFormation stack, and refresh Lambda code."""
    zip_path, digest = build_zip()
    session = boto3.Session(profile_name=PROFILE, region_name=REGION)
    sts = session.client("sts")
    account_id = sts.get_caller_identity()["Account"]
    bucket = ensure_deploy_bucket(session, account_id)
    key = f"builds/kohra-{digest}.zip"

    s3 = session.client("s3")
    s3.upload_file(str(zip_path), bucket, key)
    print(f"Uploaded {zip_path.name} ({zip_path.stat().st_size} bytes) -> s3://{bucket}/{key}")

    cfn = session.client("cloudformation")
    params = [
        {"ParameterKey": "CodeS3Bucket", "ParameterValue": bucket},
        {"ParameterKey": "CodeS3Key", "ParameterValue": key},
        {
            "ParameterKey": "BedrockModelId",
            "ParameterValue": os.environ.get("BEDROCK_MODEL_ID", "apac.amazon.nova-lite-v1:0"),
        },
    ]
    template_body = TEMPLATE_PATH.read_text(encoding="utf-8")

    try:
        cfn.describe_stacks(StackName=STACK_NAME)
        stack_exists = True
    except ClientError:
        stack_exists = False

    if not stack_exists:
        print(f"Creating CloudFormation stack {STACK_NAME} in {REGION}...")
        cfn.create_stack(
            StackName=STACK_NAME,
            TemplateBody=template_body,
            Parameters=params,
            Capabilities=["CAPABILITY_IAM"],
        )
        waiter = cfn.get_waiter("stack_create_complete")
        waiter.wait(StackName=STACK_NAME)
    else:
        print(f"Updating CloudFormation stack {STACK_NAME} in {REGION}...")
        try:
            cfn.update_stack(
                StackName=STACK_NAME,
                TemplateBody=template_body,
                Parameters=params,
                Capabilities=["CAPABILITY_IAM"],
            )
            waiter = cfn.get_waiter("stack_update_complete")
            waiter.wait(StackName=STACK_NAME)
        except ClientError as exc:
            if "No updates are to be performed" not in str(exc):
                raise
            print("Stack template unchanged; refreshing Lambda code directly.")

    lam = session.client("lambda")
    for suffix in ("api", "watchdog-check", "watchdog-escalate", "sqs-consumer"):
        fn_name = f"{STACK_NAME}-{suffix}"
        lam.update_function_code(FunctionName=fn_name, S3Bucket=bucket, S3Key=key)
        waiter = lam.get_waiter("function_updated_v2")
        waiter.wait(FunctionName=fn_name)

    stack = cfn.describe_stacks(StackName=STACK_NAME)["Stacks"][0]
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack.get("Outputs", [])}
    print(json.dumps(outputs, indent=2))
    return outputs


if __name__ == "__main__":
    try:
        deploy()
    except Exception as exc:
        print(f"Deploy failed: {exc}", file=sys.stderr)
        sys.exit(1)
