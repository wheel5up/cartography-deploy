"""
Cartography Google Workspace sync - Lambda handler.

AUTH (keyless domain-wide delegation)
-------------------------------------
1. Workload Identity Federation (../gcp/ Terraform) exchanges this Lambda's
   AWS role identity for a token as GCP_SERVICE_ACCOUNT. The pool provider
   only accepts the cartography-googleworkspace-loader-<region>
   assumed-role ARN.
2. The service account signs its own domain-wide delegation assertion through
   the IAM Credentials API (it holds serviceAccountTokenCreator on itself),
   with subject = GOOGLE_WORKSPACE_ADMIN. No key exists anywhere.
3. The resulting credentials act as that admin, so cartography's
   "my_customer" calls resolve.

If GCP_WIF_AUDIENCE is unset (local runs), Application Default Credentials
impersonate GCP_SERVICE_ACCOUNT instead.

SYNC
----
cartography's start_googleworkspace_ingestion() only accepts a key file or an
OAuth refresh token, so this handler builds the credentials and then runs the
same steps in the same order, unmodified: tenant, users, OAuth apps, groups,
devices. Devices need an edition that includes the Cloud Identity Devices API.

INVOCATION CONTRACT
-------------------
  {"update_tag"?: <int>}   omit to start a new run with a fresh tag

Returns:
  {"status": "SUCCEEDED"|"FAILED", "updateTag": ..., "customerId"?: ...,
   "durationSeconds": ..., "error"?: "..."}
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

import boto3
import neo4j

logger = logging.getLogger()
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))
logging.getLogger("neo4j.notifications").setLevel(logging.WARNING)
logging.getLogger("googleapiclient.discovery").setLevel(logging.WARNING)

CLOUD_PLATFORM = "https://www.googleapis.com/auth/cloud-platform"
TOKEN_URI = "https://oauth2.googleapis.com/token"

# Must match the scopes approved for the service account's client ID in the
# Admin console (Security > API controls > Domain-wide delegation).
WORKSPACE_SCOPES = [
    "https://www.googleapis.com/auth/admin.directory.customer.readonly",
    "https://www.googleapis.com/auth/admin.directory.user.readonly",
    "https://www.googleapis.com/auth/admin.directory.user.security",
    "https://www.googleapis.com/auth/cloud-identity.groups.readonly",
    "https://www.googleapis.com/auth/cloud-identity.devices.readonly",
]


def _get_sa_credentials(sa: str):
    """A token as the service account: WIF in Lambda, ADC locally."""
    import google.auth
    from google.auth import aws
    from google.auth import impersonated_credentials

    audience = os.environ.get("GCP_WIF_AUDIENCE", "")
    if audience:
        return aws.Credentials.from_info(
            {
                "type": "external_account",
                "audience": audience,
                "subject_token_type": "urn:ietf:params:aws:token-type:aws4_request",
                "token_url": "https://sts.googleapis.com/v1/token",
                "service_account_impersonation_url": (
                    "https://iamcredentials.googleapis.com/v1/projects/-/"
                    f"serviceAccounts/{sa}:generateAccessToken"
                ),
                "credential_source": {
                    # AWS creds and region come from the Lambda env vars;
                    # these URLs are only a fallback and are never hit here.
                    "environment_id": "aws1",
                    "region_url": "http://169.254.169.254/latest/meta-data/placement/availability-zone",
                    "url": "http://169.254.169.254/latest/meta-data/iam/security-credentials",
                    "regional_cred_verification_url": (
                        "https://sts.{region}.amazonaws.com"
                        "?Action=GetCallerIdentity&Version=2011-06-15"
                    ),
                },
            },
            scopes=[CLOUD_PLATFORM],
        )
    creds, _ = google.auth.default(scopes=[CLOUD_PLATFORM])
    return impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=sa,
        target_scopes=[CLOUD_PLATFORM],
    )


def _get_workspace_credentials():
    from google.auth import iam
    from google.auth.transport.requests import Request
    from google.oauth2 import service_account

    sa = os.environ["GCP_SERVICE_ACCOUNT"]
    admin = os.environ["GOOGLE_WORKSPACE_ADMIN"]
    request = Request()
    try:
        signer = iam.Signer(request, _get_sa_credentials(sa), sa)
        creds = service_account.Credentials(
            signer,
            service_account_email=sa,
            token_uri=TOKEN_URI,
            scopes=WORKSPACE_SCOPES,
            subject=admin,
        )
        # Fail fast with a clear error instead of deep inside cartography.
        creds.refresh(request)
    except Exception as exc:
        raise RuntimeError(
            f"Workspace credential exchange failed (service account={sa}, "
            f"admin={admin}): {exc}"
        ) from exc
    return creds


def _get_neo4j_password() -> str:
    """Neo4j password from SSM at invoke time, never a Lambda env var.
    NEO4J_PASSWORD_SSM_PARAM is the parameter NAME only."""
    response = boto3.client("ssm").get_parameter(
        Name=os.environ.get(
            "NEO4J_PASSWORD_SSM_PARAM", "/cartography/neo4j/password"
        ),
        WithDecryption=True,
    )
    return response["Parameter"]["Value"]


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    from cartography.intel.googleworkspace import _initialize_resources
    from cartography.intel.googleworkspace import devices
    from cartography.intel.googleworkspace import groups
    from cartography.intel.googleworkspace import oauth_apps
    from cartography.intel.googleworkspace import tenant
    from cartography.intel.googleworkspace import users

    start = time.time()
    update_tag = int(event.get("update_tag") or time.time())
    result: dict[str, Any] = {"status": "FAILED", "updateTag": update_tag}
    common_job_parameters: dict[str, Any] = {"UPDATE_TAG": update_tag}

    driver = None
    try:
        resources = _initialize_resources(_get_workspace_credentials())
        driver = neo4j.GraphDatabase.driver(
            os.environ["NEO4J_URI"],
            auth=("neo4j", _get_neo4j_password()),
            max_connection_lifetime=int(os.environ.get("NEO4J_MAX_CONNECTION_LIFETIME", "200")),
        )
        with driver.session(database=os.environ.get("NEO4J_DATABASE") or None) as session:
            customer_id = tenant.sync_googleworkspace_tenant(
                session, resources.admin, update_tag, common_job_parameters,
            )
            common_job_parameters["CUSTOMER_ID"] = customer_id
            result["customerId"] = customer_id
            user_ids = users.sync_googleworkspace_users(
                session, resources.admin, update_tag, common_job_parameters,
            )
            oauth_apps.sync_googleworkspace_oauth_apps(
                session, resources.admin, user_ids, update_tag, common_job_parameters,
            )
            groups.sync_googleworkspace_groups(
                session, resources.cloudidentity, update_tag, common_job_parameters,
            )
            devices.sync_googleworkspace_devices(
                session, resources.cloudidentity, update_tag, common_job_parameters,
            )
        result["status"] = "SUCCEEDED"
    except Exception as exc:  # noqa: BLE001 - surface to the state machine
        logger.exception("Google Workspace sync failed")
        result["error"] = f"{type(exc).__name__}: {exc}"[:2000]
    finally:
        if driver is not None:
            driver.close()
        result["durationSeconds"] = round(time.time() - start, 1)
    return result
