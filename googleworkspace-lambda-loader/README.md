# Cartography Google Workspace Lambda Loader

Syncs a Google Workspace tenant into Neo4j. One Lambda (`src/handler.py`), one
state machine (`cartography-googleworkspace-lambda-sync`, one execution is one
invocation), one daily schedule (`cartography-googleworkspace-lambda-daily`,
08:45 UTC, created `ENABLED`).

## What it ingests

`cartography.intel.googleworkspace`, unchanged, in upstream's order: tenant,
users, OAuth apps, groups, devices. Devices need an edition that includes the
Cloud Identity Devices API.

```
(:GoogleWorkspaceTenant)-[:RESOURCE]->(:GoogleWorkspaceUser)
(:GoogleWorkspaceTenant)-[:RESOURCE]->(:GoogleWorkspaceGroup)
(:GoogleWorkspaceTenant)-[:RESOURCE]->(:GoogleWorkspaceOAuthApp)
(:GoogleWorkspaceUser)-[:AUTHORIZED]->(:GoogleWorkspaceOAuthApp)
(:GoogleWorkspaceUser|GoogleWorkspaceGroup)-[:MEMBER_OF|OWNER_OF]->(:GoogleWorkspaceGroup)
(:GoogleWorkspaceTenant)-[:RESOURCE]->(:GoogleWorkspaceDevice)
```

## Auth (no keys)

Keyless domain-wide delegation:

1. Workload Identity Federation (`../gcp/`) exchanges the Lambda role
   (`cartography-googleworkspace-loader-<region>`, name is
   load-bearing) for a token as the `cartography-workspace` service account.
2. The service account signs its own delegation assertion through the IAM
   Credentials `signJwt` API, with `subject = WorkspaceAdminEmail`.
3. Google returns a token acting as that admin, so cartography's
   `my_customer` calls resolve.

cartography's `start_googleworkspace_ingestion()` only accepts a key file or an
OAuth refresh token, so the handler builds these credentials and calls the
sync functions itself.

## Setup

1. Apply `../gcp/` (Terraform). Its outputs give `GcpServiceAccount`
   (`workspace_service_account_email`), `GcpWifAudience` and the client ID
   (`workspace_service_account_client_id`).
2. A super admin adds the client ID under **Admin console → Security → API
   controls → Domain-wide delegation** with these scopes:

   ```
   https://www.googleapis.com/auth/admin.directory.customer.readonly,https://www.googleapis.com/auth/admin.directory.user.readonly,https://www.googleapis.com/auth/admin.directory.user.security,https://www.googleapis.com/auth/cloud-identity.groups.readonly,https://www.googleapis.com/auth/cloud-identity.devices.readonly
   ```

3. `WorkspaceAdminEmail` must be a Workspace admin that can read users,
   groups, user security settings and devices. A non-admin gets `403 Not Authorized to
   access this resource/api`.

## Deploy

```sh
cp samconfig.example.toml samconfig.toml   # then edit
sam build --use-container
sam deploy
```

## Validate

```sh
aws stepfunctions start-execution --state-machine-arn <SyncStateMachineArn> --input '{}'
```

```cypher
MATCH (t:GoogleWorkspaceTenant)-[:RESOURCE]->(n)
RETURN t.id, labels(n)[0] AS kind, count(*) ORDER BY kind;
```

## Schedule

To pause it, set `GoogleWorkspaceLambdaSchedule.State` to `DISABLED` in
`template.yaml` and redeploy. A CLI change is reverted by the
next deploy.
