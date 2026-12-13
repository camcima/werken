# Push subscription infrastructure

Terraform and `gcloud` for a Pub/Sub push subscription that delivers to a Werken service on Cloud
Run. This directory is not a pnpm package and is not built or tested; copy what you need. The
service-side setup is in the root README under
[Push delivery](../../README.md#push-delivery).

What it sets up:

- A service account, `pubsub-push-invoker`, with `roles/run.invoker` on the service and nothing
  else. Pub/Sub signs its OIDC token as this account.
- A topic, a dead-letter topic and a push subscription with a 120 second ack deadline, a dead-letter
  policy (10 attempts) and an exponential retry policy (10 to 600 seconds).
- `roles/iam.serviceAccountTokenCreator` on the invoker account for the Pub/Sub service agent.
  Pub/Sub mints each push request's OIDC token as the invoker account, and this grant is what lets
  it. Newer projects grant this implicitly; older ones need it written out, and keeping it where it
  is already implied is harmless.
- `roles/pubsub.publisher` on the dead-letter topic and `roles/pubsub.subscriber` on the
  subscription for the Pub/Sub service agent, which dead-lettering needs.

The Pub/Sub service agent (`service-PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com`) exists
only once Pub/Sub has been used in the project. On a fresh project the grants above fail because the
account is not there yet; create it first with
`gcloud beta services identity create --service=pubsub --project PROJECT`.

Match these to the Werken options:

| Infrastructure                     | Werken option                                  |
| ---------------------------------- | ---------------------------------------------- |
| `push_endpoint` path               | `push.path` (default `/internal/pubsub/push`)  |
| `oidc_token.audience`              | `push.auth.audience`                           |
| `oidc_token.service_account_email` | an entry of `push.auth.allowedServiceAccounts` |
| `ack_deadline_seconds`             | above `push.handlerTimeoutMs` (default 60000)  |

Do not deploy the service with `--allow-unauthenticated`. Cloud Run IAM is the primary gate, and the
service account above is the only principal that should hold Invoker.

## Terraform

```bash
terraform init
terraform apply \
  -var project_id=my-project -var region=europe-west1 \
  -var service_name=shipment-worker \
  -var service_url=https://shipment-worker-abc123-ew.a.run.app
```

## The same with gcloud

```bash
PROJECT=my-project
REGION=europe-west1
SERVICE=shipment-worker
URL=https://shipment-worker-abc123-ew.a.run.app
INVOKER=pubsub-push-invoker@${PROJECT}.iam.gserviceaccount.com
PROJECT_NUMBER=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
AGENT=service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com

gcloud iam service-accounts create pubsub-push-invoker --project "$PROJECT"

gcloud run services add-iam-policy-binding "$SERVICE" --project "$PROJECT" --region "$REGION" \
  --member "serviceAccount:$INVOKER" --role roles/run.invoker

gcloud iam service-accounts add-iam-policy-binding "$INVOKER" --project "$PROJECT" \
  --member "serviceAccount:$AGENT" --role roles/iam.serviceAccountTokenCreator

gcloud pubsub topics create shipment-events --project "$PROJECT"
gcloud pubsub topics create shipment-events-dead-letter --project "$PROJECT"

gcloud pubsub subscriptions create shipment-events-push --project "$PROJECT" \
  --topic shipment-events \
  --ack-deadline 120 \
  --push-endpoint "$URL/internal/pubsub/push" \
  --push-auth-service-account "$INVOKER" \
  --push-auth-token-audience "$URL" \
  --dead-letter-topic shipment-events-dead-letter \
  --max-delivery-attempts 10 \
  --min-retry-delay 10s \
  --max-retry-delay 600s

gcloud pubsub topics add-iam-policy-binding shipment-events-dead-letter --project "$PROJECT" \
  --member "serviceAccount:$AGENT" --role roles/pubsub.publisher

gcloud pubsub subscriptions add-iam-policy-binding shipment-events-push --project "$PROJECT" \
  --member "serviceAccount:$AGENT" --role roles/pubsub.subscriber
```

To receive unwrapped messages with metadata instead of the default wrapped format, add
`--push-no-wrapper --push-no-wrapper-write-metadata` to the `subscriptions create` command, or
uncomment the `no_wrapper` block in `main.tf`. Wrapped is recommended; unwrapped subscriptions carry
only `ce-*` and `googclient_*` attributes through to a dead-lettered copy.
