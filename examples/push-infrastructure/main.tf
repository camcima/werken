# A Pub/Sub push subscription for a Werken service on Cloud Run: OIDC auth, a dead-letter policy
# and a retry policy. Not a pnpm package; copy it into your own infrastructure repository.
#
# The Cloud Run service itself is assumed to exist (here as var.service_name) and to require
# authentication. Never deploy it with --allow-unauthenticated.

terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.0"
    }
  }
}

variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "service_name" {
  description = "The Cloud Run service that runs Werken in push mode."
  type        = string
}

variable "service_url" {
  description = "The service's URL, without a path, e.g. https://worker-abc123-ew.a.run.app."
  type        = string
}

variable "push_path" {
  description = "Must equal push.path in the Werken options."
  type        = string
  default     = "/internal/pubsub/push"
}

data "google_project" "this" {
  project_id = var.project_id
}

locals {
  # The identity Pub/Sub uses to publish to the dead-letter topic and to acknowledge.
  pubsub_service_agent = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

# The only principal allowed to call the service. Put its email in push.auth.allowedServiceAccounts.
resource "google_service_account" "push_invoker" {
  project      = var.project_id
  account_id   = "pubsub-push-invoker"
  display_name = "Pub/Sub push invoker"
}

resource "google_cloud_run_v2_service_iam_member" "push_invoker" {
  project  = var.project_id
  location = var.region
  name     = var.service_name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.push_invoker.email}"
}

# Pub/Sub mints the OIDC token as this account, so the service agent may act as it.
resource "google_service_account_iam_member" "token_creator" {
  service_account_id = google_service_account.push_invoker.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = local.pubsub_service_agent
}

resource "google_pubsub_topic" "events" {
  project = var.project_id
  name    = "shipment-events"
}

resource "google_pubsub_topic" "dead_letter" {
  project = var.project_id
  name    = "shipment-events-dead-letter"
}

resource "google_pubsub_subscription" "push" {
  project = var.project_id
  name    = "shipment-events-push"
  topic   = google_pubsub_topic.events.id

  # Handlers must finish inside this. Keep push.handlerTimeoutMs below it (60000 ms by default).
  ack_deadline_seconds = 120

  push_config {
    push_endpoint = "${var.service_url}${var.push_path}"

    oidc_token {
      service_account_email = google_service_account.push_invoker.email
      # Must equal push.auth.audience. The service URL is the usual choice.
      audience = var.service_url
    }

    # Unwrapped delivery with metadata: the body is the raw message data, and Pub/Sub sends its
    # metadata as x-goog-pubsub-* headers and each attribute as a header. ce-* headers appear only
    # because Werken publishes the CloudEvents context as ce- attributes, which is what makes the
    # request look like CloudEvents binary mode; Pub/Sub itself knows nothing of CloudEvents.
    # Wrapped (the default, no block) is recommended: it has no header-size limits, and
    # an unwrapped dead-lettered copy loses every attribute that is not ce-* or googclient_*.
    # no_wrapper {
    #   write_metadata = true
    # }
  }

  # Push has no permanent-failure status, so this policy is the only thing that stops a poison
  # message from being retried until it expires. Every push subscription needs one.
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = 10
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }
}

# Pub/Sub forwards dead-lettered messages as the service agent, and must be able to acknowledge
# them on the source subscription.
resource "google_pubsub_topic_iam_member" "dead_letter_publisher" {
  project = var.project_id
  topic   = google_pubsub_topic.dead_letter.name
  role    = "roles/pubsub.publisher"
  member  = local.pubsub_service_agent
}

resource "google_pubsub_subscription_iam_member" "source_subscriber" {
  project      = var.project_id
  subscription = google_pubsub_subscription.push.name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_service_agent
}
