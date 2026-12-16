resource "google_storage_bucket" "lab" {
  name          = local.name
  location      = "US"
  force_destroy = false
}

resource "google_pubsub_topic" "lab" {
  name = "${local.name}-topic"
}

resource "google_pubsub_subscription" "lab" {
  name                 = "${local.name}-pull"
  topic                = google_pubsub_topic.lab.id
  ack_deadline_seconds = 600
}

output "bucket" {
  value = google_storage_bucket.lab.name
}

output "topic" {
  value = google_pubsub_topic.lab.id
}

output "subscription" {
  value = google_pubsub_subscription.lab.id
}
