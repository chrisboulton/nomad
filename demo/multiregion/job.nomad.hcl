# Copyright IBM Corp. 2015, 2026
# SPDX-License-Identifier: MPL-2.0

# Use the region and datacenter names from your federation.
job "regional-web" {
  datacenters = ["dc1"]

  meta {
    site = "shared"
    team = "web"
  }

  multiregion {
    strategy {
      # Start east after west completes its local deployment.
      max_parallel = 1
      on_failure   = "fail_all"
    }

    region "west" {
      count       = 2
      datacenters = ["west-1", "west-2"]
      node_pool   = "default"

      # Override site while keeping the job's team.
      meta {
        site = "pacific"
      }
    }

    # East inherits dc1 and both job metadata values.
    region "east" {
      count = 5
    }
  }

  update {
    auto_revert = true
  }

  group "web" {
    # Only an explicit zero opts this group into the regional count.
    count = 0

    task "nginx" {
      driver = "docker"

      config {
        image = "nginx:alpine"
      }
    }
  }
}
