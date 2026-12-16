# Copyright IBM Corp. 2015, 2026
# SPDX-License-Identifier: BUSL-1.1

job "regional" {
  datacenters = ["dc1"]
  node_pool   = "default"

  meta {
    site = "shared"
    role = "job"
    team = "job"
  }

  multiregion {
    strategy {
      max_parallel = 2
    }

    region "west" {
      count       = 2
      datacenters = ["west-1"]
      node_pool   = "west-pool"
      meta {
        site = "pacific"
        role = "west"
        team = "west"
      }
    }

    region "east" {
      count = 1
    }

    region "north" {
      datacenters = ["north-1"]
    }
  }

  group "web" {
    count = 0
    meta {
      role = "group"
      team = "group"
    }

    update {
      max_parallel      = 1
      health_check      = "task_states"
      min_healthy_time  = "200ms"
      healthy_deadline  = "10s"
      progress_deadline = "30s"
    }

    restart {
      attempts = 0
      mode     = "fail"
    }

    reschedule {
      attempts  = 0
      unlimited = false
    }

    task "server" {
      driver = "raw_exec"
      meta {
        team = "task"
      }
      env {
        RELEASE = "stable"
      }
      config {
        command = "/bin/sh"
        args = ["-c", <<-EOF
          echo "$NOMAD_REGION $NOMAD_META_SITE $NOMAD_META_ROLE $NOMAD_META_TEAM $RELEASE"
          exec sleep 180
        EOF
        ]
      }
    }
  }
}
