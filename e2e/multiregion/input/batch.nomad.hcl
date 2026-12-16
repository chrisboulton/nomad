# Copyright IBM Corp. 2015, 2026
# SPDX-License-Identifier: BUSL-1.1

job "regional-batch" {
  type = "batch"
  multiregion {
    region "west" {
      node_pool = "west-pool"
      count     = 2
    }
    region "east" {}
    region "north" {}
  }
  group "batch" {
    count = 0
    task "run" {
      driver = "raw_exec"
      config {
        command = "/bin/echo"
        args    = ["done"]
      }
    }
  }
}
