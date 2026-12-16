// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package agent

import (
	"strings"
	"testing"

	"github.com/hashicorp/nomad/ci"
	"github.com/hashicorp/nomad/jobspec2"
	"github.com/stretchr/testify/require"
)

func TestMultiregion_JobSpec(t *testing.T) {
	ci.Parallel(t)
	spec, err := jobspec2.Parse("example.nomad.hcl", strings.NewReader(`
job "docs" {
  datacenters = ["shared"]
  node_pool = "general"
  meta {
    first = "job"
    shared = "yes"
  }
  multiregion {
    strategy {
      max_parallel = 1
      on_failure = "fail_all"
    }
    region "west" {
      count = 2
      datacenters = ["west-1", "west-2"]
      node_pool = "regional"
      meta {
        first = "west"
        second = "west"
        third = "west"
      }
    }
    region "east" {
      count = 5
      meta {
        second = "east"
      }
    }
    region "north" {}
    region "south" { count = 0 }
  }
  group "worker" {
    count = 0
    meta {
      second = "group"
      third = "group"
    }
    task "exec" {
      driver = "exec"
      meta { third = "task" }
    }
  }
  group "controller" { count = 3 }
  group "default" {}
}`))
	require.NoError(t, err)
	job := ApiJobToStructJob(spec)
	require.Equal(t, 1, job.Multiregion.Strategy.MaxParallel)
	require.Equal(t, "fail_all", job.Multiregion.Strategy.OnFailure)
	for i, tc := range []struct {
		region      string
		count       int
		dcs         []string
		pool, first string
	}{
		{"west", 2, []string{"west-1", "west-2"}, "regional", "west"},
		{"east", 5, []string{"shared"}, "general", "job"},
		{"north", 1, []string{"shared"}, "general", "job"},
		{"south", 0, []string{"shared"}, "general", "job"},
	} {
		require.Equal(t, tc.region, job.Multiregion.Regions[i].Name)
		regional, err := job.ForRegion(tc.region)
		require.NoError(t, err)
		require.Equal(t, tc.region, regional.Region)
		require.Equal(t, tc.count, regional.LookupTaskGroup("worker").Count)
		require.Equal(t, 3, regional.LookupTaskGroup("controller").Count)
		require.Equal(t, 1, regional.LookupTaskGroup("default").Count)
		require.Equal(t, tc.dcs, regional.Datacenters)
		require.Equal(t, tc.pool, regional.NodePool)
		require.Equal(t, map[string]string{"first": tc.first, "second": "group", "third": "task", "shared": "yes"}, regional.CombinedTaskMeta("worker", "exec"))
		regional.Datacenters[0] = "changed"
		regional.Meta["shared"] = "changed"
	}
	require.Equal(t, 0, job.LookupTaskGroup("worker").Count)
	require.Equal(t, "west-1", job.Multiregion.Regions[0].Datacenters[0])
	_, err = job.ForRegion("unknown")
	require.ErrorContains(t, err, "unknown")
}
