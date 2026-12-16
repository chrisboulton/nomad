// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package command

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/cli"
	"github.com/hashicorp/nomad/api"
	"github.com/hashicorp/nomad/ci"
	"github.com/hashicorp/nomad/command/agent"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// All commands use the east HTTP endpoint, including requests targeting west.
func multiregionAgents(t *testing.T) (*api.Client, string) {
	t.Helper()
	east, client, addr := testServer(t, true, func(c *agent.Config) {
		c.Region, c.Datacenter = "east", "east-1"
	})
	_, west, _ := testServer(t, true, func(c *agent.Config) {
		c.Region, c.Datacenter = "west", "west-1"
	})
	_, err := west.Agent().Join(east.GetConfig().AdvertiseAddrs.Serf)
	require.NoError(t, err)
	for _, c := range []*api.Client{client, west} {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			regions, err := c.Regions().List()
			require.NoError(check, err)
			require.Equal(check, []string{"east", "west"}, regions)
		}, 10*time.Second, 50*time.Millisecond)
		waitForNodes(t, c)
	}
	return client, addr
}

func waitForRegionalStatus(t *testing.T, client *api.Client, job, region, status string) string {
	t.Helper()
	var id string
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		d, _, err := client.Jobs().LatestDeployment(job, &api.QueryOptions{Region: region})
		require.NoError(check, err)
		require.NotNil(check, d)
		require.Equal(check, status, d.Status, "%s in %s", job, region)
		id = d.ID
	}, 15*time.Second, 50*time.Millisecond)
	return id
}

func TestJobStatusCommand_Multiregion(t *testing.T) {
	ci.Parallel(t)
	client, addr := multiregionAgents(t)
	const spec = `
job "regional" {
  multiregion {
    strategy { max_parallel = 1 }
    region "west" {
      count = 2
      datacenters = ["west-1"]
    }
    region "east" {
      count = 1
      datacenters = ["east-1"]
    }
  }
  group "web" {
    count = 0
    update { min_healthy_time = "100ms" }
    task "server" {
      driver = "mock_driver"
      config { run_for = "2m" }
    }
  }
}`
	ui := cli.NewMockUi()
	address := "-address=" + addr
	plan := &JobPlanCommand{Meta: Meta{Ui: ui}, JobGetter: JobGetter{testStdin: strings.NewReader(spec)}}
	// Exit 1 means a successful plan that would place allocations.
	require.Equal(t, 1, plan.Run([]string{address, "-json-output", "-"}), ui.ErrorWriter.String())
	var plans map[string]api.JobPlanResponse
	require.NoError(t, json.Unmarshal(ui.OutputWriter.Bytes(), &plans))
	require.Len(t, plans, 2)
	for region, count := range map[string]uint64{"west": 2, "east": 1} {
		require.NotNil(t, plans[region].Annotations)
		require.Equal(t, count, plans[region].Annotations.DesiredTGUpdates["web"].Place)
		jobs, _, err := client.Jobs().List(&api.QueryOptions{Region: region})
		require.NoError(t, err)
		require.Empty(t, jobs)
	}

	run := &JobRunCommand{Meta: Meta{Ui: ui}, JobGetter: JobGetter{testStdin: strings.NewReader(spec)}}
	require.Zero(t, run.Run([]string{address, "-"}), ui.ErrorWriter.String())
	require.Contains(t, ui.OutputWriter.String(), "Job registration successful")
	west := waitForRegionalStatus(t, client, "regional", "west", "successful")
	east := waitForRegionalStatus(t, client, "regional", "east", "successful")

	ui.OutputWriter.Reset()
	status := &JobStatusCommand{Meta: Meta{Ui: ui}}
	require.Zero(t, status.Run([]string{address, "-region=west", "regional"}), ui.ErrorWriter.String())
	output := strings.Join(strings.Fields(ui.OutputWriter.String()), " ")
	require.Contains(t, output, "Multiregion Deployment")
	require.Contains(t, output, "west "+west[:8]+" successful")
	require.Contains(t, output, "east "+east[:8]+" successful")

	stop := &JobStopCommand{Meta: Meta{Ui: ui}}
	require.Zero(t, stop.Run([]string{address, "-global", "-detach", "regional"}), ui.ErrorWriter.String())
	for _, region := range []string{"west", "east"} {
		job, _, err := client.Jobs().Info("regional", &api.QueryOptions{Region: region})
		require.NoError(t, err)
		require.True(t, *job.Stop, region)
	}
}

func TestDeploymentStatusCommand_Multiregion(t *testing.T) {
	ci.Parallel(t)
	client, addr := multiregionAgents(t)
	address := "-address=" + addr
	job := testMultiRegionJob("regional", "east", "east-1")
	job.Multiregion.Strategy = &api.MultiregionStrategy{MaxParallel: new(1), OnFailure: new("fail_local")}
	// Keep west running until the operator fails it, regardless of test speed.
	job.Multiregion.Regions[1].Datacenters = []string{"no-clients"}
	job.TaskGroups[0].Update = &api.UpdateStrategy{MinHealthyTime: new(100 * time.Millisecond)}
	_, _, err := client.Jobs().Register(job, nil)
	require.NoError(t, err)
	east := waitForRegionalStatus(t, client, *job.ID, "east", "blocked")
	west := waitForRegionalStatus(t, client, *job.ID, "west", "running")

	ui := cli.NewMockUi()
	fail := &DeploymentFailCommand{Meta: Meta{Ui: ui}}
	require.Zero(t, fail.Run([]string{address, "-region=west", "-detach", west}), ui.ErrorWriter.String())

	status := &DeploymentStatusCommand{Meta: Meta{Ui: ui}}
	ui.OutputWriter.Reset()
	require.Zero(t, status.Run([]string{address, "-verbose", east}), ui.ErrorWriter.String())
	output := strings.Join(strings.Fields(ui.OutputWriter.String()), " ")
	require.Contains(t, output, "Multiregion Deployment")
	require.Contains(t, output, "east "+east+" blocked")
	require.Contains(t, output, "west "+west+" failed")

	unblock := &DeploymentUnblockCommand{Meta: Meta{Ui: ui}}
	require.Zero(t, unblock.Run([]string{address, east}), ui.ErrorWriter.String())
	require.Contains(t, ui.OutputWriter.String(), "unblocked")
	require.Equal(t, east, waitForRegionalStatus(t, client, *job.ID, "east", "successful"))
	require.Equal(t, west, waitForRegionalStatus(t, client, *job.ID, "west", "failed"))
}
