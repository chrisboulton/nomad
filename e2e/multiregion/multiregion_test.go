// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package multiregion

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/hashicorp/nomad/e2e/execagent"
	"github.com/hashicorp/nomad/helper/discover"
	"github.com/hashicorp/nomad/helper/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	timeout = 30 * time.Second
	poll    = 100 * time.Millisecond
)

func TestMultiregion(t *testing.T) {
	if os.Getenv("NOMAD_E2E_MULTIREGION") != "1" {
		t.Skip("set NOMAD_E2E_MULTIREGION=1 to run local agents with raw_exec")
	}

	f := startFederation(t)
	t.Run("regional overrides", f.testOverrides)
	t.Run("region changes", f.testRegionChanges)
	t.Run("local replacement", f.testReplacement)
	t.Run("ordered canaries", f.testCanaries)
	t.Run("failure", f.testFailure)
	t.Run("system", f.testSystem)
	t.Run("batch", f.testBatch)
	t.Run("parameterized", f.testParameterized)
	t.Run("periodic", f.testPeriodic)
}

// Each region has its own server, client and Raft state. The tests exercise
// the federation through the public HTTP API.
type federation map[string]*api.Client

func startFederation(t *testing.T) federation {
	t.Helper()
	binary, err := discover.NomadExecutable()
	require.NoError(t, err)
	// Keep allocation paths short enough for the Unix task API socket.
	dir, err := os.MkdirTemp("", "mr")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, os.RemoveAll(dir)) })
	f := make(federation)
	var peers []string
	for _, region := range []string{"west", "east", "north"} {
		dc := region + "-1"
		if region == "east" {
			dc = "dc1"
		}
		config := fmt.Sprintf(`
region = %q
datacenter = %q
bind_addr = "127.0.0.1"
disable_update_check = true
leave_on_interrupt = true
consul {
  auto_advertise = false
  client_auto_join = false
  server_auto_join = false
}
server { num_schedulers = 2 }
client { options = { "driver.allowlist" = "raw_exec" } }
`, region, dc)
		var log bytes.Buffer
		agent, err := execagent.NewSingleModeAgent(binary, dir, config, execagent.ModeBoth,
			&log, func(v *execagent.AgentTemplateVars) {
				v.AgentName = "multiregion-" + region
				if region == "west" {
					v.NodePool = "west-pool"
				}
			})
		require.NoError(t, err)
		agent.Cmd.Args = append(agent.Cmd.Args, "-dev")
		require.NoError(t, agent.Start())
		t.Cleanup(func() {
			assert.NoError(t, agent.Destroy())
			if t.Failed() {
				t.Logf("agent log for %s\n%s", region, log.String())
			}
		})

		c, err := agent.Client()
		require.NoError(t, err)
		c.SetRegion(region)
		c.SetNamespace(api.DefaultNamespace)
		t.Cleanup(c.Close)
		f[region] = c
		if region != "west" {
			peers = append(peers, fmt.Sprintf("127.0.0.1:%d", agent.Vars.Serf))
		}
	}
	for region, c := range f {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			nodes, _, err := c.Nodes().List(nil)
			require.NoError(check, err)
			require.Len(check, nodes, 1, region)
			require.Equal(check, "ready", nodes[0].Status, region)
			require.Contains(check, nodes[0].Drivers, "raw_exec")
			require.True(check, nodes[0].Drivers["raw_exec"].Healthy)
		}, timeout, poll, region)
	}
	_, err = f["west"].Agent().Join(peers...)
	require.NoError(t, err)
	for region, c := range f {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			regions, err := c.Regions().List()
			require.NoError(check, err)
			require.Equal(check, []string{"east", "north", "west"}, regions)
		}, timeout, poll, region)
	}
	return f
}

func (f federation) job(t *testing.T, path string) *api.Job {
	t.Helper()
	spec, err := os.ReadFile(path)
	require.NoError(t, err)
	job, err := f["north"].Jobs().ParseHCL(string(spec), false)
	require.NoError(t, err)
	id := "regional-" + uuid.Short()
	job.ID = &id
	t.Cleanup(func() {
		for _, c := range f {
			_, _, err := c.Jobs().Deregister(id, true, nil)
			assert.NoError(t, err)
		}
	})
	return job
}

// Submit once through the last region in the rollout order.
func (f federation) register(t *testing.T, job *api.Job) {
	t.Helper()
	_, _, err := f["north"].Jobs().Register(job, nil)
	require.NoError(t, err)
}

// Track the requested version even when a rollback has already started a
// newer deployment in one of the regions.
func (f federation) deployment(t *testing.T, job *api.Job, region string, version uint64, status string) *api.Deployment {
	t.Helper()
	var result *api.Deployment
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		ds, _, err := f[region].Jobs().Deployments(*job.ID, true, nil)
		require.NoError(check, err)
		for _, d := range ds {
			if d.JobVersion == version {
				require.Equal(check, status, d.Status, d.StatusDescription)
				result = d
				return
			}
		}
		check.Errorf("no deployment for version %d", version)
	}, timeout, poll, "%s version %d in %s", *job.ID, version, region)
	return result
}

func (f federation) testOverrides(t *testing.T) {
	job := f.job(t, "input/service.nomad.hcl")
	f.register(t, job)
	for _, tc := range []struct {
		region, dc, pool, site string
		count                  int
	}{
		{"west", "west-1", "west-pool", "pacific", 2},
		{"east", "dc1", "default", "shared", 1},
		{"north", "north-1", "default", "shared", 1},
	} {
		c := f[tc.region]
		d := f.deployment(t, job, tc.region, 0, "successful")
		local, _, err := c.Jobs().Info(*job.ID, nil)
		require.NoError(t, err)
		require.True(t, *local.Stable)
		require.Equal(t, []string{tc.dc}, local.Datacenters)
		require.Equal(t, tc.pool, *local.NodePool)
		allocs, _, err := c.Deployments().Allocations(d.ID, nil)
		require.NoError(t, err)
		require.Len(t, allocs, tc.count)
		for _, stub := range allocs {
			require.Equal(t, "running", stub.ClientStatus)
			alloc, _, err := c.Allocations().Info(stub.ID, nil)
			require.NoError(t, err)
			log, err := c.AllocFS().ReadAt(alloc, "alloc/logs/server.stdout.0", 0, 0, nil)
			require.NoError(t, err)
			data, err := io.ReadAll(log)
			require.NoError(t, log.Close())
			require.NoError(t, err)
			require.Equal(t, tc.region+" "+tc.site+" group task stable\n", string(data))
		}
	}
}

func (f federation) testRegionChanges(t *testing.T) {
	job := f.job(t, "input/service.nomad.hcl")
	regions := job.Multiregion.Regions
	job.Multiregion.Regions = regions[1:] // east and north
	f.register(t, job)
	for _, region := range []string{"east", "north"} {
		f.deployment(t, job, region, 0, "successful")
	}

	// Adding west must synchronize its initial version with the other regions.
	job.Multiregion.Regions = regions
	f.register(t, job)
	for region := range f {
		f.deployment(t, job, region, 1, "successful")
	}
	west, _, err := f["west"].Jobs().Allocations(*job.ID, false, nil)
	require.NoError(t, err)
	require.Len(t, west, 2)

	// Drop west while scaling east. The original west tasks must keep running.
	job.Multiregion.Regions = regions[1:]
	regions[1].Count = new(2)
	f.register(t, job)
	for _, region := range []string{"east", "north"} {
		f.deployment(t, job, region, 2, "successful")
	}
	east, _, err := f["east"].Jobs().Allocations(*job.ID, false, nil)
	require.NoError(t, err)
	require.Len(t, east, 2)
	for _, original := range west {
		a, _, err := f["west"].Allocations().Info(original.ID, nil)
		require.NoError(t, err)
		require.Equal(t, "run", a.DesiredStatus)
		require.Equal(t, "running", a.ClientStatus)
	}
}

func (f federation) testReplacement(t *testing.T) {
	job := f.job(t, "input/service.nomad.hcl")
	f.register(t, job)
	deployments := make(map[string]string)
	for region := range f {
		deployments[region] = f.deployment(t, job, region, 0, "successful").ID
	}

	// Re-register through a different region. An unchanged spec must not
	// create another deployment or prevent future local placements.
	_, _, err := f["west"].Jobs().Register(job, nil)
	require.NoError(t, err)
	east := f["east"]
	allocs, _, err := east.Jobs().Allocations(*job.ID, false, nil)
	require.NoError(t, err)
	require.Len(t, allocs, 1)
	old, _, err := east.Allocations().Info(allocs[0].ID, nil)
	require.NoError(t, err)
	_, err = east.Allocations().Stop(old, nil)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		allocs, _, err := east.Jobs().Allocations(*job.ID, false, nil)
		require.NoError(check, err)
		require.True(check, slices.ContainsFunc(allocs, func(a *api.AllocationListStub) bool {
			return a.ID != old.ID && a.ClientStatus == "running" && a.JobVersion == 0
		}))
	}, timeout, poll, "east should replace the stopped allocation without waiting for peers")
	for region, c := range f {
		ds, _, err := c.Jobs().Deployments(*job.ID, true, nil)
		require.NoError(t, err)
		require.Len(t, ds, 1, region)
		require.Equal(t, deployments[region], ds[0].ID)
		require.Equal(t, "successful", ds[0].Status)
	}
}

func (f federation) testCanaries(t *testing.T) {
	job := f.job(t, "input/service.nomad.hcl")
	job.TaskGroups[0].Update.Canary = new(1)
	f.register(t, job)
	for region := range f {
		f.deployment(t, job, region, 0, "successful")
	}
	job.TaskGroups[0].Tasks[0].Env["RELEASE"] = "next"
	f.register(t, job)

	// Hold the first two regions at their manual canary gates. No timing
	// assumptions are needed to observe the third region waiting its turn.
	west := f.deployment(t, job, "west", 1, "running")
	east := f.deployment(t, job, "east", 1, "running")
	north := f.deployment(t, job, "north", 1, "pending")
	allocs, _, err := f["north"].Jobs().Allocations(*job.ID, true, nil)
	require.NoError(t, err)
	require.Len(t, allocs, 1)
	require.Equal(t, uint64(0), allocs[0].JobVersion)
	require.Equal(t, "running", allocs[0].ClientStatus)

	// Completing the second region frees a slot even while the first runs.
	f.promote(t, "east", east)
	f.deployment(t, job, "east", 1, "blocked")
	require.Equal(t, north.ID, f.deployment(t, job, "north", 1, "running").ID)
	require.Equal(t, west.ID, f.deployment(t, job, "west", 1, "running").ID)
	f.promote(t, "north", north)
	f.deployment(t, job, "north", 1, "blocked")
	f.promote(t, "west", west)
	for region := range f {
		f.deployment(t, job, region, 1, "successful")
	}
}

func (f federation) promote(t *testing.T, region string, d *api.Deployment) {
	t.Helper()
	deployments := f[region].Deployments()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		current, _, err := deployments.Info(d.ID, nil)
		require.NoError(check, err)
		group := current.TaskGroups["web"]
		require.NotNil(check, group)
		require.Len(check, group.PlacedCanaries, 1)
		require.Equal(check, 1, group.HealthyAllocs)
		require.False(check, group.Promoted)
	}, timeout, poll, region)
	_, _, err := deployments.PromoteAll(d.ID, nil)
	require.NoError(t, err)
}

// A missing executable in east fails before the task can be reported healthy,
// regardless of how long it takes the executor to shut down.
func breakEast(job *api.Job) {
	job.Meta["shell"] = "/bin/sh"
	job.Multiregion.Regions[1].Meta = map[string]string{"shell": "/missing-multiregion-shell"}
	task := job.TaskGroups[0].Tasks[0]
	task.Config["command"] = "${NOMAD_META_SHELL}"
	task.Env["RELEASE"] = "broken"
}

func (f federation) testFailure(t *testing.T) {
	for _, tc := range []struct {
		name, policy, west, north string
	}{
		{"default", "", "blocked", "failed"},
		{"fail_all", "fail_all", "failed", "failed"},
		{"fail_local", "fail_local", "blocked", "blocked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := f.job(t, "input/service.nomad.hcl")
			job.Multiregion.Strategy.MaxParallel = new(1)
			job.Multiregion.Strategy.OnFailure = &tc.policy
			job.TaskGroups[0].Update.AutoRevert = new(true)
			f.register(t, job)
			for region := range f {
				f.deployment(t, job, region, 0, "successful")
			}

			breakEast(job)
			f.register(t, job)
			east := f.deployment(t, job, "east", 1, "failed")
			allocs, _, err := f["east"].Deployments().Allocations(east.ID, nil)
			require.NoError(t, err)
			require.Len(t, allocs, 1)
			require.Equal(t, "failed", allocs[0].ClientStatus)
			require.True(t, slices.ContainsFunc(allocs[0].TaskStates["server"].Events, func(e *api.TaskEvent) bool {
				return e.Type == api.TaskDriverFailure
			}))

			west := f.deployment(t, job, "west", 1, tc.west)
			north := f.deployment(t, job, "north", 1, tc.north)
			if tc.north == "failed" {
				// A failed pending region must never launch the broken version.
				allocs, _, err := f["north"].Jobs().Allocations(*job.ID, true, nil)
				require.NoError(t, err)
				for _, a := range allocs {
					require.NotEqual(t, uint64(1), a.JobVersion)
				}
			}
			for region, d := range map[string]*api.Deployment{"east": east, "west": west, "north": north} {
				c := f[region]
				if d.Status == "blocked" {
					_, _, err := c.Deployments().Unblock(d.ID, nil)
					require.NoError(t, err)
					f.deployment(t, job, region, 1, "successful")
					continue
				}
				require.Contains(t, d.StatusDescription, "rolling back to job version 0")
				f.waitForRollback(t, region, *job.ID)
			}
		})
	}
}

// A new job version alone does not prove that the old tasks recovered.
func (f federation) waitForRollback(t *testing.T, region, jobID string) {
	t.Helper()
	c := f[region]
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		job, _, err := c.Jobs().Info(jobID, nil)
		require.NoError(check, err)
		require.Greater(check, *job.Version, uint64(1))
		require.Equal(check, "stable", job.TaskGroups[0].Tasks[0].Env["RELEASE"])
		allocs, _, err := c.Jobs().Allocations(jobID, false, nil)
		require.NoError(check, err)
		running := 0
		for _, a := range allocs {
			if a.DesiredStatus == "run" && a.ClientStatus == "running" {
				require.NotEqual(check, uint64(1), a.JobVersion)
				running++
			}
		}
		require.Equal(check, *job.TaskGroups[0].Count, running)
	}, timeout, poll, "rollback in %s", region)
}

func (f federation) testSystem(t *testing.T) {
	job := f.job(t, "input/service.nomad.hcl")
	job.Type = new(api.JobTypeSystem)
	group := job.TaskGroups[0]
	group.Count = new(1)
	group.ReschedulePolicy = nil
	breakEast(job)
	job.Multiregion.Strategy = &api.MultiregionStrategy{MaxParallel: new(1), OnFailure: new("fail_all")}
	f.register(t, job)

	// System jobs honor the parallelism limit but ignore on_failure. East
	// fails locally and north must still place its task.
	f.deployment(t, job, "east", 0, "failed")
	for _, region := range []string{"west", "north"} {
		d := f.deployment(t, job, region, 0, "successful")
		allocs, _, err := f[region].Deployments().Allocations(d.ID, nil)
		require.NoError(t, err)
		require.Len(t, allocs, 1)
		require.Equal(t, "running", allocs[0].ClientStatus)
	}
}
