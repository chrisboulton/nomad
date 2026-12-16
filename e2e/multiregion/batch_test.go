// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package multiregion

import (
	"testing"

	"github.com/hashicorp/nomad/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (f federation) testBatch(t *testing.T) {
	job := f.job(t, "input/batch.nomad.hcl")
	f.register(t, job)
	for region, count := range map[string]int{"west": 2, "east": 1, "north": 1} {
		waitForBatch(t, f[region], *job.ID, count)
	}
}

func (f federation) testParameterized(t *testing.T) {
	job := f.job(t, "input/batch.nomad.hcl")
	job.ParameterizedJob = &api.ParameterizedJobConfig{MetaRequired: []string{"item"}}
	f.register(t, job)

	resp, _, err := f["west"].Jobs().Dispatch(*job.ID, map[string]string{"item": "first"}, nil, "", nil)
	require.NoError(t, err)
	waitForBatch(t, f["west"], resp.DispatchedJobID, 2)
	for _, region := range []string{"east", "north"} {
		jobs, _, err := f[region].Jobs().PrefixList(*job.ID)
		require.NoError(t, err)
		require.Len(t, jobs, 1, region)
		require.Equal(t, *job.ID, jobs[0].ID)
	}
}

func (f federation) testPeriodic(t *testing.T) {
	job := f.job(t, "input/batch.nomad.hcl")
	job.Periodic = &api.PeriodicConfig{Specs: []string{"0 0 1 1 *"}, TimeZone: new("America/New_York")}
	f.register(t, job)
	for region, count := range map[string]int{"west": 2, "east": 1, "north": 1} {
		c := f[region]
		parent, _, err := c.Jobs().Info(*job.ID, nil)
		require.NoError(t, err)
		require.Equal(t, "America/New_York", *parent.Periodic.TimeZone)

		// Force a run in each region without depending on the wall clock.
		evalID, _, err := c.Jobs().PeriodicForce(*job.ID, nil)
		require.NoError(t, err)
		eval, _, err := c.Evaluations().Info(evalID, nil)
		require.NoError(t, err)
		waitForBatch(t, c, eval.JobID, count)
	}
}

func waitForBatch(t *testing.T, c *api.Client, id string, count int) {
	t.Helper()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		allocs, _, err := c.Jobs().Allocations(id, false, nil)
		require.NoError(check, err)
		require.Len(check, allocs, count)
		for _, a := range allocs {
			require.Equal(check, "complete", a.ClientStatus)
		}
	}, timeout, poll, id)
	deployments, _, err := c.Jobs().Deployments(id, true, nil)
	require.NoError(t, err)
	require.Empty(t, deployments)
}
