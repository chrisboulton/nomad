// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package structs

import (
	"testing"

	"github.com/hashicorp/nomad/ci"
	"github.com/stretchr/testify/require"
)

func TestMultiregion_Validate(t *testing.T) {
	ci.Parallel(t)
	for _, tc := range []struct {
		name   string
		change func(*Multiregion)
		want   string
	}{
		{"defaults", func(m *Multiregion) { m.Strategy = nil }, ""},
		{"local", func(m *Multiregion) { m.Strategy.OnFailure = "fail_local" }, ""},
		{"all", func(m *Multiregion) { m.Strategy.OnFailure = "fail_all" }, ""},
		{"empty", func(m *Multiregion) { m.Regions = nil }, "at least one region"},
		{"missing", func(m *Multiregion) { m.Regions[0] = nil }, "region name"},
		{"unnamed", func(m *Multiregion) { m.Regions[0].Name = "" }, "region name"},
		{"duplicate", func(m *Multiregion) { m.Regions[1].Name = "west" }, "duplicate region"},
		{"negative count", func(m *Multiregion) { m.Regions[0].Count = -1 }, "count"},
		{"bad datacenter", func(m *Multiregion) { m.Regions[0].Datacenters = []string{""} }, "datacenter"},
		{"negative parallelism", func(m *Multiregion) { m.Strategy.MaxParallel = -1 }, "max_parallel"},
		{"unknown policy", func(m *Multiregion) { m.Strategy.OnFailure = "ignore" }, "on_failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Multiregion{Strategy: &MultiregionStrategy{}, Regions: []*MultiregionRegion{{Name: "west"}, {Name: "east"}}}
			tc.change(m)
			err := m.Validate(JobTypeService, []string{"*"})
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

func TestMultiregion_PlanDiff(t *testing.T) {
	ci.Parallel(t)
	job := &Job{ID: "docs", Multiregion: &Multiregion{Regions: []*MultiregionRegion{
		{Name: "west", Datacenters: []string{"west-1"}}, {Name: "east"},
	}}}
	next := job.Copy()
	next.Multiregion.Regions[0].Datacenters = []string{"west-2"}
	diff, err := job.Diff(next, false)
	require.NoError(t, err)
	require.Len(t, diff.Objects, 1)
	require.Len(t, diff.Objects[0].Objects, 1)
	require.Equal(t, "Datacenters", diff.Objects[0].Objects[0].Objects[0].Name)

	next = job.Copy()
	regions := next.Multiregion.Regions
	regions[0], regions[1] = regions[1], regions[0]
	diff, err = job.Diff(next, false)
	require.NoError(t, err)
	require.Len(t, diff.Objects, 1)
	require.Len(t, diff.Objects[0].Fields, 1)
	order := diff.Objects[0].Fields[0]
	require.Equal(t, "RegionOrder", order.Name)
	require.Equal(t, "west, east", order.Old)
	require.Equal(t, "east, west", order.New)
}
