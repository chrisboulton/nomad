// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package structs

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	MultiregionOnFailureAll   = "fail_all"
	MultiregionOnFailureLocal = "fail_local"
)

// Validate checks the specification independently of the federation's membership.
func (m *Multiregion) Validate(_ string, jobDatacenters []string) error {
	if m == nil {
		return nil
	}
	if len(m.Regions) == 0 {
		return errors.New("multiregion requires at least one region")
	}
	if s := m.Strategy; s != nil {
		if s.MaxParallel < 0 {
			return errors.New("multiregion max_parallel must be non-negative")
		}
		switch s.OnFailure {
		case "", MultiregionOnFailureAll, MultiregionOnFailureLocal:
		default:
			return fmt.Errorf("invalid multiregion on_failure %q, expected an empty string, fail_all or fail_local", s.OnFailure)
		}
	}
	seen := make(map[string]bool, len(m.Regions))
	for _, r := range m.Regions {
		if r == nil || strings.TrimSpace(r.Name) == "" {
			return errors.New("multiregion region name must be non-empty")
		}
		if seen[r.Name] {
			return fmt.Errorf("duplicate region %q in multiregion", r.Name)
		}
		seen[r.Name] = true
		if r.Count < 0 {
			return fmt.Errorf("region %q count must be non-negative", r.Name)
		}
		if len(r.Datacenters) == 0 && len(jobDatacenters) == 0 {
			return fmt.Errorf("region %q has no job or region datacenters", r.Name)
		}
		if slices.Contains(r.Datacenters, "") {
			return fmt.Errorf("region %q datacenter must be non-empty", r.Name)
		}
	}
	return nil
}

// ForRegion returns an independent regional job. Apply overrides to the original
// specification each time so one region's defaults cannot leak into another.
func (j *Job) ForRegion(name string) (*Job, error) {
	var region *MultiregionRegion
	if j.Multiregion != nil {
		for _, r := range j.Multiregion.Regions {
			if r != nil && r.Name == name {
				region = r
				break
			}
		}
	}
	if region == nil {
		return nil, fmt.Errorf("region %q is not in job %q's multiregion block", name, j.ID)
	}

	local := j.Copy()
	local.Region = name
	if len(region.Datacenters) > 0 {
		local.Datacenters = slices.Clone(region.Datacenters)
	}
	if region.NodePool != "" {
		local.NodePool = region.NodePool
	}
	if local.Meta == nil {
		local.Meta = maps.Clone(region.Meta)
	} else {
		maps.Copy(local.Meta, region.Meta)
	}

	// Omitted group counts have already defaulted to one in the API.
	for _, tg := range local.TaskGroups {
		if tg.Count == 0 {
			tg.Count = region.Count
		}
	}
	return local, nil
}

// JobRegistrationCheck describes the state against which one region admitted
// a proposed job. Raft indexes are only comparable within that region.
type JobRegistrationCheck struct {
	JobModifyIndex uint64
	Version        uint64
	Changed        bool
	MultiregionID  string
}

// RegionalDeploymentRequest observes a specific rollout, including after a
// failed region has registered a newer, local rollback.
type RegionalDeploymentRequest struct {
	JobID         string
	MultiregionID string
	QueryOptions
}

type RegionalDeploymentResponse struct {
	Status string
	QueryMeta
}
