// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

//go:build !ent

package deploymentwatcher

import (
	"fmt"
	"time"

	"github.com/hashicorp/nomad/nomad/structs"
)

// DeploymentRPC is the read-only peer interface. Only a region's own leader
// changes its deployment, using its local Raft and rollback history.
type DeploymentRPC interface {
	RegionalStatus(*structs.RegionalDeploymentRequest, *structs.RegionalDeploymentResponse) error
}
type JobRPC any

type regionUpdate struct {
	region string
	status string
}

// watchRegions rebuilds the peer view on every leadership change. A peer's
// status is only visible after its registration has committed.
func (w *deploymentWatcher) watchRegions() <-chan regionUpdate {
	d := w.getDeployment()
	if d.MultiregionID == "" || !w.j.IsMultiregion() || w.j.Version != d.JobVersion {
		return nil
	}
	updates := make(chan regionUpdate, len(w.j.Multiregion.Regions))
	for _, r := range w.j.Multiregion.Regions {
		if r.Name == w.j.Region {
			updates <- regionUpdate{r.Name, d.Status}
		} else {
			go w.watchRegion(r.Name, d.MultiregionID, updates)
		}
	}
	return updates
}

func (w *deploymentWatcher) watchRegion(region, id string, updates chan<- regionUpdate) {
	var index uint64
	for w.ctx.Err() == nil {
		if err := w.queryLimiter.Wait(w.ctx); err != nil {
			return
		}
		req := &structs.RegionalDeploymentRequest{
			JobID: w.j.ID, MultiregionID: id,
			QueryOptions: structs.QueryOptions{
				Region: region, Namespace: w.j.Namespace, MinQueryIndex: index, MaxQueryTime: 10 * time.Second,
			},
		}
		var reply structs.RegionalDeploymentResponse
		if err := w.regionalStatus(req, &reply); err != nil {
			if w.ctx.Err() != nil {
				return
			}
			w.logger.Warn("failed to query regional deployment", "region", region, "error", err)
			select {
			case <-w.ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		index = reply.Index
		select {
		case <-w.ctx.Done():
			return
		case updates <- regionUpdate{region, reply.Status}:
		}
		switch reply.Status {
		case structs.DeploymentStatusFailed, structs.DeploymentStatusSuccessful, structs.DeploymentStatusCancelled:
			return
		}
	}
}

func (w *deploymentWatcher) regionalStatus(req *structs.RegionalDeploymentRequest, reply *structs.RegionalDeploymentResponse) error {
	if w.j.NomadTokenID != "" {
		token, err := w.state.ACLTokenByAccessorID(nil, w.j.NomadTokenID)
		if err != nil {
			return err
		}
		if token == nil {
			return structs.ErrPermissionDenied
		}
		req.AuthToken = token.SecretID
	}
	return w.RegionalStatus(req, reply)
}

func (w *deploymentWatcher) advanceRegion(peers map[string]string) error {
	d, err := w.state.DeploymentByID(nil, w.deploymentID)
	if err != nil || d == nil || !d.Active() {
		return err
	}
	var resp structs.DeploymentUpdateResponse
	switch w.nextRegionStatus(d, peers) {
	case structs.DeploymentStatusFailed:
		return w.failDeployment(structs.DeploymentStatusDescriptionFailedByPeer, &resp)
	case structs.DeploymentStatusRunning:
		return w.startRegion(&resp)
	case structs.DeploymentStatusSuccessful:
		return w.UnblockDeployment(nil, &resp)
	}
	return nil
}

// Earlier pending regions reserve slots just like running ones. A delayed
// observation of progress can only defer a start, never exceed max_parallel.
func (w *deploymentWatcher) nextRegionStatus(d *structs.Deployment, peers map[string]string) string {
	peers[w.j.Region] = d.Status
	strategy := w.j.Multiregion.Strategy
	before, ready, complete := true, true, true
	occupied := 0
	for _, r := range w.j.Multiregion.Regions {
		if r.Name == w.j.Region {
			before = false
		}
		switch peers[r.Name] {
		case structs.DeploymentStatusBlocked, structs.DeploymentStatusSuccessful:
		case structs.DeploymentStatusFailed:
			if w.j.Type == structs.JobTypeSystem {
				continue
			}
			if strategy.OnFailure == structs.MultiregionOnFailureAll || (strategy.OnFailure == "" && before) {
				return structs.DeploymentStatusFailed
			}
			complete = false
		case structs.DeploymentStatusRunning, structs.DeploymentStatusPending, structs.DeploymentStatusPaused:
			if before {
				occupied++
			}
			complete = false
		default:
			ready, complete = false, false
		}
	}
	if ready && d.Status == structs.DeploymentStatusPending && (strategy.MaxParallel == 0 || occupied < strategy.MaxParallel) {
		return structs.DeploymentStatusRunning
	}
	if complete && d.Status == structs.DeploymentStatusBlocked {
		return structs.DeploymentStatusSuccessful
	}
	return ""
}

// RunDeployment also enforces the registration barrier and parallelism when
// invoked explicitly over RPC, outside the watch loop.
func (w *deploymentWatcher) RunDeployment(req *structs.DeploymentRunRequest, resp *structs.DeploymentUpdateResponse) error {
	d := w.getDeployment()
	if d.MultiregionID != "" {
		if !w.j.IsMultiregion() || w.j.Version != d.JobVersion {
			return fmt.Errorf("deployment %q is no longer current", d.ID)
		}
		peers := make(map[string]string, len(w.j.Multiregion.Regions))
		for _, r := range w.j.Multiregion.Regions {
			if r.Name == w.j.Region {
				continue
			}
			query := &structs.RegionalDeploymentRequest{
				JobID: d.JobID, MultiregionID: d.MultiregionID,
				QueryOptions: structs.QueryOptions{Region: r.Name, Namespace: d.Namespace},
			}
			var reply structs.RegionalDeploymentResponse
			if err := w.regionalStatus(query, &reply); err != nil {
				return err
			}
			peers[r.Name] = reply.Status
		}
		if w.nextRegionStatus(d, peers) != structs.DeploymentStatusRunning {
			return fmt.Errorf("deployment %q is not ready to run", d.ID)
		}
	}
	return w.startRegion(resp)
}

func (w *deploymentWatcher) startRegion(resp *structs.DeploymentUpdateResponse) error {
	return w.transitionRegion(structs.DeploymentStatusPending, structs.DeploymentStatusRunning, structs.DeploymentStatusDescriptionRunning, w.getEval(), resp)
}

// UnblockDeployment marks this region successful, including a manual unblock
// after a failure elsewhere.
func (w *deploymentWatcher) UnblockDeployment(req *structs.DeploymentUnblockRequest, resp *structs.DeploymentUpdateResponse) error {
	return w.transitionRegion(structs.DeploymentStatusBlocked, structs.DeploymentStatusSuccessful, structs.DeploymentStatusDescriptionSuccessful, nil, resp)
}

func (w *deploymentWatcher) CancelDeployment(req *structs.DeploymentCancelRequest, resp *structs.DeploymentUpdateResponse) error {
	return w.transitionRegion("", structs.DeploymentStatusCancelled, structs.DeploymentStatusDescriptionNewerJob, nil, resp)
}

func (w *deploymentWatcher) transitionRegion(from, to, description string, eval *structs.Evaluation, resp *structs.DeploymentUpdateResponse) error {
	d, err := w.state.DeploymentByID(nil, w.deploymentID)
	if err != nil {
		return err
	}
	if d == nil || !d.IsMultiregion || !d.Active() || (from != "" && d.Status != from) {
		return fmt.Errorf("cannot transition deployment %q to %q", w.deploymentID, to)
	}
	update := w.getDeploymentStatusUpdate(to, description)
	update.ExpectedStatus = from
	index, err := w.upsertDeploymentStatusUpdate(update, eval, nil)
	if err != nil {
		return err
	}
	resp.Index, resp.DeploymentModifyIndex = index, index
	if eval != nil {
		resp.EvalID, resp.EvalCreateIndex = eval.ID, index
	}
	return nil
}
