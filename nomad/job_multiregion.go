// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package nomad

import (
	"errors"
	"fmt"
	"slices"

	"github.com/hashicorp/nomad/acl"
	"github.com/hashicorp/nomad/helper/uuid"
	"github.com/hashicorp/nomad/nomad/structs"
)

func (j *Job) validateRegions(job *structs.Job) error {
	dcs := job.Datacenters
	if len(dcs) == 0 {
		// The job canonicalizer defaults omitted datacenters to all.
		dcs = []string{"*"}
	}
	if err := job.Multiregion.Validate(job.Type, dcs); err != nil {
		return err
	}
	known := j.srv.Regions()
	for _, r := range job.Multiregion.Regions {
		if !slices.Contains(known, r.Name) {
			return fmt.Errorf("unknown federated region %q", r.Name)
		}
	}
	return nil
}

// CheckRegistration runs the same admission and permission checks as Register,
// stopping before any writes. Each region evaluates its own defaults and policies.
func (j *Job) CheckRegistration(args *structs.JobRegisterRequest, reply *structs.JobRegistrationCheck) error {
	authErr := j.srv.Authenticate(j.ctx, args)
	if done, err := j.srv.forward("Job.CheckRegistration", args, args, reply); done {
		return err
	}
	j.srv.MeasureRPCRate("job", structs.RateMetricRead, args)
	if authErr != nil {
		return structs.ErrPermissionDenied
	}
	aclObj, err := j.srv.ResolveACL(args)
	if err != nil {
		return err
	}
	return j.doRegister(aclObj, []string{acl.NamespaceCapabilityRegisterJob}, args, &structs.JobRegisterResponse{}, reply)
}

// multiregionRegister validates the whole rollout before committing any copies.
// A common version keeps CLI deployment lookups consistent even after regions
// have been added, independently stopped, or rolled back.
func (j *Job) multiregionRegister(aclObj *acl.ACL, args *structs.JobRegisterRequest, reply *structs.JobRegisterResponse) error {
	if err := j.validateRegions(args.Job); err != nil {
		return err
	}
	if args.GetIdentity().GetClaims() != nil {
		return structs.ErrPermissionDenied
	}

	regions := args.Job.Multiregion.Regions
	checks := make([]structs.JobRegistrationCheck, len(regions))
	var changed bool
	var version uint64
	local := -1
	for i, r := range regions {
		req := *args
		req.Region = r.Name
		if r.Name == args.Region {
			local = i
		} else {
			req.EnforceIndex = false
		}
		if err := j.srv.RPC("Job.CheckRegistration", &req, &checks[i]); err != nil {
			return fmt.Errorf("checking job in region %q: %w", r.Name, err)
		}
		c := checks[i]
		changed = changed || c.Changed || c.Version != checks[0].Version || c.MultiregionID != checks[0].MultiregionID
		if c.JobModifyIndex != 0 {
			version = max(version, c.Version+1)
		}
	}
	if local < 0 {
		return fmt.Errorf("region %q is not a target of the multiregion job", args.Region)
	}

	if !changed {
		// Preserve the ordinary local re-registration evaluation.
		req := *args
		req.EnforceIndex = true
		req.JobModifyIndex = checks[local].JobModifyIndex
		return j.doRegister(aclObj, []string{acl.NamespaceCapabilityRegisterJob}, &req, reply, nil)
	}

	// Keep the compare-and-set order independent of the submission region.
	rolloutID := uuid.Generate()
	for i, r := range regions {
		req := *args
		req.Region = r.Name
		req.EnforceIndex = true
		req.JobModifyIndex = checks[i].JobModifyIndex
		req.MultiregionID = rolloutID
		// Admission creates a deep regional copy before any other mutations.
		req.Job = new(*args.Job)
		req.Job.Version = version
		var out structs.JobRegisterResponse
		if err := j.srv.RPC("Job.Register", &req, &out); err != nil {
			return fmt.Errorf("registering job in region %q: %w", r.Name, err)
		}
		if i == local {
			*reply = out
		}
	}
	return nil
}

// Only service and system jobs have coordinated deployments. Periodic and
// parameterized jobs are registered as regional parents and launched locally.
func multiregionDeployment(args *structs.JobRegisterRequest) *structs.Deployment {
	job := args.Job
	if args.MultiregionID == "" || !job.IsMultiregion() || job.Stopped() || args.Eval == nil ||
		(job.Type != structs.JobTypeService && job.Type != structs.JobTypeSystem) {
		return nil
	}
	d := structs.NewDeployment(job, args.Eval.Priority, job.SubmitTime)
	d.MultiregionID = args.MultiregionID
	d.Status = structs.DeploymentStatusPending
	d.StatusDescription = structs.DeploymentStatusDescriptionPendingForPeer
	return d
}

func (j *Job) multiregionStop(job *structs.Job, args *structs.JobDeregisterRequest) error {
	if !args.Global || !job.IsMultiregion() || job.ParentID != "" {
		return nil
	}
	var errs []error
	for _, r := range job.Multiregion.Regions {
		if r.Name == args.Region {
			continue
		}
		req := *args
		req.Region = r.Name
		req.Global = false
		req.Eval = nil
		if err := j.srv.RPC("Job.Deregister", &req, &structs.JobDeregisterResponse{}); err != nil {
			errs = append(errs, fmt.Errorf("stopping job in region %q: %w", r.Name, err))
		}
	}
	return errors.Join(errs...)
}
