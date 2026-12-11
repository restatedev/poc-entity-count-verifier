package utils

import (
	"time"

	restate "github.com/restatedev/sdk-go"
	"github.com/robfig/cron/v3"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"entity-count-verifier/api"
	"entity-count-verifier/internal/directory"
)

// Cron in Restate, following https://docs.restate.dev/guides/cron: one Virtual
// Object per job that schedules its own next run with a delayed send. This
// replaces the Temporal Schedule. Jobs are keyed by a name we choose (e.g.
// "count-user"), so the guide's UUID-generating CronJobInitiator isn't needed.
//
// The guide's job request names its target by service, key and handler
// strings. Here the target is a typed oneof in api.JobRequest, dispatched
// through the generated clients.

const jobState = "job"

// Accepts standard 5-field expressions, an optional leading seconds field, and @every/@hourly.
var cronParser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

type CronJob struct {
	api.UnimplementedCronJobServer
}

// Initiate creates the job. Unlike the guide it returns the existing job
// instead of failing, so bootstrap can run on every boot. It registers the job
// with Directory either way, so readers can find it through ingress.
func (CronJob) Initiate(ctx restate.ObjectContext, req *api.JobRequest) (*api.JobInfo, error) {
	job, err := getJob(ctx)
	if err != nil {
		return nil, err
	}
	if job == nil {
		created, err := scheduleNext(ctx, req)
		if err != nil {
			return nil, err
		}
		job = created
	}
	directory.AddJob(ctx, restate.Key(ctx))
	return job, nil
}

// Execute fires the target, then schedules the next run.
func (CronJob) Execute(ctx restate.ObjectContext, _ *emptypb.Empty) (*emptypb.Empty, error) {
	job, err := getJob(ctx)
	if err != nil || job == nil {
		return &emptypb.Empty{}, err
	}

	switch t := job.Request.Target.(type) {
	case *api.JobRequest_CountTarget:
		api.NewCountTargetClient(ctx, t.CountTarget.Entity).Count().Send(&emptypb.Empty{})
	default:
		return nil, restate.TerminalErrorf("job has no target")
	}

	if _, err := scheduleNext(ctx, job.Request); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// Cancel stops the job by cancelling its pending delayed Execute.
func (CronJob) Cancel(ctx restate.ObjectContext, _ *emptypb.Empty) (*emptypb.Empty, error) {
	job, err := getJob(ctx)
	if err != nil || job == nil {
		return &emptypb.Empty{}, err
	}
	restate.CancelInvocation(ctx, job.NextExecutionId)
	restate.ClearAll(ctx)
	directory.RemoveJob(ctx, restate.Key(ctx))
	return &emptypb.Empty{}, nil
}

// GetInfo returns the job, or an empty JobInfo (Request unset) if there is none.
func (CronJob) GetInfo(ctx restate.ObjectSharedContext, _ *emptypb.Empty) (*api.JobInfo, error) {
	job, err := getJob(ctx)
	if err != nil || job == nil {
		return &api.JobInfo{}, err
	}
	return job, nil
}

func scheduleNext(ctx restate.ObjectContext, req *api.JobRequest) (*api.JobInfo, error) {
	if req.GetTarget() == nil {
		return nil, restate.TerminalErrorf("job request has no target")
	}
	schedule, err := cronParser.Parse(req.CronExpression)
	if err != nil {
		return nil, restate.TerminalErrorf("invalid cron expression: %v", err)
	}

	// Journaled, so a replay computes the same next run.
	now, err := restate.Run(ctx, func(restate.RunContext) (time.Time, error) {
		return time.Now(), nil
	}, restate.WithName("now"))
	if err != nil {
		return nil, err
	}

	next := schedule.Next(now)
	handle := api.NewCronJobClient(ctx, restate.Key(ctx)).Execute().
		Send(&emptypb.Empty{}, restate.WithDelay(next.Sub(now)))

	job := &api.JobInfo{Request: req, NextExecutionTime: timestamppb.New(next), NextExecutionId: handle.GetInvocationId()}
	restate.Set(ctx, jobState, job, restate.WithProtoJSON)
	return job, nil
}

func getJob(ctx restate.ObjectSharedContext) (*api.JobInfo, error) {
	return restate.Get[*api.JobInfo](ctx, jobState, restate.WithProtoJSON)
}
