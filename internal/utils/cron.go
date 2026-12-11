package utils

import (
	"time"

	restate "github.com/restatedev/sdk-go"
	"github.com/robfig/cron/v3"

	"entity-count-verifier/internal/directory"
)

// Cron in Restate, following https://docs.restate.dev/guides/cron: one Virtual
// Object per job that schedules its own next run with a delayed send. This
// replaces the Temporal Schedule. Jobs are keyed by a name we choose (e.g.
// "count-user"), so the guide's UUID-generating CronJobInitiator isn't needed.

type JobRequest struct {
	CronExpression string `json:"cronExpression"`
	Service        string `json:"service"`
	Key            string `json:"key,omitempty"` // set when the target is a Virtual Object
	Handler        string `json:"handler"`
}

type JobInfo struct {
	Request           JobRequest `json:"request"`
	NextExecutionTime time.Time  `json:"nextExecutionTime"`
	NextExecutionID   string     `json:"nextExecutionId"`
}

const jobState = "job"

// Accepts standard 5-field expressions, an optional leading seconds field, and @every/@hourly.
var cronParser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

type CronJob struct{}

// Initiate creates the job. Unlike the guide it returns the existing job
// instead of failing, so bootstrap can run on every boot. It registers the job
// with Directory either way, so readers can find it through ingress.
func (CronJob) Initiate(ctx restate.ObjectContext, req JobRequest) (*JobInfo, error) {
	job, err := restate.Get[*JobInfo](ctx, jobState)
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
	directory.Register(ctx, "AddJob", restate.Key(ctx))
	return job, nil
}

// Execute fires the target handler, then schedules the next run.
func (CronJob) Execute(ctx restate.ObjectContext) error {
	job, err := restate.Get[*JobInfo](ctx, jobState)
	if err != nil || job == nil {
		return err
	}

	req := job.Request
	if req.Key != "" {
		restate.ObjectSend(ctx, req.Service, req.Key, req.Handler).Send(restate.Void{})
	} else {
		restate.ServiceSend(ctx, req.Service, req.Handler).Send(restate.Void{})
	}

	if _, err := scheduleNext(ctx, req); err != nil {
		return err
	}
	return nil
}

// Cancel stops the job by cancelling its pending delayed Execute.
func (CronJob) Cancel(ctx restate.ObjectContext) error {
	job, err := restate.Get[*JobInfo](ctx, jobState)
	if err != nil || job == nil {
		return err
	}
	restate.CancelInvocation(ctx, job.NextExecutionID)
	restate.ClearAll(ctx)
	directory.Register(ctx, "RemoveJob", restate.Key(ctx))
	return nil
}

func (CronJob) GetInfo(ctx restate.ObjectSharedContext) (*JobInfo, error) {
	return restate.Get[*JobInfo](ctx, jobState)
}

func scheduleNext(ctx restate.ObjectContext, req JobRequest) (*JobInfo, error) {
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
	handle := restate.ObjectSend(ctx, "CronJob", restate.Key(ctx), "Execute").
		Send(restate.Void{}, restate.WithDelay(next.Sub(now)))

	job := &JobInfo{Request: req, NextExecutionTime: next, NextExecutionID: handle.GetInvocationId()}
	restate.Set(ctx, jobState, job)
	return job, nil
}
