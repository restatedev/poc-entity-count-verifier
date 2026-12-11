// Command dashboard is a read-only live view of the POC. Once a second it calls
// the objects' read-only (shared) handlers through Restate's ingress, like any
// other client would, diffs the result against the last snapshot to produce
// events, and pushes both to the browser over SSE. It does not use the admin API.
// Open http://localhost:8090.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"entity-count-verifier/internal/directory"
	"entity-count-verifier/internal/remediation"
	"entity-count-verifier/internal/utils"
)

//go:embed index.html
var page []byte

var (
	ingressURL = env("RESTATE_INGRESS_URL", "http://localhost:8080")
	threshold  = 3 // must match driftThreshold in monitor_tenant.go
)

type Cell struct {
	Status      string `json:"s"`
	Consecutive int    `json:"n"`
	Reconciles  int    `json:"rc"`
	Alerts      int    `json:"al"`
}

type Job struct {
	Name    string    `json:"name"`
	Cron    string    `json:"cron"`
	Target  string    `json:"target"`
	Next    time.Time `json:"next"`
	LastRun time.Time `json:"lastRun"` // previous Next, once we've seen it advance
	Runs    int       `json:"runs"`    // runs seen by this dashboard
}

type Snapshot struct {
	At       time.Time                  `json:"at"`
	Entities []string                   `json:"entities"`
	Jobs     []Job                      `json:"jobs"`
	Tenants  map[string]map[string]Cell `json:"tenants"`
	Totals   map[string]int             `json:"totals"`
	Error    string                     `json:"error,omitempty"`
}

type Sample struct {
	T           int64 `json:"t"`
	Drifting    int   `json:"drifting"`
	Reconciling int   `json:"reconciling"`
	Alerted     int   `json:"alerted"`
}

type Event struct {
	ID      int64     `json:"id"`
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Tenant  string    `json:"tenant,omitempty"`
	Message string    `json:"message"`
}

type dashboard struct {
	mu      sync.Mutex
	snap    *Snapshot
	samples []Sample
	events  []Event
	nextID  int64
	subs    map[chan []byte]bool
}

func main() {
	if v, err := strconv.Atoi(os.Getenv("DRIFT_THRESHOLD")); err == nil {
		threshold = v
	}
	d := &dashboard{subs: map[chan []byte]bool{}}
	go func() {
		for range time.Tick(time.Second) {
			d.poll()
		}
	}()

	http.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { w.Write(page) })
	http.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		d.mu.Lock()
		b, _ := json.Marshal(map[string]any{"snapshot": d.snap, "samples": d.samples, "events": d.events})
		d.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	})
	http.HandleFunc("GET /api/stream", d.stream)
	log.Fatal(http.ListenAndServe(":"+env("PORT", "8090"), nil))
}

func (d *dashboard) poll() {
	snap, err := read()
	now := time.Now().UTC()
	d.mu.Lock()
	prev := d.snap
	if err != nil {
		if prev == nil {
			prev = &Snapshot{}
		}
		s := *prev
		s.At, s.Error = now, err.Error()
		d.snap = &s
		d.mu.Unlock()
		d.publish("snapshot", d.snap)
		return
	}

	var evs []Event
	emit := func(kind, tenant, format string, args ...any) {
		evs = append(evs, Event{At: now, Kind: kind, Tenant: tenant, Message: fmt.Sprintf(format, args...)})
	}
	if prev == nil || prev.Tenants == nil {
		emit("info", "", "Dashboard connected: %d tenants, %d cron jobs", len(snap.Tenants), len(snap.Jobs))
	} else {
		d.diff(prev, snap, emit)
	}
	for i := range evs {
		d.nextID++
		evs[i].ID = d.nextID
	}
	sample := Sample{now.UnixMilli(), snap.Totals["drifting"], snap.Totals["reconciling"], snap.Totals["alerted"]}
	d.snap = snap
	d.samples = append(d.samples, sample)
	d.events = append(d.events, evs...)
	d.samples = d.samples[max(0, len(d.samples)-3600):]
	d.events = d.events[max(0, len(d.events)-1000):]
	d.mu.Unlock()

	d.publish("snapshot", snap)
	d.publish("sample", sample)
	if len(evs) > 0 {
		d.publish("events", evs)
	}
}

// diff turns the change between two snapshots into events. Called with d.mu held.
func (d *dashboard) diff(prev, snap *Snapshot, emit func(kind, tenant, format string, args ...any)) {
	for i, j := range snap.Jobs {
		k := slices.IndexFunc(prev.Jobs, func(p Job) bool { return p.Name == j.Name })
		if k < 0 {
			continue
		}
		p := prev.Jobs[k]
		snap.Jobs[i].LastRun, snap.Jobs[i].Runs = p.LastRun, p.Runs
		if j.Next.After(p.Next) {
			snap.Jobs[i].LastRun, snap.Jobs[i].Runs = p.Next, p.Runs+1
			emit("cron", "", "%s fired %s: one warehouse batch count", j.Name, j.Target)
		}
	}

	for _, t := range sortedKeys(prev.Tenants) {
		if _, ok := snap.Tenants[t]; !ok {
			emit("tenant", t, "%s: monitoring stopped", t)
		}
	}
	for _, t := range sortedKeys(snap.Tenants) {
		old, existed := prev.Tenants[t]
		if !existed {
			emit("tenant", t, "%s: monitoring started", t)
		}
		for _, e := range snap.Entities {
			c, o := snap.Tenants[t][e], old[e]
			switch {
			case c.Consecutive > o.Consecutive:
				emit("mismatch", t, "%s/%s: warehouse and operational counts differ (%d in a row)", t, e, c.Consecutive)
			case c.Consecutive == 0 && o.Consecutive > 0:
				emit("resolved", t, "%s/%s: back in sync after %d mismatches", t, e, o.Consecutive)
			}
			if c.Reconciles > o.Reconciles {
				emit("reconcile", t, "%s/%s: reconciliation job queued (#%d)", t, e, c.Reconciles)
			}
			if c.Alerts > o.Alerts {
				emit("alert", t, "%s/%s: alert sent to the alert service (#%d)", t, e, c.Alerts)
			}
		}
	}
}

// read builds a snapshot through Restate's ingress. Directory says which
// tenants and cron jobs exist; then each object's shared read handler is called
// in parallel. Shared handlers run alongside the objects' exclusive handlers, so
// polling never holds up a count or a drift check.
func read() (*Snapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var dir directory.Listing
	if err := call(ctx, directory.Service, directory.Key, "List", &dir); err != nil {
		return nil, err
	}

	jobs := make([]*utils.JobInfo, len(dir.Jobs))
	drift := make([]map[string]int, len(dir.Tenants))
	rem := make([]remediation.Counts, len(dir.Tenants))
	var wg sync.WaitGroup
	errs := make(chan error, len(dir.Jobs)+2*len(dir.Tenants))
	get := func(service, key, handler string, out any) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := call(ctx, service, key, handler, out); err != nil {
				errs <- err
			}
		}()
	}
	for i, j := range dir.Jobs {
		get("CronJob", j, "GetInfo", &jobs[i])
	}
	for i, t := range dir.Tenants {
		get("MonitorTenant", t, "Status", &drift[i])
		get("Remediation", t, "Counts", &rem[i])
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return nil, err
	}

	snap := &Snapshot{At: time.Now().UTC(), Tenants: map[string]map[string]Cell{}, Totals: map[string]int{}}
	for i, j := range jobs {
		if j == nil { // cancelled since Directory listed it
			continue
		}
		q := j.Request
		snap.Jobs = append(snap.Jobs, Job{Name: dir.Jobs[i], Cron: q.CronExpression,
			Target: strings.Join([]string{q.Service, q.Key, q.Handler}, "/"), Next: j.NextExecutionTime})
		if q.Key != "" {
			snap.Entities = append(snap.Entities, q.Key)
		}
	}
	slices.Sort(snap.Entities)

	for i, t := range dir.Tenants {
		cells := map[string]Cell{}
		for _, e := range snap.Entities {
			n := drift[i][e]
			c := Cell{Status: status(n), Consecutive: n, Reconciles: rem[i].Drift[e], Alerts: rem[i].Alert[e]}
			cells[e] = c
			snap.Totals[c.Status]++
			snap.Totals["reconciles"] += c.Reconciles
			snap.Totals["alerts"] += c.Alerts
		}
		snap.Tenants[t] = cells
	}
	return snap, nil
}

func status(n int) string {
	switch {
	case n == 0:
		return "in_sync"
	case n < threshold:
		return "drifting"
	case n < 2*threshold:
		return "reconciling"
	default:
		return "alerted"
	}
}

// call invokes a handler through Restate's ingress and decodes its JSON response.
func call(ctx context.Context, service, key, handler string, out any) error {
	url := fmt.Sprintf("%s/%s/%s/%s", ingressURL, service, key, handler)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s/%s/%s: %s: %s", service, key, handler, resp.Status, shorten(string(b), 200))
	}
	return json.Unmarshal(b, out)
}

// SSE: one buffered channel per browser; slow browsers drop messages.
func (d *dashboard) publish(event string, v any) {
	b, _ := json.Marshal(v)
	msg := []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", event, b))
	d.mu.Lock()
	defer d.mu.Unlock()
	for ch := range d.subs {
		select {
		case ch <- msg:
		default:
		}
	}
}

func (d *dashboard) stream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	ch := make(chan []byte, 64)
	d.mu.Lock()
	d.subs[ch] = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.subs, ch)
		d.mu.Unlock()
	}()
	rc := http.NewResponseController(w)
	fmt.Fprint(w, ": connected\n\n")
	rc.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			if _, err := w.Write(msg); err != nil {
				return
			}
			rc.Flush()
		}
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func shorten(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
