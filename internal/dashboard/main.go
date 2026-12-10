// Command dashboard is a read-only live view of the POC. Once a second it reads
// virtual object state from Restate's admin SQL API, diffs it against the last
// snapshot to produce events, and pushes both to the browser over SSE.
// Open http://localhost:8090.
package main

import (
	"bytes"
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

	"entity-count-verifier/internal/utils"
)

//go:embed index.html
var page []byte

var (
	adminURL  = env("RESTATE_ADMIN_URL", "http://localhost:9070")
	threshold = 3 // must match driftThreshold in monitor_tenant.go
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

type Retry struct {
	ID      string `json:"id"`
	Target  string `json:"target"`
	Step    string `json:"step"`
	Failure string `json:"failure"`
	Count   int    `json:"count"`
}

type Snapshot struct {
	At       time.Time                  `json:"at"`
	Entities []string                   `json:"entities"`
	Jobs     []Job                      `json:"jobs"`
	Tenants  map[string]map[string]Cell `json:"tenants"`
	Totals   map[string]int             `json:"totals"`
	Retries  []Retry                    `json:"retries"`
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
	retries map[string]int
	subs    map[chan []byte]bool
}

func main() {
	if v, err := strconv.Atoi(os.Getenv("DRIFT_THRESHOLD")); err == nil {
		threshold = v
	}
	d := &dashboard{retries: map[string]int{}, subs: map[chan []byte]bool{}}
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

	live := map[string]bool{}
	for _, r := range snap.Retries {
		live[r.ID] = true
		if r.Count > d.retries[r.ID] {
			emit("retry", "", "Restate retrying %s (step %q, attempt %d): %s", r.Target, r.Step, r.Count, r.Failure)
		}
		d.retries[r.ID] = r.Count
	}
	for id := range d.retries {
		if !live[id] {
			delete(d.retries, id)
		}
	}
}

// read builds a snapshot from Restate's admin SQL API.
func read() (*Snapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var rows []struct {
		Service string `json:"service_name"`
		Key     string `json:"service_key"`
		Name    string `json:"key"`
		Value   string `json:"value_utf8"`
	}
	if err := query(ctx, `SELECT service_name, service_key, key, value_utf8 FROM state
		WHERE service_name IN ('CronJob', 'MonitorTenant', 'Remediation')`, &rows); err != nil {
		return nil, err
	}
	var invs []struct {
		ID      string `json:"id"`
		Service string `json:"target_service_name"`
		Key     string `json:"target_service_key"`
		Handler string `json:"target_handler_name"`
		Count   int    `json:"retry_count"`
		Failure string `json:"last_failure"`
		Step    string `json:"last_failure_related_command_name"`
	}
	if err := query(ctx, `SELECT id, target_service_name, target_service_key, target_handler_name,
		retry_count, last_failure, last_failure_related_command_name
		FROM sys_invocation WHERE status = 'backing-off'`, &invs); err != nil {
		return nil, err
	}

	snap := &Snapshot{At: time.Now().UTC(), Tenants: map[string]map[string]Cell{}, Totals: map[string]int{}, Retries: []Retry{}}
	drift, reconciles, alerts := map[string]map[string]int{}, map[string]map[string]int{}, map[string]map[string]int{}
	for _, r := range rows {
		switch r.Service + "/" + r.Name {
		case "CronJob/job":
			var j utils.JobInfo
			if json.Unmarshal([]byte(r.Value), &j) == nil {
				q := j.Request
				snap.Jobs = append(snap.Jobs, Job{Name: r.Key, Cron: q.CronExpression,
					Target: strings.Join([]string{q.Service, q.Key, q.Handler}, "/"), Next: j.NextExecutionTime})
				if q.Key != "" {
					snap.Entities = append(snap.Entities, q.Key)
				}
			}
		case "MonitorTenant/active":
			if r.Value == "true" {
				snap.Tenants[r.Key] = map[string]Cell{}
			}
		case "MonitorTenant/drift":
			drift[r.Key] = counts(r.Value)
		case "Remediation/drift":
			reconciles[r.Key] = counts(r.Value)
		case "Remediation/alert":
			alerts[r.Key] = counts(r.Value)
		}
	}
	slices.SortFunc(snap.Jobs, func(a, b Job) int { return strings.Compare(a.Name, b.Name) })
	slices.Sort(snap.Entities)

	for t, cells := range snap.Tenants {
		for _, e := range snap.Entities {
			n := drift[t][e]
			c := Cell{Status: status(n), Consecutive: n, Reconciles: reconciles[t][e], Alerts: alerts[t][e]}
			cells[e] = c
			snap.Totals[c.Status]++
			snap.Totals["reconciles"] += c.Reconciles
			snap.Totals["alerts"] += c.Alerts
		}
	}
	for _, inv := range invs {
		snap.Retries = append(snap.Retries, Retry{ID: inv.ID, Target: inv.Service + "/" + inv.Key + "/" + inv.Handler,
			Step: inv.Step, Failure: shorten(inv.Failure, 200), Count: inv.Count})
	}
	snap.Totals["retrying"] = len(snap.Retries)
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

func query(ctx context.Context, sql string, out any) error {
	body, _ := json.Marshal(map[string]string{"query": sql})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, adminURL+"/query", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: %s", resp.Status, shorten(string(b), 200))
	}
	var r struct {
		Rows json.RawMessage `json:"rows"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return err
	}
	return json.Unmarshal(r.Rows, out)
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

func counts(s string) map[string]int {
	m := map[string]int{}
	json.Unmarshal([]byte(s), &m)
	return m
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
