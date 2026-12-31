// The dashboard UI (htmx-ui pt2): the views the metrics daemon serves on
// its LAN listener (metrics.port) — Workers (the `/` landing), Runs,
// Run detail, New Task, the metrics view (the relay ledger's aggregates
// plus the live session counts), the Models tab — the price table
// plus the usage surfaces (ui_metrics.go) — and the Keys tab (ui_keys.go),
// the managed key pool's operational view with its seats section. Everything is
// read-only except the New-Task submit — which goes through
// internal/runstart, the exact path `wings run` submits through, so
// the form can never drift from the CLI's gates (Q4 = C) — the
// Models price save, which writes the model_prices table of the shared
// metrics db (ui_metrics.go's priceStore) — and the Keys tab's pool
// writes (ui_keys.go): the key and seat upserts and the delete and
// re-enable row actions, which write the managed pool's store tables
// (managed_keys, seats, key_assignments). All views read
// the same walks the CLI reads: Workers and Runs ride the Temporal
// visibility list `list` uses (one shared status derivation,
// runDisplayStatus), Run detail's usage table reads the same history
// `wings worker report` aggregates (Q7), and current work comes from
// the per-run task logs the `log` command parses. The serving config is
// the daemon's own (the -c the daemon was started with): it names the
// Temporal host for every walk and the fallback queue for the runs feed;
// submissions resolve the target worker's own recorded config (Q5).
package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	eyes "github.com/daedalus-garage/eyes"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	workflow "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/metricsrelay"
	"github.com/daedalus-garage/wings/internal/runstart"
	"github.com/daedalus-garage/wings/internal/version"
	"github.com/daedalus-garage/wings/internal/workflows"
)

//go:embed ui_templates.html
var uiTemplateFS embed.FS

// uiCacheCap bounds the server's caches — the started-event input cache,
// the provider-probe cache, the polled fragments' last-sent cache, and
// the CLI's closed-run park memo; past it a map drops wholesale. Inputs
// are history (immutable), probes are TTL-bound, fragments re-render from
// the same walks, and parks are immutable once closed, so a reset only
// costs re-reads, never staleness.
const uiCacheCap = 4096

// uiTestExcerptMax caps the test-log excerpt the detail page renders. The
// no-truncation rule governs what the app records (history, task logs,
// transcripts stay complete); the dashboard's excerpt panel is a viewport,
// and the complete log stays one `wings log` away.
const uiTestExcerptMax = 64 << 10

// uiServer is the dashboard's state: the serving config, the parsed
// templates, one reusable Temporal client (reset on error — the daemon
// outlives server restarts), the started-event input cache shared by the
// Workers and Runs renderers, the TTL-cached provider probes, the relay
// ledger — the same ledger the relay appends to (sqlite-backed in the
// daemon; the memory shape only where no store is wired), read here for
// the metrics views — the eyes registry whose dashboard mounts
// beside this route map (eyes.go; nil only in tests that exercise the
// htmx surfaces without the embed), the operator's model price table
// (loaded from the shared metrics db at boot, swapped whole on save,
// read-only to every renderer; priceStore nil in memory mode), and the
// last-sent fragment cache behind the polled views' unchanged-poll 204s.
type uiServer struct {
	cfg        config.Config
	tpl        *template.Template
	ledger     *metricsrelay.Ledger
	eyes       *eyes.Registry
	priceStore *priceStore
	// The managed key pool's in-process faces (D21): the pool object for
	// the runtime state (in-flight counters, hold queues, probe journal,
	// stopped FIFO), the store handle for the persistent half, and the
	// relay registry for the workers' registered aliases (the D18
	// collision warning's source). All nil in memory mode — the keys
	// screen renders its not-wired face; a store without a pool (the
	// degraded wiring) renders the entries from the store alone with "—"
	// in every runtime cell.
	pool     *metricsrelay.Pool
	mstore   *metricsrelay.Store
	registry *metricsrelay.Registry
	// overrideStore is the per-run, per-model cost override table's
	// connection to the shared metrics database (nil in memory mode,
	// where overrides live only in the in-memory map below and are lost
	// on restart). Overrides win over the derived ledger figure for a
	// run's cost line; the derived figure stays visible as reference.
	overrideStore *costOverrideStore
	// overrides is the memory-mode override map: workflow id → model →
	// override. Guarded by mu. Nil-store servers read/write it here;
	// sqlite-store servers never touch it — every read and write routes
	// through the override table (loadRunOverrides/setRunOverride/
	// deleteRunOverride delegate to the store), so this map stays empty
	// there and is not a cache of the table's rows.
	overrides map[string]map[string]costOverride

	mu     sync.Mutex
	cl     client.Client
	inputs map[string]workflows.PipelineInput
	probes map[string]uiProbe
	// probing marks the configs with a background probe refresh in
	// flight, so every expiring render does not start its own.
	probing map[string]bool
	frags   map[string][]byte
	prices  map[string]modelPrice
}

func newUIServer(cfg config.Config, ledger *metricsrelay.Ledger, gl *eyes.Registry, pstore *priceStore) *uiServer {
	tpl := template.Must(template.New("ui").Funcs(template.FuncMap{
		// div100 is the slots bar's integer percentage — busy*100/total,
		// total-proof.
		"div100": func(busy, total int) int {
			if total <= 0 {
				return 0
			}
			return busy * 100 / total
		},
		// tok and usd are the usage tables' token and cost formatters.
		"tok": fmtTokens,
		"usd": fmtUSD,
		// pathseg escapes one alias/name for a hx-post path segment:
		// PathEscape, not urlquery — the query form maps a space to '+',
		// which the mux's segment unescape leaves literal, while PathEscape
		// round-trips through PathValue exactly.
		"pathseg": url.PathEscape,
	}).ParseFS(uiTemplateFS, "ui_templates.html"))
	return &uiServer{cfg: cfg, tpl: tpl, ledger: ledger, eyes: gl, priceStore: pstore,
		inputs: map[string]workflows.PipelineInput{},
		probes: map[string]uiProbe{}, frags: map[string][]byte{},
		prices: pstore.load()}
}

// temporal returns the cached client, dialing on first use and after any
// error dropped the old one. Close is left to process exit — the daemon's
// lifetime is the server's.
func (s *uiServer) temporal() (client.Client, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cl != nil {
		return s.cl, nil
	}
	c, err := runstart.NewClient(s.cfg)
	if err != nil {
		return nil, err
	}
	s.cl = c
	return c, nil
}

// dropClient forgets a client that just failed, so the next poll dials
// fresh instead of replaying a dead connection forever.
func (s *uiServer) dropClient() {
	s.mu.Lock()
	s.cl = nil
	s.mu.Unlock()
}

// runInput returns the run's original pipeline input, decoded once from
// the workflow's started event and cached — the repo/issue/flow every
// view labels runs with. Only the map is held under the mutex: the walk
// itself runs unlocked (it can be slow on a loaded server, and s.mu also
// guards the shared Temporal client — holding it here would serialize
// every view behind every walk). The entries are immutable, so concurrent
// misses just decode twice. A failed decode degrades to the zero value
// and is cached (the payload is history — it will not improve on re-read);
// a failed walk is not cached, or one transient error would blank the
// run's labels until the cap reset.
func (s *uiServer) runInput(c client.Client, workflowID, runID string) workflows.PipelineInput {
	key := workflowID + "\x00" + runID
	s.mu.Lock()
	in, ok := s.inputs[key]
	s.mu.Unlock()
	if ok {
		return in
	}
	var decoded workflows.PipelineInput
	walkErr := false
	dc := converter.GetDefaultDataConverter()
	iter := c.GetWorkflowHistory(context.Background(), workflowID, runID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			walkErr = true
			break
		}
		if att := ev.GetWorkflowExecutionStartedEventAttributes(); att != nil {
			// Only the started event carries the input; stop as soon as it
			// is seen (or undecodable).
			if ps := att.GetInput().GetPayloads(); len(ps) > 0 {
				if dc.FromPayload(ps[0], &decoded) != nil {
					decoded = workflows.PipelineInput{}
				}
			}
			break
		}
	}
	if walkErr {
		return workflows.PipelineInput{}
	}
	s.mu.Lock()
	if len(s.inputs) >= uiCacheCap {
		s.inputs = map[string]workflows.PipelineInput{}
	}
	s.inputs[key] = decoded
	s.mu.Unlock()
	return decoded
}

// routes builds the mux behind the decided route map (Q14). Pages render
// the full shell; the `frag_` endpoints render only the polled regions
// htmx swaps. No CORS headers are set: the listener is unauthenticated
// and serves all interfaces by default (metrics.bind pins it to an
// explicit host) — a web page in the operator's browser can reach it
// cross-origin, the accepted posture for a local tool on a trusted LAN.
func (s *uiServer) routes() http.Handler {
	mux := http.NewServeMux()
	// Runs are the default view — what an operator opens the dashboard
	// for — so the root serves them and the header's first tab matches.
	mux.HandleFunc("GET /{$}", s.pageRuns)
	mux.HandleFunc("GET /workers", s.pageWorkers)
	mux.HandleFunc("GET /workers/rows", s.fragWorkers)
	mux.HandleFunc("GET /runs", s.pageRuns)
	mux.HandleFunc("GET /runs/rows", s.fragRuns)
	mux.HandleFunc("GET /runs/{id}/{run}", s.pageRun)
	mux.HandleFunc("GET /runs/{id}/{run}/body", s.fragRun)
	mux.HandleFunc("GET /runs/{id}/{run}/cot", s.fragCot)
	mux.HandleFunc("GET /new", s.pageNew)
	mux.HandleFunc("GET /new/agents", s.fragAgents)
	mux.HandleFunc("POST /new", s.submitNew)
	// The Keys tab (D21): the entry table and its polled body, the
	// add/edit form, the D18 controls (test, delete, re-enable), and the
	// seats section (D20). The forms post through htmx and re-render
	// themselves on a field error; the buttons answer flash fragments.
	mux.HandleFunc("GET /keys", s.pageKeys)
	mux.HandleFunc("GET /keys/body", s.fragKeys)
	// The entry form and the Decision API form (D11) share the save route,
	// dispatched on the submission's kind field; the Decision API form's
	// Probe button (D10) posts beside the key form's Check — one live
	// classify call against the entered endpoint, nothing persisted.
	mux.HandleFunc("POST /keys", s.saveKey)
	mux.HandleFunc("POST /keys/decision/probe", s.decisionProbe)
	// The Decision row's own action faces (the parity task's dropdown):
	// the persisted validate, the quota check-now, and the dash-managed
	// override's delete. The pool's /keys/{alias} routes keep their D12
	// refusals — the decision section operates its row itself.
	mux.HandleFunc("POST /keys/decision/validate", s.decisionValidate)
	mux.HandleFunc("POST /keys/decision/check", s.decisionCheck)
	mux.HandleFunc("POST /keys/decision/delete", s.decisionDelete)
	// The create form's Check button (CK-E): the pasted field values
	// verified before anything is saved — the ad-hoc check persists
	// nothing, the verdict renders inline in the form's action row.
	mux.HandleFunc("POST /keys/check", s.checkKeyForm)
	mux.HandleFunc("POST /keys/{alias}/delete", s.deleteKey)
	mux.HandleFunc("POST /keys/{alias}/test", s.testKey)
	mux.HandleFunc("POST /keys/{alias}/reenable", s.reenableKey)
	// The row's Check Now button (CK-G): the stored entry's quota check
	// through the standing QuotaCheck — persistence intended — the
	// refreshed triple flashed.
	mux.HandleFunc("POST /keys/{alias}/check", s.checkKeyRow)
	mux.HandleFunc("POST /seats", s.saveSeat)
	mux.HandleFunc("POST /seats/{name}/delete", s.deleteSeat)
	// The dash key's password face: unlock a locked store, or set the
	// password (the cipher-legacy toggle riding along) on an unciphered
	// one. The submit redirects back — a failure re-renders the password
	// form with the error, a success a screen with no form to keep.
	mux.HandleFunc("POST /keys/unlock", s.unlockKeys)
	// The Models tab: the price form (GET), its upsert-only save
	// (POST, a redirect back to the form), the polled body fragment
	// the header countdown re-fetches — the read-only surfaces below the
	// form (a poll may never swap the form's editable inputs) — and the
	// what-if preview fragment the modal fetches on demand (read-only,
	// nothing persisted; the save above stays the only write).
	mux.HandleFunc("GET /models", s.pageModels)
	mux.HandleFunc("GET /models/body", s.fragModels)
	mux.HandleFunc("GET /models/preview", s.previewModels)
	mux.HandleFunc("POST /models", s.saveModels)
	// Per-run, per-model cost overrides: the edit/restore UI lives on the
	// run detail page (outside the JSON-updated body region). A save
	// upserts; an empty override restores the row; the run-level restore
	// below deletes every row for the run (item 4's one clear action).
	mux.HandleFunc("POST /runs/{id}/{run}/override", s.saveRunOverride)
	mux.HandleFunc("POST /runs/{id}/{run}/restore", s.restoreRunOverrides)
	// /metrics and its polled body are the daemon's own aggregates view;
	// the trailing-slash face renders the same page. Everything else under
	// /metrics is the eyes mount's — its HTML references its
	// data/static/history paths absolutely, so its namespace serves beside
	// the daemon's exact routes, with /full-metrics the dashboard's entry
	// link. Pattern specificity keeps the two apart: the daemon's
	// method-scoped exact patterns win their paths, the mount owns the
	// rest.
	mux.HandleFunc("GET /metrics", s.pageMetrics)
	mux.HandleFunc("GET /metrics/body", s.fragMetrics)
	mux.HandleFunc("GET /metrics/{$}", s.pageMetrics)
	if s.eyes != nil {
		s.eyes.MountUI(mux)
		mux.HandleFunc("GET /full-metrics", s.eyes.DashboardHandler)
	}
	return mux
}

// render executes one template into memory before touching the writer —
// a mid-render error answers with a plain 500 instead of a torn page.
func (s *uiServer) render(w http.ResponseWriter, status int, name string, data any) {
	var b bytes.Buffer
	if err := s.tpl.ExecuteTemplate(&b, name, data); err != nil {
		http.Error(w, "render "+name+": "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(b.Bytes())
}

// renderFrag is render for the three polled fragments, with the polled
// views' click race folded in: a poll whose fresh bytes equal the last
// bytes sent for that URI answers 204 No Content — htmx counts 204 a
// successful poll but never swaps it, so stable content means stable DOM
// nodes and a click can no longer land on a card the poll just replaced.
// The cache is keyed by request URI (the fragments' filter and run-id
// state ride in it) and is per-process, so a second browser tab sharing a
// URI shares entries; that is only visible when content changed between
// this tab's last own swap and another tab's latest poll — one further
// content change and the tab resyncs. ponytail: a single-operator LAN
// tool, so that window is left as is; per-tab byte tracking is the fix
// if it ever matters.
func (s *uiServer) renderFrag(w http.ResponseWriter, req *http.Request, name string, data any) {
	var b bytes.Buffer
	if err := s.tpl.ExecuteTemplate(&b, name, data); err != nil {
		http.Error(w, "render "+name+": "+err.Error(), http.StatusInternalServerError)
		return
	}
	key := req.URL.RequestURI()
	fresh := b.Bytes()
	s.mu.Lock()
	if len(s.frags) >= uiCacheCap {
		s.frags = map[string][]byte{}
	}
	unchanged := bytes.Equal(s.frags[key], fresh)
	s.frags[key] = fresh
	s.mu.Unlock()
	if unchanged {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(fresh)
}

// acceptsJSON reports whether the request asks for a JSON response rather
// than an HTML fragment. The client foot-script's fetch loop sets
// Accept: application/json; the initial page load and htmx polls do not.
func acceptsJSON(req *http.Request) bool {
	return strings.Contains(req.Header.Get("Accept"), "application/json")
}

// writeJSON marshals v and writes it with a JSON content type.
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(v)
}

// jsonTimeframe extracts the timeframe selection from the request, defaulting
// to the whole ledger ("").
func jsonTimeframe(req *http.Request) string {
	return req.URL.Query().Get("timeframe")
}

// --- JSON response types for the seven polled regions ----------------------

// uiWorkerJSON is one worker card's display data, ready for the client to
// slot into the workers roster.
type uiWorkerJSON struct {
	Name         string       `json:"name"`
	Running      bool         `json:"running"`
	PID          int          `json:"pid"`
	Queue        string       `json:"queue"`
	SlotsBusy    int          `json:"slotsBusy"`
	SlotsFull    int          `json:"slotsFull"`
	Waiting      int          `json:"waiting"`
	StatusAge    string       `json:"statusAge"`
	ProbeMain    string       `json:"probeMain"`
	ProbeMainOK  bool         `json:"probeMainOK"`
	ProbeFB      string       `json:"probeFB"`
	ProbeFBOK    bool         `json:"probeFBOK"`
	ProbeFBArmed bool         `json:"probeFBArmed"`
	ProbeNA      string       `json:"probeNA"`
	Depth        int          `json:"depth"`
	Work         []uiWorkJSON `json:"work"`
	HasConf      bool         `json:"hasConf"`
}

type uiWorkJSON struct {
	Repo  string `json:"repo"`
	Issue string `json:"issue"`
	Stage string `json:"stage"`
	Agent string `json:"agent"`
	Round int    `json:"round"`
}

// uiRunRowJSON is one runs-feed row's display data.
type uiRunRowJSON struct {
	WorkflowID string `json:"workflowID"`
	RunID      string `json:"runID"`
	Status     string `json:"status"`
	Badge      string `json:"badge"`
	Issue      string `json:"issue"`
	Repo       string `json:"repo"`
	Queue      string `json:"queue"`
	Started    string `json:"started"`
	LastAt     string `json:"lastAt"`
	LastCoT    string `json:"lastCoT"`
}

// uiWorkersRowsJSON is the /workers/rows JSON response.
type uiWorkersRowsJSON struct {
	Workers []uiWorkerJSON `json:"workers"`
}

// uiRunsRowsJSON is the /runs/rows JSON response.
type uiRunsRowsJSON struct {
	Rows    []uiRunRowJSON `json:"rows"`
	WalkErr string         `json:"walkErr"`
	Filters struct {
		Queues []string `json:"queues"`
		Queue  string   `json:"queue"`
		Status string   `json:"status"`
	} `json:"filters"`
}

// --- JSON handlers for the seven polled regions ---------------------------

func (s *uiServer) fragWorkersJSON(w http.ResponseWriter, req *http.Request) {
	snap := s.snapshot()
	out := uiWorkersRowsJSON{Workers: make([]uiWorkerJSON, 0, len(snap.Workers))}
	for _, c := range snap.Workers {
		wj := uiWorkerJSON{
			Name:      c.Name,
			Running:   c.Running,
			PID:       c.PID,
			Queue:     c.Queue,
			SlotsBusy: c.SlotsBusy,
			SlotsFull: c.SlotsFull,
			Waiting:   c.Waiting,
			StatusAge: c.StatusAge,
			ProbeMain: c.ProbeMain, ProbeMainOK: c.ProbeMainOK,
			ProbeFB: c.ProbeFB, ProbeFBOK: c.ProbeFBOK, ProbeFBArmed: c.ProbeFBArmed,
			ProbeNA: c.ProbeNA, Depth: c.Depth, HasConf: c.HasConf,
		}
		for _, wr := range c.Work {
			wj.Work = append(wj.Work, uiWorkJSON{
				Repo: wr.Repo, Issue: wr.Issue, Stage: wr.Stage, Agent: wr.Agent, Round: wr.Round,
			})
		}
		out.Workers = append(out.Workers, wj)
	}
	writeJSON(w, out)
}

func (s *uiServer) fragRunsJSON(w http.ResponseWriter, req *http.Request) {
	snap := s.snapshot()
	f := uiFilters{
		Queues:   snap.Queues,
		Queue:    req.URL.Query().Get("queue"),
		Status:   req.URL.Query().Get("status"),
		Statuses: runStatuses,
	}
	rows := snap.Rows
	if f.Queue != "" {
		var kept []uiRunRow
		for _, r := range rows {
			if r.Queue == f.Queue {
				kept = append(kept, r)
			}
		}
		rows = kept
	}
	if f.Status != "" {
		var kept []uiRunRow
		for _, r := range rows {
			if r.Status == f.Status {
				kept = append(kept, r)
			}
		}
		rows = kept
	}
	out := uiRunsRowsJSON{
		Rows:    make([]uiRunRowJSON, 0, len(rows)),
		WalkErr: snap.WalkErr,
	}
	out.Filters.Queues = snap.Queues
	out.Filters.Queue = f.Queue
	out.Filters.Status = f.Status
	for _, r := range rows {
		out.Rows = append(out.Rows, uiRunRowJSON{
			WorkflowID: r.WorkflowID, RunID: r.RunID, Status: r.Status, Badge: r.Badge,
			Issue: r.Issue, Repo: r.Repo, Queue: r.Queue, Started: r.Started,
			LastAt: r.LastAt, LastCoT: r.LastCoT,
		})
	}
	writeJSON(w, out)
}

func (s *uiServer) fragRunJSON(w http.ResponseWriter, req *http.Request) {
	workflowID := req.PathValue("id")
	runID := req.PathValue("run")
	d, err := s.detail(workflowID, runID)
	if err != nil {
		http.Error(w, "run detail: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, runBodyJSONFromDetail(d))
}

type runBodyJSON struct {
	WorkflowID       string               `json:"workflowID"`
	RunID            string               `json:"runID"`
	Status           string               `json:"status"`
	Badge            string               `json:"badge"`
	Issue            string               `json:"issue"`
	Repo             string               `json:"repo"`
	Flow             string               `json:"flow"`
	Branch           string               `json:"branch"`
	Queue            string               `json:"queue"`
	Started          string               `json:"started"`
	LastAt           string               `json:"lastAt"`
	Duration         string               `json:"duration"`
	AvgRound         string               `json:"avgRound"`
	TotalCost        string               `json:"totalCost"`
	LedgerTotal      string               `json:"ledgerTotal"`
	LedgerCost       []uiRunModelCostJSON `json:"ledgerCost"`
	TemporalURL      string               `json:"temporalURL"`
	Nodes            []uiNodeJSON         `json:"nodes"`
	Usage            []uiUsageJSON        `json:"usage"`
	TotalIn          int64                `json:"totalIn"`
	TotalOut         int64                `json:"totalOut"`
	TotalCached      int64                `json:"totalCached"`
	GradeCard        *uiGradeCardJSON     `json:"gradeCard"`
	LogTail          string               `json:"logTail"`
	TestFound        bool                 `json:"testFound"`
	TestPassed       bool                 `json:"testPassed"`
	TestCommand      string               `json:"testCommand"`
	TestExcerpt      string               `json:"testExcerpt"`
	ReviewFound      bool                 `json:"reviewFound"`
	ReviewVd         string               `json:"reviewVd"`
	ReviewBadge      string               `json:"reviewBadge"`
	ReviewBody       string               `json:"reviewBody"`
	FilesCreated     int                  `json:"filesCreated"`
	FilesChanged     int                  `json:"filesChanged"`
	FilesFound       bool                 `json:"filesFound"`
	ChangesRequested int                  `json:"changesRequested"`
	ParkCause        string               `json:"parkCause"`
	FailCause        string               `json:"failCause"`
	StopCause        string               `json:"stopCause"`
	DependsOn        string               `json:"dependsOn"`
}

type uiRunModelCostJSON struct {
	Model   string `json:"model"`
	Calls   int64  `json:"calls"`
	Cost    string `json:"cost"`
	Derived string `json:"derived"`
}

type uiNodeJSON struct {
	Kind     string `json:"kind"`
	Role     string `json:"role"`
	Agent    string `json:"agent"`
	Outcome  string `json:"outcome"`
	Badge    string `json:"badge"`
	Duration string `json:"duration"`
}

type uiUsageJSON struct {
	Round    int    `json:"round"`
	Role     string `json:"role"`
	Agent    string `json:"agent"`
	Alias    string `json:"alias"`
	In       int64  `json:"in"`
	Out      int64  `json:"out"`
	Cached   int64  `json:"cached"`
	Duration string `json:"duration"`
	Cost     string `json:"cost"`
	NA       bool   `json:"na"`
}

type uiGradeCardJSON struct {
	Sum            string            `json:"sum"`
	JudgeOne       string            `json:"judgeOne"`
	JudgeTwo       string            `json:"judgeTwo"`
	JudgeOneReport string            `json:"judgeOneReport"`
	JudgeTwoReport string            `json:"judgeTwoReport"`
	GradeRunID     string            `json:"gradeRunID"`
	GradeRunRunID  string            `json:"gradeRunRunID"`
	Roster         []uiRosterRowJSON `json:"roster"`
}

type uiRosterRowJSON struct {
	Label  string `json:"label"`
	Models string `json:"models"`
}

func runBodyJSONFromDetail(d uiRunDetail) runBodyJSON {
	return runBodyJSON{
		WorkflowID: d.WorkflowID, RunID: d.RunID, Status: d.Status, Badge: d.Badge,
		Issue: d.Issue, Repo: d.Repo, Flow: d.Flow, Branch: d.Branch, Queue: d.Queue,
		Started: d.Started, LastAt: d.LastAt, Duration: d.Duration, AvgRound: d.AvgRound,
		TotalCost: d.TotalCost, LedgerTotal: d.LedgerTotal,
		LedgerCost:  runModelCostsToJSON(d.LedgerCost),
		TemporalURL: d.TemporalURL,
		Nodes:       nodesToJSON(d.Nodes),
		Usage:       usageToJSON(d.Usage),
		TotalIn:     d.TotalIn, TotalOut: d.TotalOut, TotalCached: d.TotalCached,
		GradeCard: gradeCardToJSON(d.GradeCard),
		LogTail:   d.LogTail,
		TestFound: d.TestFound, TestPassed: d.TestPassed, TestCommand: d.TestCommand, TestExcerpt: d.TestExcerpt,
		ReviewFound: d.ReviewFound, ReviewVd: d.ReviewVd, ReviewBadge: d.ReviewBadge, ReviewBody: d.ReviewBody,
		FilesCreated: d.FilesCreated, FilesChanged: d.FilesChanged, FilesFound: d.FilesFound,
		ChangesRequested: d.ChangesRequested,
		ParkCause:        d.ParkCause, FailCause: d.FailCause, StopCause: d.StopCause, DependsOn: d.DependsOn,
	}
}

func runModelCostsToJSON(rows []uiRunModelCost) []uiRunModelCostJSON {
	out := make([]uiRunModelCostJSON, 0, len(rows))
	for _, r := range rows {
		out = append(out, uiRunModelCostJSON{Model: r.Model, Calls: r.Calls, Cost: r.Cost, Derived: r.Derived})
	}
	return out
}

func nodesToJSON(nodes []uiNode) []uiNodeJSON {
	out := make([]uiNodeJSON, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, uiNodeJSON{
			Kind: n.Kind, Role: n.Role, Agent: n.Agent, Outcome: n.Outcome, Badge: n.Badge, Duration: n.Duration,
		})
	}
	return out
}

func usageToJSON(usage []uiUsage) []uiUsageJSON {
	out := make([]uiUsageJSON, 0, len(usage))
	for _, u := range usage {
		out = append(out, uiUsageJSON{
			Round: u.Round, Role: u.Role, Agent: u.Agent, Alias: u.Alias,
			In: u.In, Out: u.Out, Cached: u.Cached, Duration: u.Duration, Cost: u.Cost, NA: u.NA,
		})
	}
	return out
}

func gradeCardToJSON(g *uiGradeCard) *uiGradeCardJSON {
	if g == nil {
		return nil
	}
	return &uiGradeCardJSON{
		Sum: g.Sum, JudgeOne: g.JudgeOne, JudgeTwo: g.JudgeTwo,
		JudgeOneReport: g.JudgeOneReport, JudgeTwoReport: g.JudgeTwoReport,
		GradeRunID: g.GradeRunID, GradeRunRunID: g.GradeRunRunID,
		Roster: rosterToJSON(g.Roster),
	}
}

func rosterToJSON(roster []uiRosterRow) []uiRosterRowJSON {
	out := make([]uiRosterRowJSON, 0, len(roster))
	for _, r := range roster {
		out = append(out, uiRosterRowJSON{Label: r.Label, Models: r.Models})
	}
	return out
}

func (s *uiServer) fragCotJSON(w http.ResponseWriter, req *http.Request) {
	workflowID := req.PathValue("id")
	runID := req.PathValue("run")
	// The HTML face's id guard (fragCot) applies here too: the CoT walk
	// builds query filters from this id, and an unguarded ' or \ breaks
	// them. The JSON face answers the same diagnostic in its one text
	// field — the client slots it into the box — never a walk over a
	// malformed filter.
	if strings.ContainsAny(workflowID, "'\\") {
		writeJSON(w, map[string]string{"body": "workflow id carries characters the CoT walk cannot query"})
		return
	}
	cot := fragCotBody(s, workflowID, runID)
	writeJSON(w, map[string]string{"body": cot})
}

func fragCotBody(s *uiServer, workflowID, runID string) string {
	// The HTML face's posture: a failed dial leaves the client nil and
	// the history fallback leg skips — the capture and transcript legs
	// still serve the face. Answering "" here instead would blank the
	// open box on a transient dial failure while the HTML face renders
	// the fallback material.
	var c client.Client
	if cc, err := s.temporal(); err == nil {
		c = cc
	}
	src := fmt.Sprintf("http://127.0.0.1:%d", s.cfg.Metrics.RelayPort)
	return liveCotSectionWith(c, workflowID, runID, src)
}

// --- Models/Metrics/Keys JSON (data folded in ui_metrics.go / ui_keys.go) ---

func (s *uiServer) fragModelsJSON(w http.ResponseWriter, req *http.Request) {
	tf := jsonTimeframe(req)
	entries := s.ledgerEntries()
	// The label cells fold by the data clock (the newest entry's stamp) —
	// a live clock drifts them across a second boundary and breaks payload
	// determinism. The timeframe window bounds answer to the wall clock
	// instead (tfWallAnchor): "24h" ends at the operator's now, and a
	// custom since-date reads future against it, never against the newest
	// entry's stamp.
	now := time.Now()
	if len(entries) > 0 {
		now = entries[len(entries)-1].At
	}
	v := buildModelsViewTF(now, entries, s.currentPrices(), tf)
	writeJSON(w, modelsBodyJSON{
		Window:      v.Window,
		ModelTable:  usageTableToJSON(v.ModelTable),
		WorkerTable: usageTableToJSON(v.WorkerTable),
		Tiles:       tilesToJSON(v.Tiles),
	})
}

type modelsBodyJSON struct {
	Window      string             `json:"window"`
	ModelTable  usageTableJSON     `json:"modelTable"`
	WorkerTable usageTableJSON     `json:"workerTable"`
	Tiles       uiDerivedTilesJSON `json:"tiles"`
}

type usageTableJSON struct {
	Head string                `json:"head"`
	Rows []metricsUsageRowJSON `json:"rows"`
}

type metricsUsageRowJSON struct {
	Key        string `json:"key"`
	Src        string `json:"src"`
	Consumer   string `json:"consumer"`
	Calls      int64  `json:"calls"`
	In         int64  `json:"in"`
	Out        int64  `json:"out"`
	CacheRead  int64  `json:"cacheRead"`
	CacheWrite int64  `json:"cacheWrite"`
	Runs       int    `json:"runs"`
	Dev        int64  `json:"dev"`
	Test       int64  `json:"test"`
	Review     int64  `json:"review"`
	HitPct     string `json:"hitPct"`
	OK2xx      int64  `json:"ok2xx"`
	R429       int64  `json:"r429"`
	R4xx       int64  `json:"r4xx"`
	R5xx       int64  `json:"r5xx"`
	P50        string `json:"p50"`
	P95        string `json:"p95"`
	RPM        string `json:"rpm"`
	Last       string `json:"last"`
	Priced     bool   `json:"priced"`
	Cost       string `json:"cost"`
}

type uiDerivedTilesJSON struct {
	TokensPerRun    string `json:"tokensPerRun"`
	TokensPerWorker string `json:"tokensPerWorker"`
	DevLoop         string `json:"devLoop"`
	TestLoop        string `json:"testLoop"`
	Drift           string `json:"drift"`
	RoundSpan       string `json:"roundSpan"`
}

func usageTableToJSON(t usageTable) usageTableJSON {
	out := usageTableJSON{Head: t.Head, Rows: make([]metricsUsageRowJSON, 0, len(t.Rows))}
	for _, r := range t.Rows {
		out.Rows = append(out.Rows, metricsUsageRowToJSON(r))
	}
	return out
}

func metricsUsageRowToJSON(r metricsUsageRow) metricsUsageRowJSON {
	return metricsUsageRowJSON{
		Key: r.Key, Src: r.Src, Consumer: r.Consumer,
		Calls: r.Calls, In: r.In, Out: r.Out,
		CacheRead: r.CacheRead, CacheWrite: r.CacheWrite,
		Runs: r.Runs, Dev: r.Dev, Test: r.Test, Review: r.Review,
		HitPct: r.HitPct, OK2xx: r.OK2xx, R429: r.R429, R4xx: r.R4xx, R5xx: r.R5xx,
		P50: r.P50, P95: r.P95, RPM: r.RPM, Last: r.Last,
		Priced: r.Priced, Cost: fmtUSD(r.Cost),
	}
}

func tilesToJSON(t uiDerivedTiles) uiDerivedTilesJSON {
	return uiDerivedTilesJSON{
		TokensPerRun: t.TokensPerRun, TokensPerWorker: t.TokensPerWorker,
		DevLoop: t.DevLoop, TestLoop: t.TestLoop, Drift: t.Drift, RoundSpan: t.RoundSpan,
	}
}

func (s *uiServer) fragMetricsJSON(w http.ResponseWriter, req *http.Request) {
	tf := jsonTimeframe(req)
	v := s.metricsViewTF(tf)
	writeJSON(w, metricsBodyJSON{
		Relay:    relayTotalsToJSON(v.Relay),
		Sessions: sessionsToJSON(v.Sessions),
		WalkErr:  v.WalkErr,
		Managed:  managedToJSON(v.Managed),
	})
}

type metricsBodyJSON struct {
	Relay    relayTotalsJSON     `json:"relay"`
	Sessions []queueSessionsJSON `json:"sessions"`
	WalkErr  string              `json:"walkErr"`
	Managed  *managedJSON        `json:"managed"`
}

type relayTotalsJSON struct {
	Calls  int64                   `json:"calls"`
	Hour   int64                   `json:"hour"`
	Errors int64                   `json:"errors"`
	In     int64                   `json:"in"`
	Out    int64                   `json:"out"`
	Window string                  `json:"window"`
	Worker []relayWorkerTotalsJSON `json:"worker"`
}

type relayWorkerTotalsJSON struct {
	Worker   string `json:"worker"`
	Consumer string `json:"consumer"`
	Calls    int64  `json:"calls"`
	In       int64  `json:"in"`
	Out      int64  `json:"out"`
	Errors   int64  `json:"errors"`
	Last     string `json:"last"`
}

type queueSessionsJSON struct {
	Queue   string `json:"queue"`
	Running int    `json:"running"`
	Waiting int    `json:"waiting"`
	Total   int    `json:"total"`
}

func relayTotalsToJSON(r relayTotals) relayTotalsJSON {
	out := relayTotalsJSON{
		Calls: r.Calls, Hour: r.Hour, Errors: r.Errors,
		In: r.In, Out: r.Out, Window: r.Window,
		Worker: make([]relayWorkerTotalsJSON, 0, len(r.Worker)),
	}
	for _, wr := range r.Worker {
		out.Worker = append(out.Worker, relayWorkerTotalsJSON{
			Worker: wr.Worker, Consumer: wr.Consumer, Calls: wr.Calls,
			In: wr.In, Out: wr.Out, Errors: wr.Errors, Last: wr.Last,
		})
	}
	return out
}

func sessionsToJSON(sessions []uiQueueSessions) []queueSessionsJSON {
	out := make([]queueSessionsJSON, 0, len(sessions))
	for _, qs := range sessions {
		out = append(out, queueSessionsJSON{
			Queue: qs.Queue, Running: qs.Running, Waiting: qs.Waiting, Total: qs.Total,
		})
	}
	return out
}

type managedJSON struct {
	Keys       []managedKeyJSON       `json:"keys"`
	Seats      []managedSeatJSON      `json:"seats"`
	SeatKeys   []managedSeatKeyJSON   `json:"seatKeys"`
	SeatModels []managedSeatModelJSON `json:"seatModels"`
}

type managedKeyJSON struct {
	Alias   string   `json:"alias"`
	Status  string   `json:"status"`
	Badge   string   `json:"badge"`
	Calls   int64    `json:"calls"`
	In      int64    `json:"in"`
	Out     int64    `json:"out"`
	Cost    string   `json:"cost"`
	Workers []string `json:"workers"`
}

type managedSeatJSON struct {
	Name  string `json:"name"`
	Calls int64  `json:"calls"`
	In    int64  `json:"in"`
	Out   int64  `json:"out"`
	Cost  string `json:"cost"`
}

// managedSeatKeyJSON / managedSeatModelJSON are the Seats section's two
// breakdown folds — the per-bound-key distribution and the per-model
// rows the initial render lays out beside the seat fold.
type managedSeatKeyJSON struct {
	Seat  string `json:"seat"`
	Alias string `json:"alias"`
	Calls int64  `json:"calls"`
}

type managedSeatModelJSON struct {
	Seat  string `json:"seat"`
	Model string `json:"model"`
	Calls int64  `json:"calls"`
	In    int64  `json:"in"`
	Out   int64  `json:"out"`
}

func managedToJSON(m *uiManagedFold) *managedJSON {
	if m == nil || (len(m.Keys) == 0 && len(m.Seats) == 0 && len(m.SeatKeys) == 0 && len(m.SeatModels) == 0) {
		return nil
	}
	out := &managedJSON{}
	for _, k := range m.Keys {
		out.Keys = append(out.Keys, managedKeyJSON{
			Alias: k.Alias, Status: k.Status, Badge: k.Badge,
			Calls: k.Calls, In: k.In, Out: k.Out, Cost: k.Cost,
			Workers: k.Workers,
		})
	}
	for _, s := range m.Seats {
		out.Seats = append(out.Seats, managedSeatJSON{
			Name: s.Seat, Calls: s.Calls, In: s.In, Out: s.Out, Cost: s.Cost,
		})
	}
	for _, sk := range m.SeatKeys {
		out.SeatKeys = append(out.SeatKeys, managedSeatKeyJSON{
			Seat: sk.Seat, Alias: sk.Alias, Calls: sk.Calls,
		})
	}
	for _, sm := range m.SeatModels {
		out.SeatModels = append(out.SeatModels, managedSeatModelJSON{
			Seat: sm.Seat, Model: sm.Model, Calls: sm.Calls, In: sm.In, Out: sm.Out,
		})
	}
	return out
}

func (s *uiServer) fragKeysJSON(w http.ResponseWriter, req *http.Request) {
	tf := jsonTimeframe(req)
	writeJSON(w, s.keysViewJSON(tf))
}

type keysBodyJSON struct {
	Overview   keysOverviewJSON `json:"overview"`
	Stops      []keysStopJSON   `json:"stops"`
	Rows       []keysRowJSON    `json:"rows"`
	Seats      []keysSeatJSON   `json:"seats"`
	Degraded   bool             `json:"degraded"`
	StoreErr   string           `json:"storeErr"`
	Locked     bool             `json:"locked"`
	NoPassword bool             `json:"noPassword"`
	NotWired   bool             `json:"notWired"`
}

type keysOverviewJSON struct {
	Sections []keysSectionJSON `json:"sections"`
	Stopped  int               `json:"stopped"`
}

type keysSectionJSON struct {
	Wire     string        `json:"wire"`
	Dev      keysClassJSON `json:"dev"`
	Reviewer keysClassJSON `json:"reviewer"`
}

type keysClassJSON struct {
	Class      string `json:"class"`
	Model      string `json:"model"`
	Badge      string `json:"badge"`
	Fallback   bool   `json:"fallback"`
	Eligible   int    `json:"eligible"`
	Dry        int    `json:"dry"`
	Expired    int    `json:"expired"`
	Waiting    int    `json:"waiting"`
	WaitingTip string `json:"waitingTip"`
}

type keysStopJSON struct {
	Wire     string `json:"wire"`
	Worker   string `json:"worker"`
	Priority int    `json:"priority"`
	Reason   string `json:"reason"`
	At       string `json:"at"`
}

type keysRowJSON struct {
	Alias            string   `json:"alias"`
	Wire             string   `json:"wire"`
	Class            string   `json:"class"`
	Host             string   `json:"host"`
	Models           string   `json:"models"`
	KeyMasked        string   `json:"keyMasked"`
	Tier             int      `json:"tier"`
	CapWorkers       string   `json:"capWorkers"`
	CapRuns          string   `json:"capRuns"`
	QuotaWindowType  string   `json:"quotaWindowType"`
	QuotaUsedPercent string   `json:"quotaUsedPercent"`
	QuotaReset       string   `json:"quotaReset"`
	QuotaNext        string   `json:"quotaNext"`
	Enabled          bool     `json:"enabled"`
	Status           string   `json:"status"`
	Note             string   `json:"note"`
	Badge            string   `json:"badge"`
	Workers          []string `json:"workers"`
	Seats            []string `json:"seats"`
	HoldCount        int      `json:"holdCount"`
	Holding          []string `json:"holding"`
	Calls            int64    `json:"calls"`
	In               int64    `json:"in"`
	Out              int64    `json:"out"`
	Cost             string   `json:"cost"`
}

type keysSeatJSON struct {
	Name       string `json:"name"`
	HasSecret  bool   `json:"hasSecret"`
	BoundAlias string `json:"boundAlias"`
	BoundState string `json:"boundState"`
	Priority   int    `json:"priority"`
	Enabled    bool   `json:"enabled"`
	Calls      int64  `json:"calls"`
	In         int64  `json:"in"`
	Out        int64  `json:"out"`
	Cost       string `json:"cost"`
}

func keysOverviewToJSON(o uiPoolOverview) keysOverviewJSON {
	out := keysOverviewJSON{Stopped: o.Stopped}
	for _, sec := range o.Sections {
		out.Sections = append(out.Sections, keysSectionJSON{
			Wire: sec.Wire,
			Dev: keysClassJSON{Class: sec.Dev.Class, Model: sec.Dev.Model, Badge: sec.Dev.Badge,
				Fallback: sec.Dev.Fallback, Eligible: sec.Dev.Eligible, Dry: sec.Dev.Dry,
				Expired: sec.Dev.Expired, Waiting: sec.Dev.Waiting, WaitingTip: sec.Dev.WaitingTip},
			Reviewer: keysClassJSON{Class: sec.Reviewer.Class, Model: sec.Reviewer.Model, Badge: sec.Reviewer.Badge,
				Fallback: sec.Reviewer.Fallback, Eligible: sec.Reviewer.Eligible, Dry: sec.Reviewer.Dry,
				Expired: sec.Reviewer.Expired, Waiting: sec.Reviewer.Waiting, WaitingTip: sec.Reviewer.WaitingTip},
		})
	}
	return out
}

func keysStopsToJSON(stops []uiStopRow) []keysStopJSON {
	out := make([]keysStopJSON, 0, len(stops))
	for _, st := range stops {
		out = append(out, keysStopJSON{
			Wire: st.Wire, Worker: st.Worker, Priority: st.Priority, Reason: st.Reason, At: st.At,
		})
	}
	return out
}

func keysRowsToJSON(rows []uiKeyRow) []keysRowJSON {
	out := make([]keysRowJSON, 0, len(rows))
	for _, r := range rows {
		out = append(out, keysRowJSON{
			Alias: r.Alias, Wire: r.Wire, Class: r.Class, Host: r.Host, Models: r.Models,
			KeyMasked: r.KeyMasked, Tier: r.Tier, CapWorkers: r.CapWorkers, CapRuns: r.CapRuns,
			QuotaWindowType: r.QuotaWindowType, QuotaUsedPercent: r.QuotaUsedPercent,
			QuotaReset: r.QuotaReset, QuotaNext: r.QuotaNext, Enabled: r.Enabled,
			Status: r.Status, Note: r.Note, Badge: r.Badge, Workers: r.Workers, Seats: r.Seats,
			HoldCount: r.HoldCount, Holding: r.Holding,
			Calls: r.Calls, In: r.In, Out: r.Out, Cost: r.Cost,
		})
	}
	return out
}

func keysSeatsToJSON(seats []uiSeatRow) []keysSeatJSON {
	out := make([]keysSeatJSON, 0, len(seats))
	for _, s := range seats {
		out = append(out, keysSeatJSON{
			Name: s.Name, HasSecret: s.HasSecret, BoundAlias: s.BoundAlias,
			BoundState: s.BoundState, Priority: s.Priority, Enabled: s.Enabled,
			Calls: s.Calls, In: s.In, Out: s.Out, Cost: s.Cost,
		})
	}
	return out
}

// uiChrome is the shell data every page carries: the active nav tab, the
// document title, the serving build's version tag (the operator can tell
// which binary a page came from), and the stale-binary banner text —
// empty while the running executable matches the on-disk one.
type uiChrome struct {
	Nav     string
	Title   string
	Version string
	Skew    string
}

// uiChromeFor builds the shell data for one render: the version names the
// build, the skew banner names a stale one — one stat per render, no
// timer machinery (dash-hardening Q2).
func uiChromeFor(nav, title string) uiChrome {
	c := uiChrome{Nav: nav, Title: title, Version: version.String()}
	if binarySkewed() {
		c.Skew = "stale binary: the on-disk executable changed since this daemon started — run `wings dash restart` to serve the new build"
	}
	return c
}

// badgeClass maps a display status onto the component kit's badge colors —
// the claudio mapping, decided: emerald running, amber waiting, muted
// approved, red failed/parked/canceled. Paused is a resumable parked state,
// not a failure, so it renders amber with the waiting family (the
// park-cause banner keeps its red text — diagnostic content, not a status
// chip); canceled is the stop faces' face — the red preflight baseline, the
// broken chain — a stop, not a wait, so it renders red.
func badgeClass(status string) string {
	switch status {
	case "running":
		return "b-run"
	case "waiting", "pending", "paused":
		return "b-wait"
	case "approved", "completed":
		return "b-idle"
	case "parked", "failed", "canceled":
		return "b-fail"
	}
	return "b-idle"
}

// clockOrDate renders a timestamp for the tables: today's rows show the
// wall clock, older ones the date. The recent face's reference is the
// render moment itself, so call sites whose payload must fold
// byte-identical across polls render through clockOrDateRef with a data
// stamp instead.
func clockOrDate(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	t = t.Local()
	if time.Since(t) < 24*time.Hour {
		return t.Format("15:04:05")
	}
	return t.Format("2006-01-02 15:04")
}

// clockOrDateRef is clockOrDate with the recent face's reference made
// explicit: within a day of ref renders the time-of-day face, older the
// date. A zero ref — no data stamp to be recent against, or a face that
// must read absolute regardless — always renders the date, so a payload
// never flips format as a wall-clock instant passes. clockOrDate's faces
// are these faces with ref = time.Now().
func clockOrDateRef(t, ref time.Time) string {
	if t.IsZero() {
		return "-"
	}
	t = t.Local()
	if !ref.IsZero() && ref.Sub(t) < 24*time.Hour {
		return t.Format("15:04:05")
	}
	return t.Format("2006-01-02 15:04")
}

// relTime renders an age the way the samples do; zero (no attribute) is a
// dash, not a fabricated epoch.
func relTime(t time.Time, now time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := now.Sub(t)
	switch {
	case d < 45*time.Second:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}

// statusAgeCell renders a worker status file's age against the
// snapshot's data-derived clock (the feed's newest stamp) rather than the
// wall clock, keeping the collected format — payload determinism holds
// for identical inputs even across a second boundary. Zero renders the
// empty face (no cell); a stamp ahead of the clock clamps to zero rather
// than render a negative age.
func statusAgeCell(at, now time.Time) string {
	if at.IsZero() {
		return ""
	}
	d := now.Sub(at)
	if d < 0 {
		d = 0
	}
	return d.Round(time.Second).String() + " ago"
}

// uiSnapshot is one pass over the host's queues: the runs feed every view
// renders from, plus the per-queue live depth the worker cards show. One
// walk serves both the Workers and Runs renderers so the two can never
// disagree within a response.
type uiSnapshot struct {
	Generated time.Time
	Queues    []string
	Rows      []uiRunRow
	Workers   []uiWorkerCard
	// WalkErr names a failed visibility walk (the feed-down note the runs
	// view shows); the roster and the probes render regardless.
	WalkErr string
}

// uiRunRow is one runs-feed row, display-ready. startedAt backs the feed's
// sort (the rendered Started string is clock-or-date and would sort every
// older-date row above today's); templates never see it.
type uiRunRow struct {
	WorkflowID string
	RunID      string
	Status     string
	Badge      string
	Issue      string
	Repo       string
	Queue      string
	Started    string
	LastAt     string
	// LastCoT is the runs table's time-since-last-CoT cell: the relative
	// age of the row's own LastActivityAt attribute — the stamp the
	// cot-progress signal advances mid-round as the API last outputted
	// CoT — "-" before the attribute exists.
	LastCoT string

	startedAt time.Time
	// stampedAt (the row's last-activity stamp: close time, ledger fold,
	// or attribute) and cotAt (the attribute alone) feed the relative
	// cells; snapshot renders them off the feed's own newest stamp so two
	// passes over identical data render identical strings. Templates and
	// JSON never see the raw stamps.
	stampedAt time.Time
	cotAt     time.Time
}

// uiWork is one in-flight round on a worker's queue.
type uiWork struct {
	WorkflowID string
	Repo       string
	Issue      string
	Stage      string
	Agent      string
	Round      int
}

// uiProbeTTL is how long one worker config's provider probes serve the
// roster: each probe is a real billed completion request on the worker's
// API key, and the CLI earns one per explicit `worker status` — the
// dashboard re-renders every few seconds, so it replays a cached answer
// instead of turning the poll cadence into a paid request stream.
const uiProbeTTL = 2 * time.Minute

// uiProbe is one cached probe outcome and its fetch time.
type uiProbe struct {
	p  providerProbes
	at time.Time
}

// probeFor returns the config's probes, serving uiProbeTTL off the cache.
// An expired entry never blocks the render: probeProvider dials the
// worker's provider — it can block seconds, and once it blocked every
// page render and poll that walked the roster, so a navigation landed
// only after the provider answered. The refresh instead runs in the
// background (one in flight per config — two renders racing one expiry
// just probe twice otherwise) and a later poll picks the fresh probes
// up; the current answer renders stale for one cycle, which is the
// badge's own contract ("TTL-cached, may be stale"). An entry that does
// not exist yet — first render after a daemon start, or after the cache
// cap reset — has no current answer, and the zero struct's !Main.OK
// would paint a failed face for a probe that never ran: the NA contract
// (non-empty means nothing was probed, with the reason) covers it until
// the first probe lands.
func (s *uiServer) probeFor(confPath string) providerProbes {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.probes[confPath]
	if confPath == "" || time.Since(p.at) < uiProbeTTL {
		return p.p
	}
	if s.probing == nil {
		s.probing = map[string]bool{}
	}
	// Mark and spawn before any early return: the goroutine is the only
	// writer of s.probes, so returning first would leave a cold entry
	// probing forever.
	cold := p.at.IsZero()
	if !s.probing[confPath] {
		s.probing[confPath] = true
		go func() {
			fresh := probeProvider(confPath)
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.probes) >= uiCacheCap {
				s.probes = map[string]uiProbe{}
			}
			s.probes[confPath] = uiProbe{p: fresh, at: time.Now()}
			delete(s.probing, confPath)
		}()
	}
	if cold {
		return providerProbes{NA: "probing…"}
	}
	return p.p
}

// uiWorkerCard is one roster card, display-ready.
type uiWorkerCard struct {
	Name      string
	Running   bool
	PID       int
	Queue     string
	SlotsBusy int
	SlotsFull int
	Waiting   int
	StatusAge string
	// Probes are filled only for a running worker (a stopped one's
	// provider says nothing about its next round — there isn't one).
	ProbeMain    string
	ProbeMainOK  bool
	ProbeFB      string
	ProbeFBOK    bool
	ProbeFBArmed bool
	ProbeNA      string
	Depth        int
	Work         []uiWork
	HasConf      bool
}

// hostQueues derives the queues the dashboard scopes to: every queue this
// host's workers have been seen on (their status files and config
// records), plus the daemon's own.
func (s *uiServer) hostQueues(rows []workerRow) []string {
	seen := map[string]bool{}
	var qs []string
	add := func(q string) {
		if q != "" && !seen[q] {
			seen[q] = true
			qs = append(qs, q)
		}
	}
	for _, r := range rows {
		add(r.TaskQueue)
		if conf := recordedConfigPath(r.Name); conf != "" {
			if cfg, err := config.Load(conf); err == nil {
				add(cfg.Temporal.TaskQueue)
			}
		}
	}
	add(s.cfg.Temporal.TaskQueue)
	sort.Strings(qs)
	return qs
}

// snapshot walks the host's queues once and assembles everything the
// Workers and Runs renderers need. Failures degrade per piece: a failed
// queue walk notes WalkErr and keeps the rest; a worker with no probe
// target shows n/a; a run without a decodable input renders empty labels.
// snapshot is one pass over the host's queues and workers. The relative
// cells render off the feed's own newest stamp (close times, ledger folds,
// activity attributes) rather than a live clock, so two passes over
// identical data render identical payloads — the same rule the Models
// face's JSON folds by; a feed with no stamps at all renders no relative
// cell, so its clock never reaches a payload.
func (s *uiServer) snapshot() uiSnapshot {
	snap := uiSnapshot{Generated: time.Now()}
	rows := collectWorkerRows()
	queues := s.hostQueues(rows)
	snap.Queues = queues

	byQueue := map[string][]uiRunRow{}
	var newest time.Time // the feed's own newest activity stamp
	if c, err := s.temporal(); err != nil {
		snap.WalkErr = err.Error()
	} else {
		// One ledger fold per feed render backs the running rows' Activity
		// cell (the newestLedgerAt degrade below): an unwired relay costs
		// a nil return here, a wired one one ascending read per render.
		ledger := s.ledgerEntries()
		dc := converter.GetDefaultDataConverter()
		for _, q := range queues {
			resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
				Namespace: "default",
				PageSize:  100,
				Query:     fmt.Sprintf("TaskQueue = '%s'", q),
			})
			if err != nil {
				s.dropClient()
				snap.WalkErr = err.Error()
				continue
			}
			for _, info := range resp.GetExecutions() {
				vis := decodeRunVisibility(info.GetSearchAttributes(), dc)
				in := s.runInput(c, info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId())
				row := uiRunRow{
					WorkflowID: info.GetExecution().GetWorkflowId(),
					RunID:      info.GetExecution().GetRunId(),
					Status:     runDisplayStatus(c, info, vis),
					Issue:      in.IssueID,
					Repo:       in.RepoPath,
					Queue:      q,
				}
				row.startedAt = info.GetStartTime().AsTime()
				// A closed row's Activity is its close time. A running row's
				// is the freshest stamp known: mid-round, a jailed
				// claude/pi/codex round's cot-progress signals advance
				// LastActivityAt with the round's newest transcript write,
				// while the relay ledger's newest provider call covers
				// every agent — aider, opencode, and hands keep no
				// transcript the attribute follows. The newer of the two
				// wins, and the cell never regresses across a poll. With
				// neither (no relay, no upsert yet) the zero time renders
				// the dash — never a fabricated stamp. The stamps render
				// after the walk, off the feed's own newest (determinism).
				if closed := info.GetCloseTime(); closed.IsValid() {
					row.stampedAt = closed.AsTime()
				} else {
					at := newestLedgerAt(ledger, row.WorkflowID)
					if vis.LastAt.After(at) {
						at = vis.LastAt
					}
					row.stampedAt = at
				}
				row.cotAt = vis.LastAt
				if row.stampedAt.After(newest) {
					newest = row.stampedAt
				}
				if row.cotAt.After(newest) {
					newest = row.cotAt
				}
				row.Badge = badgeClass(row.Status)
				snap.Rows = append(snap.Rows, row)
				byQueue[q] = append(byQueue[q], row)
			}
		}
	}
	// The workers' status-file stamps join the feed's newest-activity
	// fold: the status age cell derives from the same data-derived clock
	// the relative feed cells render off, so two passes over identical
	// data fold identical payloads (the Models face's rule). A fresh
	// status file is itself data — its stamp is the newest thing a
	// heartbeat-only host holds.
	for _, r := range rows {
		if r.statusAt.After(newest) {
			newest = r.statusAt
		}
	}
	if !newest.IsZero() {
		snap.Generated = newest
	}
	// The runs rows' faces render here, off the feed's own stamps: the
	// relative cells off the generated clock (relTime), Started off the
	// same newest stamp (clockOrDateRef) — a wall-anchored recent face
	// flips to the date the moment a stamp ages past its day, moving
	// bytes in a payload two identical-input fetches must render
	// identically. startedAt folds into no clock, so a ref behind a
	// row's start reads the negative age as recent — the freshest thing
	// the feed holds, the face the wall anchor gave it.
	for i := range snap.Rows {
		snap.Rows[i].Started = clockOrDateRef(snap.Rows[i].startedAt, newest)
		snap.Rows[i].LastAt = relTime(snap.Rows[i].stampedAt, snap.Generated)
		snap.Rows[i].LastCoT = relTime(snap.Rows[i].cotAt, snap.Generated)
	}
	sort.SliceStable(snap.Rows, func(i, j int) bool {
		return snap.Rows[i].startedAt.After(snap.Rows[j].startedAt)
	})

	live := func(q string) int {
		n := 0
		for _, r := range byQueue[q] {
			if r.Status == "running" || r.Status == "waiting" {
				n++
			}
		}
		return n
	}
	for _, r := range rows {
		card := uiWorkerCard{
			Name:      r.Name,
			Running:   r.Running,
			PID:       r.PID,
			Queue:     r.TaskQueue,
			SlotsBusy: r.SlotsBusy,
			SlotsFull: r.SlotsTotal,
			Waiting:   r.RoundsWaiting,
			HasConf:   recordedConfigPath(r.Name) != "",
		}
		// The fresh-file age renders off the snapshot's data-derived
		// clock (statusAgeCell); "stale" and the no-file faces keep the
		// collect pass's static words.
		if !r.statusAt.IsZero() {
			card.StatusAge = statusAgeCell(r.statusAt, snap.Generated)
		} else {
			card.StatusAge = r.StatusAge
		}
		if card.Queue == "" {
			if conf := recordedConfigPath(r.Name); conf != "" {
				if cfg, err := config.Load(conf); err == nil {
					card.Queue = cfg.Temporal.TaskQueue
				}
			}
		}
		if card.Running && card.HasConf {
			p := s.probeFor(recordedConfigPath(r.Name))
			card.ProbeMain, card.ProbeMainOK = p.Main.Detail, p.Main.OK
			card.ProbeFB, card.ProbeFBOK = p.Fb.Detail, p.Fb.OK
			card.ProbeFBArmed = p.FbArmed
			card.ProbeNA = p.NA
		}
		if card.Queue != "" {
			card.Depth = live(card.Queue)
			if card.Running {
				card.Work = s.queueWork(byQueue[card.Queue])
			}
		}
		snap.Workers = append(snap.Workers, card)
	}
	return snap
}

// queueWork derives a queue's in-flight rounds from its running runs' task
// logs — the same parser `wings log` uses. The work is attributed to
// the queue, not the worker process: history stamps Usage.Worker only at
// round end and the task-log header carries no worker name, so on a host
// where several live workers share one queue every one of them shows the
// queue's work. ponytail: per-worker attribution waits for a round-start
// stamp that names the worker.
func (s *uiServer) queueWork(rows []uiRunRow) []uiWork {
	c, err := s.temporal()
	if err != nil {
		return nil
	}
	var works []uiWork
	for _, r := range rows {
		if r.Status != "running" && r.Status != "waiting" {
			continue
		}
		path, err := activities.TaskLogPath(r.WorkflowID)
		if err != nil {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			continue // no log, no round in flight
		}
		log := string(data)
		name, stage, _, running := lastRoundState(log)
		if !running {
			continue
		}
		if stage == "" {
			stage = "unknown"
		}
		in := s.runInput(c, r.WorkflowID, r.RunID)
		works = append(works, uiWork{
			WorkflowID: r.WorkflowID,
			Repo:       in.RepoPath,
			Issue:      in.IssueID,
			Stage:      stage,
			Agent:      name,
			Round:      strings.Count(log, " round started: "),
		})
	}
	return works
}

// pageWorkers renders `/` and `/workers` — the dashboard's landing view.
func (s *uiServer) pageWorkers(w http.ResponseWriter, req *http.Request) {
	snap := s.snapshot()
	s.render(w, http.StatusOK, "page_workers", struct {
		Chrome uiChrome
		Snap   uiSnapshot
	}{uiChromeFor("workers", "wings — workers"), snap})
}

// fragWorkers is the workers view's polled region: the cards alone.
func (s *uiServer) fragWorkers(w http.ResponseWriter, req *http.Request) {
	if acceptsJSON(req) {
		s.fragWorkersJSON(w, req)
		return
	}
	snap := s.snapshot()
	s.renderFrag(w, req, "frag_workers", snap)
}

// uiFilters carries the runs feed's filter state; the selects re-render
// the rows server-side (no client-side filtering to drift).
type uiFilters struct {
	Queues   []string
	Queue    string
	Statuses []string
	Status   string
}

// runStatuses is the filter's option set: every status the shared
// derivation can render — the WingsStatus vocabulary (Q6) for live
// runs plus the display taxonomy's closed faces (completed, paused,
// canceled) and the pending hold.
var runStatuses = []string{"running", "waiting", "pending", "approved", "parked", "failed", "canceled", "completed", "paused"}

func (s *uiServer) pageRuns(w http.ResponseWriter, req *http.Request) {
	s.runsView(w, req, "page_runs")
}

// fragRuns is the runs view's polled region: the table body alone, so the
// filter selects are never swapped out from under the operator's cursor.
func (s *uiServer) fragRuns(w http.ResponseWriter, req *http.Request) {
	if acceptsJSON(req) {
		s.fragRunsJSON(w, req)
		return
	}
	s.runsView(w, req, "frag_runs")
}

func (s *uiServer) runsView(w http.ResponseWriter, req *http.Request, tpl string) {
	snap := s.snapshot()
	f := uiFilters{
		Queues:   snap.Queues,
		Queue:    req.URL.Query().Get("queue"),
		Statuses: runStatuses,
		Status:   req.URL.Query().Get("status"),
	}
	rows := snap.Rows
	if f.Queue != "" {
		var kept []uiRunRow
		for _, r := range rows {
			if r.Queue == f.Queue {
				kept = append(kept, r)
			}
		}
		rows = kept
	}
	if f.Status != "" {
		var kept []uiRunRow
		for _, r := range rows {
			if r.Status == f.Status {
				kept = append(kept, r)
			}
		}
		rows = kept
	}
	data := struct {
		Chrome  uiChrome
		Filters uiFilters
		Rows    []uiRunRow
		WalkErr string
	}{uiChromeFor("runs", "wings — runs"), f, rows, snap.WalkErr}
	if tpl == "frag_runs" {
		s.renderFrag(w, req, tpl, data)
		return
	}
	s.render(w, http.StatusOK, tpl, data)
}

// uiUsage is one usage-table row — the per-round figures `wings worker
// report` aggregates, here raw per the no-truncation stance (the sums are
// eyes' charts' job). NA renders the literal `n/a` for agents without
// capture. Alias is the serving pool entry the round's provider calls rode
// (D18 — the ledger fold's newest stamp for the round), "-" when the run
// has no managed attribution. Cached is the round's cache-read side
// (Q2 — cache-write tokens ride the ledger fold's In-rate pricing and get
// no page cell), summed into the totals row.
type uiUsage struct {
	Round    int
	Role     string
	Agent    string
	Alias    string
	In       int64
	Out      int64
	Cached   int64
	Duration string
	Cost     string
	NA       bool
}

// usageRow builds one usage-table row from a round's history usage — the
// token and duration figures only. The cost cell is deliberately absent:
// the CLI's self-reported total is never displayed (dash-hardening Q3 —
// the calc's only source is the operator's prices), so detail() fills
// Cost from the priced ledger fold or the dash.
func usageRow(round int, role, agent string, u activities.Usage) uiUsage {
	return uiUsage{
		Round:    round,
		Role:     role,
		Agent:    agent,
		In:       u.InputTokens,
		Out:      u.OutputTokens,
		Cached:   u.CacheReadTokens,
		Duration: dur(u.Duration),
		NA:       u == (activities.Usage{}),
	}
}

// uiNode is one timeline-rail entry: an agent round or a test-suite run,
// in history order.
type uiNode struct {
	Kind     string // "round" | "test"
	Role     string
	Agent    string
	Outcome  string
	Badge    string
	Duration string
}

// uiRunDetail is the run-detail page's data. Absolute times only — an
// unchanged run renders byte-identical across polls, so the htmx swap is
// visually silent (the decided behavior).
type uiRunDetail struct {
	WorkflowID string
	RunID      string
	Status     string
	Badge      string
	// ParkCause carries a parked run's own reason (the PARKED: result's
	// text, or the awaiting-maintainer hold on older workers), FailCause
	// the last failed activity's failure message, and StopCause a canceled
	// stop's reason (the cancellation close's details payload,
	// stopCanceled) — the three closed faces whose cause the badge alone
	// drops; all empty when the walk found none.
	ParkCause string
	FailCause string
	StopCause string
	Issue     string
	Repo      string
	Flow      string
	Branch    string
	Queue     string
	DependsOn string
	Started   string
	LastAt    string
	// Duration is the run's wall time derived from the walk's own
	// endpoints — the close time for a closed run, the walk's last event
	// time (the LastActivity attribute) for one still running, so an
	// unchanged history renders an unchanged span. AvgRound is the mean
	// wall span over the run's agentic rounds (agent and review; suite
	// nodes excluded — a different kind of work), the same per-round face
	// the rail renders, averaged. Empty renders the dash (no events, no
	// rounds). Both derive at render; nothing new is polled.
	Duration string
	AvgRound string
	// FilesCreated and FilesChanged are the completion-time stamp's
	// figures (the Q1 ruling: deletions and renames counted inside
	// changed), decoded from the count activity's recorded result — the
	// latest stamp wins on the walk's chronological pass. FilesFound
	// separates a genuine zero-count stamp (an approved no-op round) from
	// a run that never completed and so carries no stamp at all: the dash
	// renders for the latter only.
	FilesCreated int
	FilesChanged int
	FilesFound   bool
	// ChangesRequested counts the review rounds whose verdict was
	// CHANGES_REQUESTED (the Q3 ruling: genuine requests only — NoVerdict
	// and repair-layer rounds are infrastructure failure, not requests).
	// Derived at render from the verdict the walk already computes; zero
	// means first-pass approval.
	ChangesRequested int
	// TotalIn/TotalOut/TotalCached are the usage table's totals row — the
	// sums of the decoded per-round rows (Cached = Σ CacheReadTokens per
	// Q2). Source is history only; rounds whose usage decoded NA
	// contribute zero, never n/a.
	TotalIn     int64
	TotalOut    int64
	TotalCached int64
	TemporalURL string
	Nodes       []uiNode
	Usage       []uiUsage
	TotalCost   string
	// LedgerCost is the run's relay-ledger cost section (ui_metrics.go):
	// per-model rows over the run's own ledger entries — priced models,
	// plus any row a stored override lifts out of the dash. LedgerTotal
	// is the rendered sum, or the dash when no prices are saved, the run
	// has no priced keyed calls, and nothing is overridden.
	LedgerCost  []uiRunModelCost
	LedgerTotal string
	// OverrideRows is the override card's layout: every model the run's
	// ledger knows, priced or not — item 4's edit adds a model's per-run
	// cost even when the Models screen carries no rate for it, so the
	// card cannot gate on the derived section's rows. Priced rows carry
	// the effective figure (the override wins, the derived reference
	// beneath); unpriced rows carry an empty input until the operator
	// sets one. The card lives outside the polled region, so these rows
	// ride the page render only.
	OverrideRows []uiRunModelCost
	TestFound    bool
	TestPassed   bool
	TestCommand  string
	TestExcerpt  string
	ReviewFound  bool
	ReviewVd     string
	ReviewBadge  string
	ReviewBody   string
	// LogTail is the run's captured task log, bounded to its tail, with
	// the CLI's freshness line appended (taskLogTail) — the same material
	// `wings log` prints, kept out of the page's first paint inside a
	// collapsed details.
	LogTail string
	// GradeCard carries the run's grade face: nil — no card — when the
	// walk found no grade stamp (a run never graded, or its grade run
	// predates this session's own execution). A stamp is immutable once
	// written, so a non-nil card renders byte-identically across polls;
	// the roster line is ledger-derived and deterministic for a closed
	// run the same way every other ledger fold on this page is.
	GradeCard *uiGradeCard
}

// OverrideAny reports whether any of the override card's rows carries a
// stored override — the run-level Restore button (item 4's one clear
// action that deletes the run's override rows) renders only then.
// Derived at render, like everything else on the card.
func (d uiRunDetail) OverrideAny() bool {
	for _, r := range d.OverrideRows {
		if r.Overridden {
			return true
		}
	}
	return false
}

// uiGradeCard is the grade stamp's rendered face (the UI design ruling):
// the dominant sum, the two judge values labeled by lens, the actually-
// used per-role models roster, and the judges' reports folded with the
// grade run link.
type uiGradeCard struct {
	Sum            string // "7.5" — the 2–10 sum, half steps
	JudgeOne       string // judge one's 1–5 half-step score (the "what" lens)
	JudgeTwo       string // judge two's 1–5 half-step score (the "how" lens)
	JudgeOneReport string
	JudgeTwoReport string
	// GradeRunID / GradeRunRunID identify the grade run the stamp came
	// from — the workflow id and its stamped execution's run id, the run
	// view's own link shape (/runs/<id>/<run>).
	GradeRunID    string
	GradeRunRunID string
	// Roster is the compact per-role models line: deduplicated model
	// names in first-use order, "a → b" joined. Empty renders no line.
	Roster []uiRosterRow
}

// uiRosterRow is one roster entry: the role label and its observed
// models, first-use order, arrow-joined.
type uiRosterRow struct {
	Label  string
	Models string
}

// reviewVerdict names a reviewer round's outcome and its badge — the
// four-marker protocol plus the marker-less faces (the workflow's
// CHANGES_REQUESTED equivalence, with the repair layer's likely-verdict
// annotation when it produced one).
func reviewVerdict(r activities.ReviewResult) (string, string) {
	switch {
	case r.Approved:
		return "APPROVED", "b-run"
	case r.NeedsMaintainer:
		return "NEEDS_MAINTAINER", "b-fail"
	case r.Rebuild:
		return "REBUILD", "b-wait"
	case r.NoVerdict:
		if r.LikelyVerdict != "" {
			return "NO VERDICT → likely " + r.LikelyVerdict, "b-fail"
		}
		return "NO VERDICT", "b-fail"
	default:
		return "CHANGES_REQUESTED", "b-wait"
	}
}

// tailStr keeps a panel excerpt's last max bytes, cut on a line boundary
// so the visible half never opens mid-line.
func tailStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := s[len(s)-max:]
	if i := strings.IndexByte(cut, '\n'); i >= 0 {
		cut = cut[i+1:]
	}
	return cut
}

// temporalUILink builds the outbound link to the Temporal UI's page for
// the workflow — the audit view the dashboard deliberately does not
// duplicate. Empty when the host does not parse (no strip, not a broken
// link).
func temporalUILink(hostPort, workflowID string) string {
	host := hostPort
	if h, _, err := net.SplitHostPort(hostPort); err == nil {
		host = h
	}
	if host == "" {
		return ""
	}
	return fmt.Sprintf("http://%s:8233/namespaces/default/workflows/%s", host, url.PathEscape(workflowID))
}

// schedAgent decodes the agent override from a scheduled round's input —
// AgentRunInput for the working agent's rounds, ReviewInput for the
// reviewer's. The worker's own agent (the common case: no -cli override)
// is out of reach per round, so the column shows the override or "-".
func scheduledAgent(ps []*commonpb.Payload, dc converter.DataConverter) string {
	if len(ps) == 0 {
		return ""
	}
	var in activities.AgentRunInput
	if dc.FromPayload(ps[0], &in) == nil {
		return in.Agent
	}
	var rv activities.ReviewInput
	if dc.FromPayload(ps[0], &rv) == nil {
		return rv.Agent
	}
	return ""
}

// schedRole decodes the round's session role from a scheduled input (the
// same two payload shapes as scheduledAgent).
func schedRole(ps []*commonpb.Payload, dc converter.DataConverter) activities.SessionRole {
	if len(ps) == 0 {
		return ""
	}
	var in activities.AgentRunInput
	if dc.FromPayload(ps[0], &in) == nil {
		return in.Role
	}
	var rv activities.ReviewInput
	if dc.FromPayload(ps[0], &rv) == nil {
		return rv.Role
	}
	return ""
}

// roundRole names an agent round for the rail and the usage table.
func roundRole(role activities.SessionRole) string {
	switch role {
	case activities.RoleDev:
		return "implement"
	case activities.RoleTest:
		return "test"
	}
	return "agent"
}

// detail walks one execution's full history — the same material `wings
// worker report` aggregates and `wings log` parses — into the page's
// typed view. The page addresses one execution exactly: the route's run
// id is authoritative for the describe, the input decode, and the history
// walk, so two executions sharing a workflow id stay distinct pages. Any
// single decode failure skips its piece; the page never fails whole over
// one malformed event.
func (s *uiServer) detail(workflowID, runID string) (uiRunDetail, error) {
	d := uiRunDetail{WorkflowID: workflowID, RunID: runID, Branch: "-"}
	c, err := s.temporal()
	if err != nil {
		return d, err
	}
	resp, err := c.DescribeWorkflowExecution(context.Background(), workflowID, runID)
	if err != nil {
		s.dropClient()
		return d, fmt.Errorf("describe %s: %w", workflowID, err)
	}
	info := resp.GetWorkflowExecutionInfo()
	d.Queue = info.GetTaskQueue()
	dc := converter.GetDefaultDataConverter()
	vis := decodeRunVisibility(info.GetSearchAttributes(), dc)
	d.Status = runDisplayStatus(c, info, vis)
	d.Badge = badgeClass(d.Status)
	// The paused face covers park and abort; the park reason is what
	// tells them apart, and it rides the probe runDisplayStatus may have
	// just made (memoized — a stamped park probes once here).
	if d.Status == "paused" {
		if _, reason := closedRunParkReason(c, d.WorkflowID, d.RunID); reason != "" {
			d.ParkCause = reason
		}
	}
	d.DependsOn = vis.DependsOn
	start := info.GetStartTime().AsTime()
	// Both faces render absolute unconditionally (clockOrDateRef with no
	// reference stamp) — the uiRunDetail contract ("Absolute times only",
	// byte-identical across polls). No in-run stamp anchors the recent
	// face without dropping the date: anchoring on the run's own
	// endpoints folds a short old run (last.Sub(start) under a day) to
	// time-of-day on both cells, its date unreadable; the wall anchor is
	// what flipped the face mid-poll. The date face is the contract's.
	d.Started = clockOrDateRef(start, time.Time{})
	// The run-duration endpoints: the close time for a closed run, else
	// the walk's last event time (the same face Last activity renders).
	// Derived at render — an unchanged history renders an unchanged span,
	// so the byte-identical-across-polls stance holds.
	var last time.Time
	if closed := info.GetCloseTime(); closed.IsValid() {
		last = closed.AsTime()
	} else {
		last = vis.LastAt
	}
	d.LastAt = clockOrDateRef(last, time.Time{})
	if !last.IsZero() {
		d.Duration = dur(last.Sub(start))
	}
	in := s.runInput(c, workflowID, runID)
	d.Issue, d.Repo, d.Flow = in.IssueID, in.RepoPath, in.Flow
	d.Branch = s.runBranch(c, info, in)
	d.TemporalURL = temporalUILink(s.cfg.Temporal.Host, workflowID)

	// One history pass builds the rail, the usage rows, and the latest
	// test and review panels. The cost cells price from the ledger fold
	// (roundLedgerCosts) — fetched once here, empty when no prices are
	// saved, which is itself the gate (dash-hardening Q3).
	type sched struct {
		name  string
		agent string
		role  activities.SessionRole
		actID string
	}
	scheduled := map[int64]sched{}
	at := map[int64]time.Time{}
	roundN := 0
	prices := s.currentPrices()
	ledger := s.ledgerEntries()
	var roundCosts map[string]float64
	if len(prices) > 0 {
		roundCosts = roundLedgerCosts(ledger, prices, ledgerTaskID(workflowID))
	}
	// The verdict-repair roster's models, collected on the walk below.
	var repairModels []string
	// The serving-entry column's fold: one ledger read prices the rounds
	// and names the key each rode (D18).
	roundAliases := roundLedgerAliases(ledger, ledgerTaskID(workflowID))

	// The average-round accumulation: every agentic round's wall span,
	// the same face the rail's per-round nodes render (suite nodes never
	// route through addRound), summed for the header's mean.
	var roundSpanSum time.Duration
	roundSpanN := 0
	addRound := func(role, agent, actID, outcome, badge string, span time.Duration, u uiUsage) {
		roundN++
		roundSpanSum += span
		roundSpanN++
		u.Round = roundN
		u.Role, u.Agent = role, agent
		u.Alias = roundAliases[actID]
		d.Nodes = append(d.Nodes, uiNode{Kind: "round", Role: role, Agent: agent, Outcome: outcome, Badge: badge, Duration: dur(span)})
		d.Usage = append(d.Usage, u)
	}

	iter := c.GetWorkflowHistory(context.Background(), workflowID, d.RunID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return d, fmt.Errorf("read history of %s: %w", workflowID, err)
		}
		switch {
		case ev.GetActivityTaskScheduledEventAttributes() != nil:
			a := ev.GetActivityTaskScheduledEventAttributes()
			scheduled[ev.GetEventId()] = sched{
				name:  a.GetActivityType().GetName(),
				agent: scheduledAgent(a.GetInput().GetPayloads(), dc),
				role:  schedRole(a.GetInput().GetPayloads(), dc),
				actID: a.GetActivityId(),
			}
			at[ev.GetEventId()] = ev.GetEventTime().AsTime()
		case ev.GetActivityTaskCompletedEventAttributes() != nil:
			a := ev.GetActivityTaskCompletedEventAttributes()
			sc := scheduled[a.GetScheduledEventId()]
			span := ev.GetEventTime().AsTime().Sub(at[a.GetScheduledEventId()])
			ps := a.GetResult().GetPayloads()
			switch sc.name {
			case "RunJailedAgentActivity", "RunJailedClaudeActivity":
				// The legacy spelling rides the case for histories recorded
				// before the activity's rename (agentActivityTypes note).
				u := uiUsage{NA: true}
				if len(ps) > 0 {
					var r activities.AgentRunResult
					if dc.FromPayload(ps[0], &r) == nil {
						u = usageRow(0, "", "", r.Usage)
						u.Cost = roundCostCell(roundCosts, sc.actID)
					}
				}
				addRound(roundRole(sc.role), sc.agent, sc.actID, "ok", "b-run", span, u)
			case "RunJailedReviewerActivity":
				u := uiUsage{NA: true}
				outcome, badge := "ok", "b-run"
				if len(ps) > 0 {
					var r activities.ReviewResult
					if dc.FromPayload(ps[0], &r) == nil {
						u = usageRow(0, "", "", r.Usage)
						u.Cost = roundCostCell(roundCosts, sc.actID)
						outcome, badge = reviewVerdict(r)
						// The changes-requested loop count (Q3): genuine
						// requests only — reviewVerdict maps NoVerdict and
						// its repair-layer annotation to their own faces,
						// so they contribute zero here; zero is the
						// first-pass approval.
						if outcome == "CHANGES_REQUESTED" {
							d.ChangesRequested++
						}
						// The verdict-repair roster entry: the model the
						// repair layer's classify call dialed, recorded on
						// the round that called it (ReviewResult.
						// RepairModel) — first-use order on this
						// chronological walk. Empty on every round the
						// repair never touched, so a run whose repair never
						// fired shows no verdict-repair entry.
						if r.RepairModel != "" && !slices.Contains(repairModels, r.RepairModel) {
							repairModels = append(repairModels, r.RepairModel)
						}
						d.ReviewFound = true
						d.ReviewVd, d.ReviewBadge = outcome, badge
						d.ReviewBody = r.Comments
					}
				}
				addRound("review", sc.agent, sc.actID, outcome, badge, span, u)
			case "RunTestSuiteActivity", "RunNativeTestsActivity":
				tn := uiNode{Kind: "test", Role: "suite", Outcome: "failed", Badge: "b-fail", Duration: dur(span)}
				if len(ps) > 0 {
					var r activities.TestResult
					if dc.FromPayload(ps[0], &r) == nil {
						if r.Passed {
							tn.Outcome, tn.Badge = "pass", "b-run"
						} else {
							tn.Outcome, tn.Badge = "fail", "b-fail"
						}
						d.TestFound = true
						d.TestPassed = r.Passed
						d.TestCommand = r.Command
						d.TestExcerpt = tailStr(r.Logs, uiTestExcerptMax)
					}
				}
				d.Nodes = append(d.Nodes, tn)
			case "CountDeliverableFilesActivity":
				// The completion-time file stamp (Q1): the latest decoded
				// result wins on this chronological walk. A result recorded
				// before the stamp existed never reaches this case, so its
				// history renders the dash (FilesFound stays false).
				if len(ps) > 0 {
					var fc activities.DeliverableFileCounts
					if dc.FromPayload(ps[0], &fc) == nil {
						d.FilesCreated, d.FilesChanged = fc.Created, fc.Changed
						d.FilesFound = true
					}
				}
			}
		case ev.GetActivityTaskFailedEventAttributes() != nil:
			a := ev.GetActivityTaskFailedEventAttributes()
			// The failure message is the cause the failed badge drops;
			// the walk is chronological, so the last failure is the
			// proximate one.
			d.FailCause = a.GetFailure().GetMessage()
			sc := scheduled[a.GetScheduledEventId()]
			span := ev.GetEventTime().AsTime().Sub(at[a.GetScheduledEventId()])
			switch sc.name {
			case "RunJailedAgentActivity", "RunJailedClaudeActivity":
				addRound(roundRole(sc.role), sc.agent, sc.actID, "failed", "b-fail", span, uiUsage{NA: true})
			case "RunJailedReviewerActivity":
				addRound("review", sc.agent, sc.actID, "failed", "b-fail", span, uiUsage{NA: true})
			case "RunTestSuiteActivity", "RunNativeTestsActivity":
				d.Nodes = append(d.Nodes, uiNode{Kind: "test", Role: "suite", Outcome: "failed", Badge: "b-fail", Duration: dur(span)})
			}
		case ev.GetWorkflowExecutionCanceledEventAttributes() != nil:
			// The canceled stop's reason rides the close as the
			// cancellation details (stopCanceled's CanceledError); a
			// wipe's cancel close carries none, so the line stays off
			// for it.
			if ps := ev.GetWorkflowExecutionCanceledEventAttributes().GetDetails(); len(ps.GetPayloads()) > 0 {
				var reason string
				if dc.FromPayloads(ps, &reason) == nil && reason != "" {
					d.StopCause = reason
				}
			}
		}
	}
	// The usage totals (Q2): the sums over the decoded per-round rows —
	// Cached sums the cache-read side only. NA rows are zero-valued, so
	// they contribute zero to every sum, never n/a.
	for _, u := range d.Usage {
		d.TotalIn += u.In
		d.TotalOut += u.Out
		d.TotalCached += u.Cached
	}
	// The header's average round duration (Q4): the mean wall span over
	// the run's agentic rounds — the same per-round face the rail
	// renders. A history with no rounds renders the dash.
	if roundSpanN > 0 {
		d.AvgRound = dur(roundSpanSum / time.Duration(roundSpanN))
	}
	// The rounds table's total prices from the same ledger fold the
	// section below renders — the dash until prices exist, never the
	// CLI-reported sum (dash-hardening Q3). One fold feeds both faces:
	// the derived cost section and the override card read the same
	// per-model rows, so this 5s-polled page folds the run's ledger
	// once per render, not once per face. The fold's override-read error
	// is this page's error face — a dead override store must not read
	// as a derived-figure face.
	fold, err := s.runCostFold(workflowID)
	if err != nil {
		return d, err
	}
	d.LedgerCost, d.LedgerTotal = ledgerCostView(fold)
	d.TotalCost = d.LedgerTotal
	// The override card's layout: every model the run's ledger knows,
	// priced or not — the hand-edit reaches a model with no saved prices
	// too, so the card renders beyond the derived cost section's rows.
	d.OverrideRows = fold
	d.LogTail = taskLogTail(workflowID)
	// The grade card, last: the stamp walk reaches into the derived grade
	// run's histories, so it stays off the main loop's error path — a
	// lookup that fails for any reason degrades to no card (the ungraded
	// face), never a failed page.
	d.GradeCard = s.gradeCardFor(c, dc, &d, ledger, repairModels, start)
	return d, nil
}

// gradeCardFor resolves the run's grade stamp and renders its card face:
// nil — no card — when the derived grade run carries none this session
// can claim. The grade run's id derives the generic flow-scoped way
// ("<queue>-grade-<target-id>", runstart.Start's derivation with
// WorkflowName "grade" and the target id verbatim as IssueID); the walk
// reads its executions (first page, the listWorkflowRuns scope), keeps
// the ones that started after this session's own execution — a re-run
// session must not inherit a previous session's grade — and takes the
// newest stamp among them. Every failure degrades to nil: the card is
// additive to a page that already renders without it.
func (s *uiServer) gradeCardFor(c client.Client, dc converter.DataConverter, d *uiRunDetail, ledger []metricsrelay.Entry, repairModels []string, runStart time.Time) *uiGradeCard {
	if d.Queue == "" || d.WorkflowID == "" {
		return nil
	}
	gradeID := d.Queue + "-grade-" + d.WorkflowID
	if strings.ContainsAny(gradeID, "'\\") {
		// Unreachable through the id gate, but a malformed filter is a
		// server error here, not a user input — degrade to no card.
		return nil
	}
	resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		PageSize:  100,
		Query:     fmt.Sprintf("WorkflowId = '%s'", gradeID),
	})
	if err != nil {
		return nil
	}
	type execStart struct {
		id    string
		start time.Time
	}
	var runs []execStart
	for _, e := range resp.GetExecutions() {
		st := e.GetStartTime().AsTime()
		if !st.After(runStart) {
			continue
		}
		runs = append(runs, execStart{e.GetExecution().GetRunId(), st})
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].start.Before(runs[j].start) })
	var stamp activities.GradeStamp
	found := false
	var stampRunID string
	for _, r := range runs {
		var ex activities.GradeStamp
		if !decodeGradeStamp(c, dc, gradeID, r.id, &ex) {
			continue
		}
		// Oldest-to-newest execution order: the newest stamp wins.
		stamp, found, stampRunID = ex, true, r.id
	}
	if !found {
		return nil
	}
	card := &uiGradeCard{
		Sum:            gradeFigure(stamp.Sum),
		JudgeOne:       gradeFigure(stamp.JudgeOne),
		JudgeTwo:       gradeFigure(stamp.JudgeTwo),
		JudgeOneReport: strings.TrimSpace(stamp.JudgeOneReport),
		JudgeTwoReport: strings.TrimSpace(stamp.JudgeTwoReport),
		GradeRunID:     gradeID,
		GradeRunRunID:  stampRunID,
		Roster:         gradeRoster(ledger, ledgerTaskID(d.WorkflowID), d.Flow, repairModels),
	}
	return card
}

// decodeGradeStamp walks one grade execution's history for the stamp
// activity's result — the latest one wins on the chronological pass.
// False when the walk fails or finds no stamp (an execution that died
// before stamping).
func decodeGradeStamp(c client.Client, dc converter.DataConverter, gradeID, runID string, out *activities.GradeStamp) bool {
	scheduled := map[int64]string{}
	found := false
	iter := c.GetWorkflowHistory(context.Background(), gradeID, runID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return found
		}
		if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
			scheduled[ev.GetEventId()] = a.GetActivityType().GetName()
			continue
		}
		if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
			if scheduled[a.GetScheduledEventId()] != "StampGradeActivity" {
				continue
			}
			ps := a.GetResult().GetPayloads()
			if len(ps) == 0 {
				continue
			}
			var st activities.GradeStamp
			if dc.FromPayload(ps[0], &st) == nil && st.Sum != 0 {
				*out, found = st, true
			}
		}
	}
	return found
}

// gradeFigure renders a grade number without a trailing ".0" — "10",
// "7.5", "4" — the card's and the report's shared face.
func gradeFigure(sum float64) string {
	if sum == float64(int(sum)) {
		return strconv.Itoa(int(sum))
	}
	return strconv.FormatFloat(sum, 'f', 1, 64)
}

// gradeRoster folds the run's ledger entries into the card's compact
// per-role models line: the actually-used roster (the models ruling —
// observed Role/Model pairs, never configured stage_models), models
// deduplicated in first-use order over the At-ascending entries, roles in
// a fixed label order. The dev-review, test-review, and final-review
// chains collapse into one reviewer row — the card is a compact line, and
// the collapse mirrors the chains' shared reviewer seat. A tiny run's
// parse rounds claim dev attribution in the ledger (the tiny parse round
// runs RoleDev), so its dev row is labeled dev + parse — the honest fold,
// not a configured-model guess. Verdict-repair rides the RepairModel the
// walk decoded off review rounds (the repair writes no ledger entry), so
// its entry appears only when the repair actually ran.
func gradeRoster(entries []metricsrelay.Entry, taskID, flow string, repairModels []string) []uiRosterRow {
	rows := map[string][]string{}
	for _, e := range entries {
		if e.Task != taskID || e.Model == "" {
			continue
		}
		key := gradeRoleKey(e.Role)
		if !slices.Contains(rows[key], e.Model) {
			rows[key] = append(rows[key], e.Model)
		}
	}
	var out []uiRosterRow
	for _, key := range []string{"dev", "reviewer", "planner", "test", "triage"} {
		models := rows[key]
		if len(models) == 0 {
			continue
		}
		out = append(out, uiRosterRow{Label: gradeRoleLabel(key, flow), Models: strings.Join(models, " → ")})
	}
	if len(repairModels) > 0 {
		out = append(out, uiRosterRow{Label: "verdict-repair", Models: strings.Join(repairModels, " → ")})
	}
	return out
}

// gradeRoleKey maps a ledger Role value to its roster key: the review
// chains collapse into one reviewer key, everything else keeps its name.
func gradeRoleKey(role string) string {
	if strings.HasSuffix(role, "-review") {
		return "reviewer"
	}
	return role
}

// gradeRoleLabel names a roster key for the card.
func gradeRoleLabel(key, flow string) string {
	if key == "dev" && flow == "tiny" {
		// The tiny flow's parse rounds claim dev attribution, so the
		// row's models served both seats.
		return "dev + parse"
	}
	return key
}

// taskLogTail reads the run's captured task log for the detail view — the
// material `wings log` prints, bounded to its tail so a long session
// cannot bloat every poll's payload, with the same freshness line the CLI
// appends. A missing or unreadable log degrades to a note: the detail page
// never fails on it.
func taskLogTail(workflowID string) string {
	const uiLogTailBytes = 8192
	path, err := activities.TaskLogPath(workflowID)
	if err != nil {
		return fmt.Sprintf("(no task log: %v)", err)
	}
	// Seek-window read, not ReadFile: the detail body polls every few
	// seconds, so the read is O(window), never O(file) — a tens-of-MB
	// session log made every poll an O(file) read plus two O(file)
	// string conversions for material only the last 8 KiB of which
	// renders (ui-tasklogtail-whole-file-read-per-poll in
	// backlog/bugs/bug-index.md). Only the final round's headers bear on
	// the freshness state, and the window holds them.
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "(no task log yet — the run has not started any rounds)"
		}
		return fmt.Sprintf("(task log unreadable: %v)", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Sprintf("(task log unreadable: %v)", err)
	}
	start := max(0, info.Size()-uiLogTailBytes)
	buf := make([]byte, info.Size()-start)
	n, err := f.ReadAt(buf, start)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Sprintf("(task log unreadable: %v)", err)
	}
	// n < len(buf) (with io.EOF) means the file shrank between the Stat
	// and the read; rendering the zero tail would print NUL padding.
	tail := string(buf[:n])
	// the byte window can split a rune; continuation bytes say so
	for len(tail) > 0 && tail[0]&0xC0 == 0x80 {
		tail = tail[1:]
	}
	return tail + logTail(workflowID, plainTailState(tail))
}

// runBranch resolves the run's branch line for the detail header: the
// preserved branch for an approved close, the aborted branch for any
// other close, the in-flight feat/ glob for a live run. Anything
// unresolvable renders as "-" — a degraded label, never a guess.
func (s *uiServer) runBranch(c client.Client, info *workflow.WorkflowExecutionInfo, in workflows.PipelineInput) string {
	scope := workflows.FlowScope(in.Flow)
	aborted, err := activities.AbortedBranchNameFor(in.IssueID, scope)
	if err != nil {
		return "-"
	}
	if closed := info.GetCloseTime(); closed.IsValid() {
		if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			return aborted
		}
		pctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var out string
		if err := c.GetWorkflow(pctx, info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId()).Get(pctx, &out); err != nil {
			return aborted
		}
		if workflows.IsParkedResult(out) {
			return aborted
		}
		return out
	}
	if in.RepoPath == "" {
		return "-"
	}
	pattern := "feat/" + scope + "issue-" + in.IssueID + "-*"
	cmd := exec.Command("git", "-C", in.RepoPath, "branch", "--list", pattern)
	cmd.Env = runstart.EnvWithoutGitRepoOverrides(os.Environ())
	out, err := cmd.Output()
	if err != nil {
		return "-"
	}
	b := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(string(out)), "* "))
	if b == "" {
		return "-"
	}
	return strings.Fields(b)[0]
}

// pageRun renders the run-detail page shell.
func (s *uiServer) pageRun(w http.ResponseWriter, req *http.Request) {
	s.runBody(w, req, "page_run")
}

// fragRun is the detail page's polled body.
func (s *uiServer) fragRun(w http.ResponseWriter, req *http.Request) {
	if acceptsJSON(req) {
		s.fragRunJSON(w, req)
		return
	}
	s.runBody(w, req, "frag_run")
}

// uiCot is the run detail's last-CoT box payload — the addressed
// execution's last CoT, content or empty, framed with the task-log
// section grammar (D8): Head is the material's own cotHeader line (the
// run's round ordinal, the role and agent off the round state and its
// ownership claim, the run prefix, the claim's start stamp) and Tail the
// matching last-update line; both empty when the log holds no round of
// this run — a frame would stamp nothing, and the box stays bare. The
// open box's refresh rides the run detail region's cot tab (the foot
// script's JSON poll, held while the details is closed): its payload is
// the single body text field the ruling pins, so a live poll slots into
// the pre and the Head/Tail frame lines stay as the server rendered them
// — a reload or a structural refresh of the run region re-renders them.
// ID and Run name the addressed execution on the fragment's arm.
type uiCot struct {
	Err  string
	Head string
	Tail string
	Body string
	ID   string
	Run  string
}

// fragCot serves the detail page's CoT box with the addressed execution's
// last-CoT face — the shared state machine liveCotSectionWith renders,
// content or empty. The in-process relay root (the loopback listener this
// process owns) feeds the capture legs; a Temporal dial that fails leaves
// the client nil and the history fallback leg skips — the capture and
// transcript legs still serve the face. The frame material is the same
// round state the CLI claim legs read: roundStateFor names the log's
// newest round of this run, RoundAttributionFor pins its agent, role, and
// start (the log's newest round-start stamp standing in for a claim that
// is lost or predates the field).
func (s *uiServer) fragCot(w http.ResponseWriter, req *http.Request) {
	if acceptsJSON(req) {
		s.fragCotJSON(w, req)
		return
	}
	id := req.PathValue("id")
	run := req.PathValue("run")
	if strings.ContainsAny(id, "'\\") {
		s.render(w, http.StatusOK, "frag_cot", uiCot{Err: "workflow id carries characters the CoT walk cannot query"})
		return
	}
	var c client.Client
	if cc, err := s.temporal(); err == nil {
		c = cc
	}
	src := fmt.Sprintf("http://127.0.0.1:%d", s.cfg.Metrics.RelayPort)
	out := uiCot{
		ID:   id,
		Run:  run,
		Body: liveCotSectionWith(c, id, run, src),
	}
	if path, err := activities.TaskLogPath(id); err == nil {
		if data, rerr := os.ReadFile(path); rerr == nil {
			log := string(data)
			if name, stage, worktree, _, found := roundStateFor(log, run); found {
				agent, role, at := name, stage, lastRoundStart(log)
				if claim, claimed := activities.RoundAttributionFor(worktree, run, name, stage); claimed {
					if claim.Agent != "" {
						agent = claim.Agent
					}
					if claim.Role != "" {
						role = claim.Role
					}
					if !claim.Started.IsZero() {
						at = claim.Started
					}
				}
				if role == "" {
					role = "none" // the attribution key's empty-role naming
				}
				out.Head = cotHeader(roundOrdinal(log, run), role, agent, run, at)
				out.Tail = fmt.Sprintf("=== last update @ %s ===", time.Now().Format("2006-01-02 15:04:05 MST"))
			}
		}
	}
	s.render(w, http.StatusOK, "frag_cot", out)
}

func (s *uiServer) runBody(w http.ResponseWriter, req *http.Request, tpl string) {
	d, err := s.detail(req.PathValue("id"), req.PathValue("run"))
	if err != nil {
		// The polled error face joins the fragment cache under the poll's
		// URI — identical errors dedupe harmlessly (the DOM already holds
		// the card), and a recovery whose bytes differ from the cached
		// error re-sends 200. An uncached error render would leave the
		// cache holding the stale healthy bytes, so the recovery poll
		// would dedupe into a 204 and pin the error card in the DOM. The
		// page shell stays on render: a 204 on a navigation renders
		// nothing.
		if tpl == "frag_run" {
			s.renderFrag(w, req, "frag_error", err.Error())
			return
		}
		// The page shell answers with the full document — head, header,
		// nav, script — never the bare fragment. A fragment as the whole
		// page is what a deep-link refresh landed on when the detail could
		// not resolve (the Temporal dial is lazy, so the window includes
		// every daemon restart and blip): a nav-less error card that read
		// as the view being lost. Inside the shell the error is one card
		// among live navigation, and a refresh retries the content.
		s.render(w, http.StatusOK, "page_error", struct {
			Chrome uiChrome
			Err    string
		}{uiChromeFor("runs", "wings — error"), err.Error()})
		return
	}
	// frag_run reads the bare detail — here and where page_run includes it
	// with .D — so it must never be handed the wrapper; only the page
	// shell takes the chrome.
	if tpl == "frag_run" {
		s.renderFrag(w, req, tpl, d)
		return
	}
	s.render(w, http.StatusOK, tpl, struct {
		Chrome uiChrome
		D      uiRunDetail
	}{uiChromeFor("runs", "wings — "+d.WorkflowID), d})
}

// uiQueueSessions is one queue's live session gauges — the counts the
// operator reads as "how much is this queue doing right now".
type uiQueueSessions struct {
	Queue   string
	Running int
	Waiting int
	Total   int
}

// uiMetricsView is the metrics tab's data: the headline counters, the
// per-queue live session counts, the walk-error face, and — when a pool is
// wired — the managed-keys fold with its parallel Seats section (D10/D20).
// One build shared by the page shell and its polled body, so the two can
// never disagree.
type uiMetricsView struct {
	Relay    relayTotals
	Sessions []uiQueueSessions
	WalkErr  string
	Managed  *uiManagedFold
}

// metricsView walks the host once and folds that walk into the view.
func (s *uiServer) metricsView(tf string) uiMetricsView {
	snap := s.snapshot()
	entries := s.ledgerEntries()
	// Derive the render clock from the data (the newest entry's stamp) —
	// the same rule the Models face's JSON folds by — so two fetches with
	// identical inputs fold identical window labels and last-hour counts;
	// a live clock folds per-request and drifts across a second boundary.
	now := snap.Generated
	if len(entries) > 0 {
		now = entries[len(entries)-1].At
	}
	sessions := make([]uiQueueSessions, 0, len(snap.Queues))
	for _, q := range snap.Queues {
		qs := uiQueueSessions{Queue: q}
		for _, r := range snap.Rows {
			if r.Queue != q {
				continue
			}
			qs.Total++
			switch r.Status {
			case "running":
				qs.Running++
			case "waiting", "pending":
				qs.Waiting++
			}
		}
		sessions = append(sessions, qs)
	}
	return uiMetricsView{
		Relay:    foldRelayTotalsTF(entries, now, tf),
		Sessions: sessions,
		WalkErr:  snap.WalkErr,
		Managed:  s.managedFoldTF(tf),
	}
}

// metricsViewTF is the timeframe-aware face of metricsView, used by the
// JSON endpoint. "" means the whole ledger window.
func (s *uiServer) metricsViewTF(tf string) uiMetricsView {
	return s.metricsView(tf)
}

// pageMetrics renders the metrics view: the daemon's own aggregates —
// the relay ledger's counters and the live session counts — plus the
// pointer to the eyes dashboard at /full-metrics, where the
// same ledger's charts serve. The counters come from the same folds the
// Models tab reads (foldRelayTotals), so the two views can never
// disagree.
func (s *uiServer) pageMetrics(w http.ResponseWriter, req *http.Request) {
	s.render(w, http.StatusOK, "page_metrics", struct {
		Chrome uiChrome
		M      uiMetricsView
	}{uiChromeFor("metrics", "wings — metrics"), s.metricsView(jsonTimeframe(req))})
}

// fragMetrics is the metrics view's polled region: everything below the
// heading, re-rendered from the same walk the page shell used — the
// models/metrics screens' tick keeps the visible counters current (the
// Models tab's fragment lives beside its page in ui_metrics.go).
func (s *uiServer) fragMetrics(w http.ResponseWriter, req *http.Request) {
	if acceptsJSON(req) {
		s.fragMetricsJSON(w, req)
		return
	}
	s.renderFrag(w, req, "frag_metrics", s.metricsView(jsonTimeframe(req)))
}

// uiWorkerOption is one New-Task worker choice.
type uiWorkerOption struct {
	Name      string
	State     string
	Selected  bool
	Available bool // a config record exists to submit through
}

// uiAgentSelect is the agent dropdown (and its degraded face when the
// target worker has no loadable config).
type uiAgentSelect struct {
	Options  []string
	Selected string
	Note     string
}

// uiFormData backs the New-Task page and the preserved-state error panel.
type uiFormData struct {
	Workers  []uiWorkerOption
	Flows    []string
	Worker   string
	Workflow string
	Repo     string
	Issue    string
	Mode     string
	Prompt   string
	File     string
	Agent    string
	Prefix   string
}

func (s *uiServer) workerOptions(selected string) []uiWorkerOption {
	rows := collectWorkerRows()
	opts := make([]uiWorkerOption, 0, len(rows))
	for _, r := range rows {
		state := "idle"
		if r.Running {
			state = "active"
		}
		opts = append(opts, uiWorkerOption{
			Name:      r.Name,
			State:     state,
			Selected:  r.Name == selected,
			Available: recordedConfigPath(r.Name) != "",
		})
	}
	return opts
}

// formFlows lists the registry's names for the workflow dropdown — the
// same map the CLI's -w validates against, never a hardcoded list. The
// grade flow is excluded: it is not a task a form submits (its input
// names a run to judge, not a task to do), so its selection surface is
// the dedicated `wings grade <workflow-id>` subcommand alone.
func formFlows() []string {
	names := make([]string, 0, len(runstart.Registry))
	for name := range runstart.Registry {
		if name == runstart.GradeWorkflowName {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (s *uiServer) pageNew(w http.ResponseWriter, req *http.Request) {
	sel := req.URL.Query().Get("worker")
	data := struct {
		Chrome uiChrome
		Form   uiFormData
		Agents uiAgentSelect
	}{
		Chrome: uiChromeFor("new", "wings — new task"),
		Form: uiFormData{
			Workers: s.workerOptions(sel),
			Flows:   formFlows(),
			Worker:  sel,
			// Workflow stays empty: the dropdown's "default" option is
			// selected, and submitNew resolves it against the target
			// worker's config (the tiny reroute included).
		},
		Agents: s.agentSelect(sel),
	}
	s.render(w, http.StatusOK, "page_new", data)
}

// agentSelect derives the agent dropdown from the target worker's resolved
// config (Q5): the options are the agents the config loader admits, the
// default is that config's agent — never a hardcoded list.
func (s *uiServer) agentSelect(worker string) uiAgentSelect {
	conf := recordedConfigPath(worker)
	if conf == "" {
		return uiAgentSelect{Note: "pick a worker with a config record — start it once with `wings worker start`"}
	}
	cfg, err := config.Load(conf)
	if err != nil {
		return uiAgentSelect{Note: "worker config did not load: " + err.Error()}
	}
	return uiAgentSelect{Options: config.Agents(), Selected: cfg.Agent}
}

// fragAgents is the agent dropdown htmx re-derives when the queue changes.
func (s *uiServer) fragAgents(w http.ResponseWriter, req *http.Request) {
	s.render(w, http.StatusOK, "frag_agents", s.agentSelect(req.URL.Query().Get("worker")))
}

// uiSubmitResult is the POST response panel: the confirmation (with the
// follow-up actions gemini's sample contributed) or the typed error.
type uiSubmitResult struct {
	OK       bool
	Workflow string
	RunID    string
	Queue    string
	Warning  string
	Error    string
}

// submitNew runs the form through runstart — the same gates `wings
// run` fires, minus the interactive preflights a form has no terminal for
// (a dirty repo is refused by Start's gate, not asked about), including
// the config's tiny default-flow reroute: an empty workflow selection is
// the dropdown's "default" option, resolved the way main.go resolves an
// unset -w. Errors land in the panel typed and red; the form's fields are
// untouched because only the panel swaps.
func (s *uiServer) submitNew(w http.ResponseWriter, req *http.Request) {
	if err := req.ParseForm(); err != nil {
		s.render(w, http.StatusOK, "frag_new_result", uiSubmitResult{Error: "read form: " + err.Error()})
		return
	}
	f := uiFormData{
		Worker:   strings.TrimSpace(req.FormValue("worker")),
		Workflow: strings.TrimSpace(req.FormValue("workflow")),
		Repo:     strings.TrimSpace(req.FormValue("repo")),
		Issue:    strings.TrimSpace(req.FormValue("issue")),
		Mode:     req.FormValue("mode"),
		Prompt:   req.FormValue("prompt"),
		File:     strings.TrimSpace(req.FormValue("file")),
		Agent:    strings.TrimSpace(req.FormValue("agent")),
		Prefix:   strings.TrimSpace(req.FormValue("prefix")),
	}
	if f.Mode != "file" {
		f.Mode = "text"
	}
	fail := func(msg string) {
		s.render(w, http.StatusOK, "frag_new_result", uiSubmitResult{Error: msg})
	}

	// The target worker's recorded config is the submission's config: its
	// queue and Temporal host are where the run lands (Q5's "resolved
	// config"), and its agent default is what an empty agent would mean.
	if f.Worker == "" {
		fail("choose a worker to submit to.")
		return
	}
	conf := recordedConfigPath(f.Worker)
	if conf == "" {
		fail("worker " + f.Worker + " has no config record — start it once with `wings worker start`, then submit.")
		return
	}
	cfg, err := config.Load(conf)
	if err != nil {
		fail("worker " + f.Worker + "'s config did not load: " + err.Error())
		return
	}
	if f.Repo == "" {
		fail("repo path is required.")
		return
	}
	if f.Issue == "" {
		fail("issue id is required.")
		return
	}
	prompt := ""
	switch f.Mode {
	case "file":
		if f.File == "" {
			fail("file path is required when the mode is File Path.")
			return
		}
		data, err := os.ReadFile(expandHome(f.File))
		if err != nil {
			fail("read task file: " + err.Error())
			return
		}
		prompt = string(data)
	default:
		if strings.TrimSpace(f.Prompt) == "" {
			fail("provide the task instructions (direct text or a file path).")
			return
		}
		prompt = f.Prompt
	}
	if f.Agent != "" {
		if err := config.ValidateAgent(f.Agent); err != nil {
			fail(err.Error())
			return
		}
	}
	// The flow: an empty selection is the dropdown's "default", resolved
	// exactly as main.go resolves an unset -w — the registry's default
	// flow, rerouted to tiny when this config enables it. One gate, shared
	// with the CLI, so the form cannot drift from the CLI's default-flow
	// choice.
	workflow := f.Workflow
	if workflow == "" {
		workflow = defaultWorkflowName
		if cfg.Tiny.Enabled {
			workflow = "tiny"
		}
	}
	// The tiny flow's input gate — shrink and cap before any side effect,
	// exactly as the run path applies it.
	if workflow == "tiny" {
		if prompt, err = tinyInputGate(prompt, cfg); err != nil {
			fail(err.Error())
			return
		}
	}
	var warn bytes.Buffer
	run, err := runstart.Start(cfg, runstart.Request{
		WorkflowName: workflow,
		RepoPath:     expandHome(f.Repo),
		IssueID:      f.Issue,
		Prompt:       prompt,
		BranchPrefix: resolveBranchPrefix(f.Prefix, cfg.BranchPrefix),
		Agent:        f.Agent,
		Warn:         &warn,
	})
	if err != nil {
		fail(err.Error())
		return
	}
	res := uiSubmitResult{
		OK:       true,
		Workflow: run.WorkflowID,
		RunID:    run.RunID,
		Queue:    cfg.Temporal.TaskQueue,
		Warning:  strings.TrimSpace(warn.String()),
	}
	s.render(w, http.StatusOK, "frag_new_result", res)
}

// expandHome resolves a leading ~ for the two paths a form submit takes
// from the browser verbatim (the shell does this for the CLI).
func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, strings.TrimPrefix(strings.TrimPrefix(p, "~"), "/"))
		}
	}
	return p
}
