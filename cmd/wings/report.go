// Report aggregates the raw per-round provider metrics captured in
// workflow history (activities.Usage) into per-session, per-day,
// per-worker, and total slices, lists this host's workers with their live
// slot occupancy, and gives every live run on the queue a health verdict —
// running, provider-starved, waiting, or the stale wedge shape. Scoping
// (Q7): the invoking config's worker — its task queue — alone; there is no
// -q/--all. It reads history through the same multi-execution walk the
// task-log -cot view makes (see listWorkflowRuns); aggregation happens at
// report time, keeping history lossless.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	enums "go.temporal.io/api/enums/v1"
	workflowv1 "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/daedalus-garage/wings/internal/activities"
	"github.com/daedalus-garage/wings/internal/config"
	"github.com/daedalus-garage/wings/internal/runstart"
	"github.com/daedalus-garage/wings/internal/workflows"
)

// reportScope holds the parsed `wings worker report` flags.
type reportScope struct {
	jsonOut bool
}

// parseReportArgs parses report's own flags from the positional arguments
// after the subcommand. --table is the default output and accepted only for
// explicitness.
func parseReportArgs(args []string) (reportScope, error) {
	var sc reportScope
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--json":
			sc.jsonOut = true
		case a == "--table":
		default:
			return sc, fmt.Errorf("unknown report flag %q (--json, --table)", a)
		}
	}
	return sc, nil
}

// runReport gathers and prints the usage report for the invoking config's
// worker — its task queue alone (Q7: single-worker scope, no -q/--all).
func runReport(configPath string, args []string) error {
	scope, err := parseReportArgs(args)
	if err != nil {
		return err
	}
	path, err := resolveConfigPath(configPath)
	if err != nil {
		return err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	queues := []string{cfg.Temporal.TaskQueue}

	c, err := newClient(cfg)
	if err != nil {
		return err
	}
	defer c.Close()

	rep := &usageReport{
		Generated:   time.Now(),
		Queues:      queues,
		Sessions:    make(map[string]usageTotals),
		Days:        make(map[string]usageTotals),
		ByWorker:    make(map[string]usageTotals),
		StageModels: stageModelsOf(cfg),
	}
	rep.Workers = collectWorkerRows()
	for _, q := range queues {
		if err := aggregateQueueUsage(c, q, rep); err != nil {
			return err
		}
	}
	if scope.jsonOut {
		data, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(data))
		return nil
	}
	printReportTable(rep)
	return nil
}

// usageTotals sums raw per-round Usage figures. Only the sums are computed
// here — the raw figures stay in history (see activities.Usage).
type usageTotals struct {
	Rounds           int           `json:"rounds"`
	CostUSD          float64       `json:"cost_usd"`
	InputTokens      int64         `json:"input_tokens"`
	OutputTokens     int64         `json:"output_tokens"`
	CacheReadTokens  int64         `json:"cache_read_tokens"`
	CacheWriteTokens int64         `json:"cache_write_tokens"`
	Duration         time.Duration `json:"duration_ns"`
}

func (t *usageTotals) add(u activities.Usage) {
	t.Rounds++
	t.CostUSD += u.CostUSD
	t.InputTokens += u.InputTokens
	t.OutputTokens += u.OutputTokens
	t.CacheReadTokens += u.CacheReadTokens
	t.CacheWriteTokens += u.CacheWriteTokens
	t.Duration += u.Duration
}

// workerRow is one line of the report's host worker roster, from the
// daemon-dir pid and status files.
type workerRow struct {
	Name          string `json:"name"`
	Running       bool   `json:"running"`
	PID           int    `json:"pid,omitempty"`
	TaskQueue     string `json:"task_queue,omitempty"`
	SlotsBusy     int    `json:"slots_busy"`
	SlotsTotal    int    `json:"slots_total"`
	RoundsWaiting int    `json:"rounds_waiting"`
	// StatusAge describes the status file's freshness ("2s ago", "stale",
	// or "" when the worker published none).
	StatusAge string `json:"status_age,omitempty"`
	// statusAt is the fresh status file's own stamp, kept beside the
	// rendered age so the dash can derive the age from its data-derived
	// clock (payload determinism) instead of the wall clock this string
	// folds against for the report table.
	statusAt time.Time
}

// usageReport is the whole report — the JSON document and the source of
// the table sections.
type usageReport struct {
	Generated time.Time              `json:"generated"`
	Queues    []string               `json:"queues"`
	Workers   []workerRow            `json:"workers"`
	Runs      []runRow               `json:"runs,omitempty"`
	Sessions  map[string]usageTotals `json:"sessions"`
	Days      map[string]usageTotals `json:"days"`
	ByWorker  map[string]usageTotals `json:"by_worker"`
	Total     usageTotals            `json:"total"`
	// StageModels names each flow stage's configured model — the
	// planner/coder split the tiny role staging makes load-bearing, shown
	// so an operator can tell at a glance which model each stage dials
	// and when the planner stage is collapsed onto the coding model
	// (tiny.planner unset). "(serving provider)" names the fallback: the
	// stage carries no model of its own and dials the serving section.
	StageModels map[string]string `json:"stage_models,omitempty"`
	// Grades is the grade section (nil — absent from the JSON and the
	// table — when no grade run was seen on the queue): per-run grades
	// with their per-task and per-repo averages and the half-step
	// distribution. Figures only — the models roster is the grade card's
	// face alone (Q16).
	Grades *gradeSummary `json:"grades,omitempty"`
}

// statusStaleAfter is how long after a publish a status file is trusted:
// three missed intervals mean the worker stopped writing it (crashed or
// killed) and the file describes nothing live.
const statusStaleAfter = 3 * statusPublishInterval

// runStaleAfter is how long a live run may go without a completed round
// before the RUNS section calls it stale: twice the default agent-round
// ceiling, so even a round at the default maximum has completed by then
// and "running" past it is the wedge shape. ponytail: the run's own
// configured ceilings are not consulted (a per-run history read is not
// report work), so a deployment with raised timeouts can show a healthy
// slow run as stale.
const runStaleAfter = 2 * config.DefaultAgentRunTimeout

// runRow is one live run's health line in the report's RUNS section. The
// state verdict is what makes a provider-starved run (the quota
// heartbeat's hourly crawl under a rate-limited API) distinguishable from
// a merely running one and from a wedged one — the distinction a stale
// heartbeat used to hide. Starved arrives as the workflow's own
// WingsStatus stamp (workflows.StatusStarved); a stale-or-older worker
// leaves the heartbeat stamped "waiting", which renders as the (less
// specific) slot-backoff line.
type runRow struct {
	WorkflowID string `json:"workflow_id"`
	// State is the health verdict: "provider-starved (quota heartbeat)",
	// "waiting (slot backoff)", "pending (dependency gate)", "running",
	// the stale wedge shape, or the run's raw status for anything the
	// verdicts above don't cover.
	State string `json:"state"`
	// LastRound is the run's last completed-round stamp
	// (LastActivityAt), RFC3339, "unknown" for runs predating the
	// attribute.
	LastRound string `json:"last_round,omitempty"`
}

// runRowFor derives one run's health row from a listed execution and the
// same visibility decode the runs table makes. ok is false for closed
// runs — the RUNS section is live health only; closed outcomes already
// have `wings list`.
func runRowFor(info *workflowv1.WorkflowExecutionInfo, now time.Time) (row runRow, ok bool) {
	if info.GetCloseTime().IsValid() {
		return runRow{}, false
	}
	vis := decodeRunVisibility(info.GetSearchAttributes(), converter.GetDefaultDataConverter())
	row = runRow{WorkflowID: info.GetExecution().GetWorkflowId()}
	if vis.LastAt.IsZero() {
		row.LastRound = "unknown"
	} else {
		row.LastRound = vis.LastAt.UTC().Format(time.RFC3339)
	}
	runningVerdict := func() {
		if vis.LastAt.IsZero() {
			row.State = "running (no completed round recorded)"
		} else if age := now.Sub(vis.LastAt); age > runStaleAfter {
			row.State = fmt.Sprintf("stale — no completed round in %s; possible wedge", dur(age))
		} else {
			row.State = "running"
		}
	}
	switch {
	case workflows.RunStatus(vis.Status) == workflows.StatusStarved:
		row.State = "provider-starved (quota heartbeat)"
	case workflows.RunStatus(vis.Status) == workflows.StatusWaiting:
		row.State = "waiting (slot backoff)"
	case workflows.RunStatus(vis.Status) == workflows.StatusPending:
		row.State = "pending (dependency gate)"
	case workflows.RunStatus(vis.Status) == workflows.StatusCanceled:
		// The stop faces' stamp rides the close — a live row wearing it
		// is the stop in flight; the raw status is the whole verdict.
		row.State = "canceled"
	case workflows.RunStatus(vis.Status) == workflows.StatusRunning:
		runningVerdict()
	case vis.Status == "":
		// A run predating the visibility attributes: the raw enum is all
		// there is — running verdicts only for an actually-running enum
		// (a live continued-as-new execution keeps its own label).
		if info.GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			runningVerdict()
		} else {
			row.State = info.GetStatus().String()
		}
	default:
		row.State = vis.Status
	}
	return row, true
}

// collectWorkerRows lists this host's workers — every config record plus
// any live stray — with slot occupancy from each worker's published status
// file. Occupancy is trusted only from a running worker whose pid wrote the
// file within the staleness bound; anything else shows as no occupancy.
// The file's task-queue label is display metadata and is shown from any
// parseable file, even a dead worker's leftover.
func collectWorkerRows() []workerRow {
	names, err := recordedWorkers()
	if err != nil {
		names = nil
	}
	onRecord := make(map[string]bool, len(names))
	for _, n := range names {
		onRecord[n] = true
	}
	names = append(names, runningUnrecordedWorkers(onRecord)...)
	sort.Strings(names)
	rows := make([]workerRow, 0, len(names))
	for _, name := range names {
		row := workerRow{Name: name}
		if pid, ok := readLivePid(filepath.Join(daemonDir, "worker-"+name+".pid")); ok {
			row.Running = true
			row.PID = pid
		}
		data, err := os.ReadFile(filepath.Join(daemonDir, "worker-"+name+".status"))
		if err == nil {
			var st workerStatus
			if json.Unmarshal(data, &st) == nil && st.TaskQueue != "" {
				row.TaskQueue = st.TaskQueue
			}
			if row.Running && st.PID == row.PID && time.Since(st.Updated) < statusStaleAfter {
				row.SlotsBusy = st.SlotsBusy
				row.SlotsTotal = st.SlotsTotal
				row.RoundsWaiting = st.RoundsWaiting
				row.StatusAge = time.Since(st.Updated).Round(time.Second).String() + " ago"
				row.statusAt = st.Updated
			} else if row.Running {
				row.StatusAge = "stale"
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// agentActivityTypes are the jailed-round activities whose results carry
// Usage into history. RunJailedAgentActivity's legacy spelling stays
// matched forever: histories recorded before the rename keep the old
// activity name, and the usage/round surfaces read those histories as
// readily as new ones.
var agentActivityTypes = map[string]bool{
	"RunJailedAgentActivity":    true,
	"RunJailedClaudeActivity":   true,
	"RunJailedReviewerActivity": true,
}

// aggregateQueueUsage folds every session's usage on one task queue into
// the report.
func aggregateQueueUsage(c client.Client, queue string, rep *usageReport) error {
	resp, err := c.ListWorkflow(context.Background(), &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		PageSize:  100,
		Query:     fmt.Sprintf("TaskQueue = '%s'", queue),
	})
	if err != nil {
		return fmt.Errorf("list workflows on %s: %w", queue, err)
	}
	// ponytail: first page only (the 100 most recent sessions per queue) —
	// paging through whole histories waits for a whole-history need.
	// The list carries one row per execution, and a continued or
	// restarted session owns several under one id — the RUNS section
	// wants every row, but the session walk (aggregateSessionUsage)
	// already reads every execution of the id itself, so each id is
	// aggregated exactly once.
	seen := make(map[string]bool, len(resp.GetExecutions()))
	for _, info := range resp.GetExecutions() {
		// The live-health section rides the same list call the usage
		// aggregation makes — no second query.
		if row, ok := runRowFor(info, time.Now()); ok {
			rep.Runs = append(rep.Runs, row)
		}
		id := info.GetExecution().GetWorkflowId()
		if seen[id] {
			continue
		}
		seen[id] = true
		if err := aggregateSessionUsage(c, id, rep); err != nil {
			return err
		}
	}
	// The grade section rides the same list: the queue's grade runs are
	// executions on this queue too, and their stamps are folded here —
	// one history walk per grade run, never per session.
	applyQueueGrades(c, queue, resp.GetExecutions(), rep)
	return nil
}

// aggregateSessionUsage walks one workflow's history and adds each jailed
// round's Usage to the session, day, worker, and total slices. Every
// execution of the workflow id is walked, oldest first — `wings
// continue` and restart create new executions under the same id, and an
// empty-run-id walk reads only the latest one, so a restarted session's
// earlier rounds used to vanish from the report (the same walk the -cot
// view makes; see listWorkflowRuns). Rounds whose history carries no Usage
// (workers predating capture) contribute nothing — absent from the slices,
// not zeroed.
func aggregateSessionUsage(c client.Client, workflowID string, rep *usageReport) error {
	dc := converter.GetDefaultDataConverter()
	// listWorkflowRuns exits on a quoted id (its filter cannot carry one) —
	// right for the -cot command, fatal for a report over every id on the
	// queue: a pre-gate workflow id carrying a metachar would kill the
	// whole report. Such an id degrades to the latest-run walk instead.
	runs := []string{""}
	if !strings.ContainsAny(workflowID, "'\\") {
		runs = listWorkflowRuns(c, workflowID)
	}
	if len(runs) == 0 {
		// Visibility saw no executions (a very fresh run, or a visibility
		// backend lagging behind): fall back to the latest run's history,
		// the pre-fix walk.
		runs = []string{""}
	}
	for _, runID := range runs {
		if err := aggregateRunUsage(c, workflowID, runID, dc, rep); err != nil {
			return err
		}
	}
	return nil
}

// aggregateRunUsage folds one execution's jailed rounds into the report —
// the per-run body of aggregateSessionUsage.
func aggregateRunUsage(c client.Client, workflowID, runID string, dc converter.DataConverter, rep *usageReport) error {
	scheduled := map[int64]string{}
	iter := c.GetWorkflowHistory(context.Background(), workflowID, runID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return fmt.Errorf("read history of %s: %w", workflowID, err)
		}
		a := ev.GetActivityTaskCompletedEventAttributes()
		if a == nil {
			if s := ev.GetActivityTaskScheduledEventAttributes(); s != nil {
				scheduled[ev.GetEventId()] = s.GetActivityType().GetName()
			}
			continue
		}
		typ := scheduled[a.GetScheduledEventId()]
		if !agentActivityTypes[typ] {
			continue
		}
		ps := a.GetResult().GetPayloads()
		if len(ps) == 0 {
			continue
		}
		var u activities.Usage
		if typ == "RunJailedAgentActivity" || typ == "RunJailedClaudeActivity" {
			var r activities.AgentRunResult
			if dc.FromPayload(ps[0], &r) != nil {
				continue
			}
			u = r.Usage
		} else {
			var r activities.ReviewResult
			if dc.FromPayload(ps[0], &r) != nil {
				continue
			}
			u = r.Usage
		}
		if u == (activities.Usage{}) {
			continue
		}
		worker := u.Worker
		if worker == "" {
			worker = "unknown"
		}
		rep.Total.add(u)
		t := rep.Sessions[workflowID]
		t.add(u)
		rep.Sessions[workflowID] = t
		bw := rep.ByWorker[worker]
		bw.add(u)
		rep.ByWorker[worker] = bw
		day := ev.GetEventTime().AsTime().Local().Format("2006-01-02")
		rep.Days[day] = dayAdd(rep.Days, day, u)
	}
	return nil
}

// dayAdd returns day's totals with u added — map values are not
// addressable, so the increment goes through a copy.
func dayAdd(m map[string]usageTotals, day string, u activities.Usage) usageTotals {
	t := m[day]
	t.add(u)
	return t
}

// gradeRow is one graded run's line in the report's GRADES section: the
// final grade (the judges' 2–10 sum) and both judge halves — judge one
// leans "what", judge two "how" (the Q12 trade-off note).
type gradeRow struct {
	WorkflowID string  `json:"workflow_id"`
	Issue      string  `json:"issue"`
	Repo       string  `json:"repo,omitempty"`
	Grade      float64 `json:"grade"`
	JudgeOne   float64 `json:"judge_one"`
	JudgeTwo   float64 `json:"judge_two"`
}

// gradeAvg is one averaged group's row: the group key, the mean grade,
// and how many graded runs the mean folds.
type gradeAvg struct {
	Key  string  `json:"key"`
	Avg  float64 `json:"avg"`
	Runs int     `json:"runs"`
}

// gradeDistRow is one half-step bucket's count.
type gradeDistRow struct {
	Grade float64 `json:"grade"`
	Runs  int     `json:"runs"`
}

// gradeSummary is the report's grade section: the per-run rows, the
// averages, and the distribution — the same figures the table renders.
type gradeSummary struct {
	Rows         []gradeRow     `json:"rows,omitempty"`
	ByTask       []gradeAvg     `json:"by_task,omitempty"`
	ByRepo       []gradeAvg     `json:"by_repo,omitempty"`
	Distribution []gradeDistRow `json:"distribution,omitempty"`
}

// gradeRunInput mirrors the grade run's own pipeline input — the fields
// the grade rows need: the graded target's workflow id (IssueID) and the
// repo the target ran in (RepoPath, passed through by StartGrade).
type gradeRunInput struct {
	RepoPath string
	IssueID  string
}

// applyQueueGrades folds the queue's grade runs into the report's grade
// section. Grade runs are executions on the same queue their target ran
// on (StartGrade pins the target's queue), under the derived id
// "<queue>-grade-<target-id>" — so the same first-page visibility list
// the usage aggregation walks already carries them, and the grade section
// costs one history walk per grade run, never per session. Each target's
// newest stamp wins (a re-graded session's later grade).
func applyQueueGrades(c client.Client, queue string, infos []*workflowv1.WorkflowExecutionInfo, rep *usageReport) {
	// Grade executions grouped by graded target, oldest first — the
	// newest stamp wins below.
	byTarget := map[string][]*workflowv1.WorkflowExecutionInfo{}
	prefix := queue + "-grade-"
	for _, info := range infos {
		target, ok := strings.CutPrefix(info.GetExecution().GetWorkflowId(), prefix)
		if !ok || target == "" {
			continue
		}
		byTarget[target] = append(byTarget[target], info)
	}
	if len(byTarget) == 0 {
		return
	}
	dc := converter.GetDefaultDataConverter()
	var rows []gradeRow
	for target, execs := range byTarget {
		sort.Slice(execs, func(i, j int) bool {
			return execs[i].GetStartTime().AsTime().Before(execs[j].GetStartTime().AsTime())
		})
		var input gradeRunInput
		inputFound := false
		var stamp activities.GradeStamp
		stampFound := false
		for _, info := range execs {
			in, st, ok := gradeExecutionStamp(c, dc, info.GetExecution().GetWorkflowId(), info.GetExecution().GetRunId())
			if !ok {
				continue
			}
			if !inputFound {
				input, inputFound = in, true
			}
			stamp, stampFound = st, true
		}
		if !stampFound {
			continue
		}
		// Pin the issue label from the target run's own started input: the
		// opaque grade id "<queue>-<flow>-<issue>" can't be parsed when the
		// issue id itself begins with a flow name (issue "bugfix-42" on the
		// legacy unscoped feature-dev flow is "<queue>-bugfix-42" and
		// mislabels as "42"). Fall back to parsing the id when the target's
		// history carries no decodable input (F2).
		issue := gradeIssueOf(target, queue)
		if ti, ok := gradeTargetIssueOf(c, dc, target); ok && ti != "" {
			issue = ti
		}
		row := gradeRow{
			WorkflowID: target,
			Issue:      issue,
			Grade:      stamp.Sum,
			JudgeOne:   stamp.JudgeOne,
			JudgeTwo:   stamp.JudgeTwo,
		}
		if inputFound {
			row.Repo = input.RepoPath
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		// Grade executions existed but none stamped (every one died or is
		// still running): the section stays absent, not empty.
		return
	}
	rep.Grades = &gradeSummary{Rows: rows}
	sort.Slice(rep.Grades.Rows, func(i, j int) bool {
		return rep.Grades.Rows[i].WorkflowID < rep.Grades.Rows[j].WorkflowID
	})
	rep.Grades.ByTask = gradeAverages(rep.Grades.Rows, func(r gradeRow) string { return r.Issue })
	rep.Grades.ByRepo = gradeAverages(rep.Grades.Rows, func(r gradeRow) string { return r.Repo })
	rep.Grades.Distribution = gradeDistribution(rep.Grades.Rows)
}

// gradeExecutionStamp walks one grade execution's history for its
// started-event input and its stamp result. ok is false when the
// execution carries no stamp (died or still running — its earlier
// executions' stamps still count through the caller's fold).
func gradeExecutionStamp(c client.Client, dc converter.DataConverter, gradeID, runID string) (gradeRunInput, activities.GradeStamp, bool) {
	var input gradeRunInput
	var stamp activities.GradeStamp
	stampFound := false
	scheduled := map[int64]string{}
	iter := c.GetWorkflowHistory(context.Background(), gradeID, runID,
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return input, stamp, stampFound
		}
		if att := ev.GetWorkflowExecutionStartedEventAttributes(); att != nil {
			if ps := att.GetInput().GetPayloads(); len(ps) > 0 && input.RepoPath == "" {
				// Every execution under one workflow id carries the same
				// input shape; the first decode wins and later ones are
				// no-ops.
				_ = dc.FromPayload(ps[0], &input)
			}
			continue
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
				stamp, stampFound = st, true
			}
		}
	}
	return input, stamp, stampFound
}

// gradeIssueOf recovers the task id from a graded session's workflow id:
// the queue prefix strips first, then a known flow segment ("feature-dev"
// runs carry the legacy unscoped id, so its flow never appears). Unknown
// shapes keep the whole remainder — the label stays honest even for an id
// predating the derivation.
func gradeIssueOf(targetID, queue string) string {
	rest := strings.TrimPrefix(targetID, queue+"-")
	for flow := range runstart.Registry {
		if rest == flow {
			continue
		}
		if after, ok := strings.CutPrefix(rest, flow+"-"); ok && after != "" {
			return after
		}
	}
	return rest
}

// gradeTargetIssueOf returns the true task id of the target run: the
// IssueID from its started-event input. The grade-derived id
// "<queue>-<flow>-<issue>" can't be parsed for it when the issue id itself
// begins with a flow name (issue "bugfix-42" on the legacy unscoped
// feature-dev flow becomes "<queue>-bugfix-42" and parses as "42"), so the
// label is pinned from the target's own history instead of guessed from the
// opaque id. ok is false when the target's history carries no decodable
// input, in which case the caller falls back to parsing the opaque id.
func gradeTargetIssueOf(c client.Client, dc converter.DataConverter, targetID string) (string, bool) {
	var input gradeRunInput
	iter := c.GetWorkflowHistory(context.Background(), targetID, "",
		false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return "", false
		}
		if att := ev.GetWorkflowExecutionStartedEventAttributes(); att != nil {
			if ps := att.GetInput().GetPayloads(); len(ps) > 0 {
				if err := dc.FromPayload(ps[0], &input); err == nil && input.IssueID != "" {
					return input.IssueID, true
				}
			}
			break
		}
	}
	return "", false
}

// gradeAverages folds the rows into per-key mean grades, alphabetically
// by key. An empty key (no repo recorded) is skipped — an average over
// nothing is a fabricated signal.
func gradeAverages(rows []gradeRow, key func(gradeRow) string) []gradeAvg {
	sums := map[string]*gradeAvg{}
	for _, r := range rows {
		k := key(r)
		if k == "" {
			continue
		}
		a, ok := sums[k]
		if !ok {
			a = &gradeAvg{Key: k}
			sums[k] = a
		}
		a.Avg += r.Grade
		a.Runs++
	}
	out := make([]gradeAvg, 0, len(sums))
	for _, a := range sums {
		a.Avg /= float64(a.Runs)
		out = append(out, *a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// gradeDistribution counts the rows across the whole 2–10 half-step
// scale — every bucket renders, zero included, so the scale's shape is
// visible and stable across reports.
func gradeDistribution(rows []gradeRow) []gradeDistRow {
	counts := map[float64]int{}
	for _, r := range rows {
		counts[r.Grade]++
	}
	out := make([]gradeDistRow, 0, 17)
	for v := 2.0; v <= 10.0; v += 0.5 {
		out = append(out, gradeDistRow{Grade: v, Runs: counts[v]})
	}
	return out
}

// servingModelFallback names a stage that carries no model of its own: its
// rounds dial the serving provider section's model.
const servingModelFallback = "(serving provider)"

// stageModelsOf resolves each flow stage's configured model from the
// loaded config — the round-time staging's own resolution, rendered: the
// coding rounds dial dev.model, falling back to the serving provider
// model; the tiny planner stage dials tiny.planner.model (falling back to
// serving — the collapse shape the report exists to expose); the tiny
// parser seat and the reviewer chain carry their own groups. Planner and
// parser rows appear only on a tiny config, matching the stages it runs.
func stageModelsOf(cfg config.Config) map[string]string {
	coder := servingModelFallback
	if cfg.Dev.Model != "" {
		coder = cfg.Dev.Model
	} else if cfg.Provider != nil && cfg.Provider.Model != "" {
		coder = cfg.Provider.Model
	}
	rows := map[string]string{"coder": coder}
	if cfg.Provider != nil && cfg.Provider.Reviewer.Model != "" {
		rows["reviewer"] = cfg.Provider.Reviewer.Model
	}
	if cfg.Tiny.Enabled {
		rows["planner"] = orFallback(cfg.Tiny.Planner.Model)
		rows["parser"] = orFallback(cfg.Tiny.Parser.Model)
	}
	return rows
}

// orFallback is the model-or-serving-fallback rendering.
func orFallback(model string) string {
	if model == "" {
		return servingModelFallback
	}
	return model
}

// printReportTable renders the report as tabwriter sections. Each section
// is its own flex table — the widest free-text column absorbs a narrow
// terminal's squeeze (workers: WORKER and QUEUE; runs: WORKFLOW ID and
// LAST ROUND; the usage sections: the label; STAGE MODELS: MODEL), the
// numeric and duration columns stay byte-intact.
func printReportTable(rep *usageReport) {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "AI PROVIDER USAGE — generated %s, queues: %s\n\n",
		rep.Generated.Local().Format("2006-01-02 15:04:05"), strings.Join(rep.Queues, ", "))

	fmt.Fprintln(w, "WORKERS ON THIS HOST")
	workers := newFlexTable(6, 0, 4)
	workers.row("WORKER", "STATE", "SLOTS", "WAITING", "QUEUE", "STATUS")
	for _, wr := range rep.Workers {
		state := "not running"
		if wr.Running {
			state = fmt.Sprintf("running (pid %d)", wr.PID)
		}
		workers.row(wr.Name, state, fmt.Sprintf("%d/%d", wr.SlotsBusy, wr.SlotsTotal),
			strconv.Itoa(wr.RoundsWaiting), wr.TaskQueue, wr.StatusAge)
	}
	workers.flush(w)
	fmt.Fprintln(w, "")

	// Live runs and their health verdicts — the section that tells a
	// provider-starved crawl apart from a wedge (see runRow).
	fmt.Fprintln(w, "RUNS ON THIS QUEUE")
	runs := newFlexTable(3, 0, 2)
	runs.row("WORKFLOW ID", "STATE", "LAST ROUND")
	for _, row := range rep.Runs {
		runs.row(row.WorkflowID, row.State, row.LastRound)
	}
	runs.flush(w)
	fmt.Fprintln(w, "")

	writeUsageSection := func(title string, rows map[string]usageTotals) {
		fmt.Fprintln(w, title)
		t := newFlexTable(8, 0)
		t.row("", "ROUNDS", "COST USD", "TOKENS IN", "TOKENS OUT", "CACHE READ", "CACHE WRITE", "TIME")
		for _, key := range sortedUsageKeys(rows) {
			t.row(usageTotalsCells(key, rows[key])...)
		}
		t.flush(w)
		fmt.Fprintln(w, "")
	}
	writeUsageSection("BY SESSION", rep.Sessions)
	writeUsageSection("BY DAY", rep.Days)
	writeUsageSection("BY WORKER", rep.ByWorker)
	if len(rep.StageModels) > 0 {
		fmt.Fprintln(w, "STAGE MODELS")
		models := newFlexTable(2, 1)
		models.row("STAGE", "MODEL")
		for _, stage := range slices.Sorted(maps.Keys(rep.StageModels)) {
			models.row(stage, rep.StageModels[stage])
		}
		models.flush(w)
		fmt.Fprintln(w, "")
	}
	if rep.Grades != nil && len(rep.Grades.Rows) > 0 {
		fmt.Fprintln(w, "GRADES")
		grades := newFlexTable(6, 0, 5)
		grades.row("WORKFLOW ID", "TASK", "GRADE", "WHAT", "HOW", "REPO")
		for _, r := range rep.Grades.Rows {
			grades.row(r.WorkflowID, r.Issue, gradeFigure(r.Grade),
				gradeFigure(r.JudgeOne), gradeFigure(r.JudgeTwo), r.Repo)
		}
		grades.flush(w)
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "AVERAGE PER TASK")
		avg := newFlexTable(3, 0)
		avg.row("TASK", "AVG GRADE", "RUNS")
		for _, a := range rep.Grades.ByTask {
			avg.row(a.Key, gradeFigure(a.Avg), strconv.Itoa(a.Runs))
		}
		avg.flush(w)
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "AVERAGE PER REPO")
		avg = newFlexTable(3, 0)
		avg.row("REPO", "AVG GRADE", "RUNS")
		for _, a := range rep.Grades.ByRepo {
			avg.row(a.Key, gradeFigure(a.Avg), strconv.Itoa(a.Runs))
		}
		avg.flush(w)
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "DISTRIBUTION")
		dist := newFlexTable(2, 0)
		dist.row("GRADE", "RUNS")
		for _, d := range rep.Grades.Distribution {
			dist.row(gradeFigure(d.Grade), strconv.Itoa(d.Runs))
		}
		dist.flush(w)
		fmt.Fprintln(w, "")
		fmt.Fprintln(w, "Each judge scored 1–5 in half steps; the grade is the sum (2–10). Judge one leans on what the run delivered, judge two on how it ran.")
	}
	fmt.Fprintln(w, "TOTAL")
	total := newFlexTable(8, 0)
	total.row("", "ROUNDS", "COST USD", "TOKENS IN", "TOKENS OUT", "CACHE READ", "CACHE WRITE", "TIME")
	total.row(usageTotalsCells("all", rep.Total)...)
	total.flush(w)
	w.Flush()
}

// usageTotalsCells renders one usage row's cells — the exact shape
// writeTotalsRow printed before the flex-table port.
func usageTotalsCells(label string, t usageTotals) []string {
	return []string{
		label,
		strconv.Itoa(t.Rounds),
		fmt.Sprintf("%.4f", t.CostUSD),
		strconv.FormatInt(t.InputTokens, 10),
		strconv.FormatInt(t.OutputTokens, 10),
		strconv.FormatInt(t.CacheReadTokens, 10),
		strconv.FormatInt(t.CacheWriteTokens, 10),
		t.Duration.Round(time.Second).String(),
	}
}

func sortedUsageKeys(m map[string]usageTotals) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
