// What a turn costs, with two daprds on one machine that take turns. One line of JSON for each block.
// The daprd of each side runs for the whole job. Only the side whose block it is gets work.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dapr/durabletask-go/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const probeWidth = 100

var (
	daprd    = flag.String("daprd", "", "the daprd of both sides")
	storeArg = flag.String("store", "redis", "redis or postgres")
	fast     = flag.Bool("fast", false, "turn on WorkflowsFastPath")
	width    = flag.Int("width", 1, "activities in each turn")
	together = flag.String("together", "1", "workflows at once, one round of pairs for each number")
	sidesArg = flag.String("sides", "F,S", "the two sides")
	pairs    = flag.Int("pairs", 6, "pairs of blocks, the first one warms up")
	seconds  = flag.Int("seconds", 20, "how long a block starts new workflows")
	job      = flag.String("job", "try", "name of the job")
	folder   = flag.String("folder", "out", "where the results and logs go")
)

// The prototype logs the counters of its turns at this interval, on both sides, when they changed.
const statsInterval = 250 * time.Millisecond

// What the environment of daprd holds on each side. F2 is F once more, for the control.
var sideEnv = map[string][]string{
	"F": nil, "F2": nil,
	"S": {"DAPR_WORKFLOW_TEST_SAVE_FIRST=true"},
	"H": {"DAPR_WORKFLOW_TEST_SAVE_FIRST=true", "DAPR_WORKFLOW_TEST_TURN_SAVE_HOLD=10ms"},
}

// The number of turns of one workflow that dispatch activities. A longer history makes each turn slower, so it stays short.
func steps() int {
	switch {
	case *width == 1:
		return 20
	case *width <= 10:
		return 10
	}
	return 2
}

type side struct {
	name, app, logFile string
	pid                int
	client             *workflow.Client
	store              store
	runs               sync.Map // instance ID -> *run
	starts             atomic.Int64
}

// run is one workflow. first is the time from its start to its first activity.
type run struct {
	began time.Time
	once  sync.Once
	first time.Duration
	// Only for the probe: history rows in the store at the first activity.
	rows    int
	rowsErr error
}

func (s *side) chain(ctx *workflow.WorkflowContext) (any, error) {
	for range steps() {
		if err := fanOut(ctx, "Empty", *width); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (s *side) probe(ctx *workflow.WorkflowContext) (any, error) {
	return nil, fanOut(ctx, "Look", probeWidth)
}

func fanOut(ctx *workflow.WorkflowContext, activity string, n int) error {
	tasks := make([]workflow.Task, n)
	for i := range tasks {
		tasks[i] = ctx.CallActivity(activity, workflow.WithActivityInput(ctx.ID()))
	}
	for _, t := range tasks {
		if err := t.Await(nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *side) started(ctx workflow.ActivityContext) (*run, bool) {
	s.starts.Add(1)
	var id string
	if err := ctx.GetInput(&id); err != nil {
		log.Fatal(err)
	}
	r, known := s.runs.Load(id)
	if !known {
		return nil, false // started again after its workflow has ended
	}
	isFirst := false
	r.(*run).once.Do(func() { r.(*run).first, isFirst = time.Since(r.(*run).began), true })
	return r.(*run), isFirst
}

func (s *side) empty(ctx workflow.ActivityContext) (any, error) { s.started(ctx); return nil, nil }

func (s *side) look(ctx workflow.ActivityContext) (any, error) {
	r, isFirst := s.started(ctx)
	if !isFirst {
		return nil, nil
	}
	var id string
	_ = ctx.GetInput(&id)
	r.rows, r.rowsErr = s.store.historyRows(s.app, id)
	return nil, nil
}

// execute runs one workflow to its end.
func (s *side) execute(name, id string) (*run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	r := &run{began: time.Now()}
	s.runs.Store(id, r)
	defer s.runs.Delete(id)
	if _, err := s.client.ScheduleWorkflow(ctx, name, workflow.WithInstanceID(id)); err != nil {
		return r, err
	}
	state, err := s.client.WaitForWorkflowCompletion(ctx, id)
	if err == nil && state.RuntimeStatus != workflow.StatusCompleted {
		err = fmt.Errorf("%s ended as %s", id, state.RuntimeStatus)
	}
	return r, err
}

func newSide(name string, n int, st store) *side {
	s := &side{name: name, app: "bench-" + strings.ToLower(name), store: st}
	s.logFile = filepath.Join(*folder, "daprd-"+name+".log")
	port := 14000 + 100*n
	resources := filepath.Join(*folder, "resources")
	check(os.MkdirAll(resources, 0o700))
	check(os.WriteFile(filepath.Join(resources, "statestore.yaml"), []byte(st.component()), 0o600))
	args := []string{
		"--app-id", s.app, "--resources-path", resources,
		"--dapr-http-port", strconv.Itoa(port), "--dapr-grpc-port", strconv.Itoa(port + 1),
		"--dapr-internal-grpc-port", strconv.Itoa(port + 2), "--metrics-port", strconv.Itoa(port + 3),
		"--placement-host-address", "127.0.0.1:15005", "--scheduler-host-address", "127.0.0.1:15006",
	}
	if *fast {
		config := filepath.Join(*folder, "config.yaml")
		check(os.WriteFile(config, []byte("apiVersion: dapr.io/v1alpha1\nkind: Configuration\nmetadata:\n  name: fast\nspec:\n  features:\n  - name: WorkflowsFastPath\n    enabled: true\n"), 0o600))
		args = append(args, "--config", config)
	}
	out, err := os.Create(s.logFile)
	check(err)
	cmd := exec.Command(*daprd, args...)
	cmd.Stdout, cmd.Stderr = out, out
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "DAPR_") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	env, known := sideEnv[name]
	if !known {
		log.Fatalf("unknown side %q", name)
	}
	cmd.Env = append(append(cmd.Env, "DAPR_WORKFLOW_TEST_TURN_STATS="+statsInterval.String()), env...)
	check(cmd.Start())
	s.pid = cmd.Process.Pid
	cleanups = append(cleanups, func() {
		if answer, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/", port+3)); err == nil {
			if f, err := os.Create(filepath.Join(*folder, "metrics-"+name+".txt")); err == nil {
				_, _ = f.ReadFrom(answer.Body)
				f.Close()
			}
			answer.Body.Close()
		}
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})

	waitUntil(time.Minute, "daprd, see "+s.logFile, func() bool {
		answer, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/v1.0/healthz/outbound", port))
		if err != nil {
			return false
		}
		answer.Body.Close()
		return answer.StatusCode == http.StatusNoContent
	})
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", port+1), grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	s.client = workflow.NewClientWithLogger(conn, quiet{})
	r := workflow.NewRegistry()
	check(r.AddWorkflowN("Chain", s.chain))
	check(r.AddWorkflowN("Probe", s.probe))
	check(r.AddActivityN("Empty", s.empty))
	check(r.AddActivityN("Look", s.look))
	check(s.client.StartWorker(context.Background(), r))
	if _, err := s.execute("Probe", "hello"); err != nil {
		log.Fatalf("the first workflow of %s: %v", name, err)
	}
	return s
}

// block is one line of the result. README.md says what each field means.
type block struct {
	Job             string   `json:"job"`
	Store           string   `json:"store"`
	Fast            bool     `json:"fast"`
	Width           int      `json:"width"`
	Together        int      `json:"together"`
	Pair            int      `json:"pair"`
	Side            string   `json:"side"`
	GoesFirst       bool     `json:"goes_first"`
	Seconds         float64  `json:"seconds"`
	Turns           float64  `json:"turns"`
	TurnsPerS       float64  `json:"turns_per_s"`
	Workflows       int      `json:"workflows"`
	Errors          int      `json:"errors"`
	ExtraStarts     int64    `json:"extra_starts"`
	FirstActivityMs float64  `json:"first_activity_ms"`
	FirstP90Ms      float64  `json:"first_activity_p90_ms"`
	CommitsPerTurn  *float64 `json:"commits_per_turn"`
	SaveMs          *float64 `json:"save_ms"`
	UnsavedMs       *float64 `json:"unsaved_ms"`
	StoreSaveMs     *float64 `json:"store_save_ms"`
	OneCommitMs     float64  `json:"one_commit_ms"`
	DaprdCPUMs      *float64 `json:"daprd_cpu_ms_per_turn"`
	ClientCPUMs     *float64 `json:"client_cpu_ms_per_turn"`
	MachineBusy     *float64 `json:"machine_busy"`
	ProbeRows       int      `json:"probe_rows_at_first_start"`
	EnvSaveFirst    *bool    `json:"env_save_first"`
	DaprdErrors     int      `json:"daprd_error_lines"`
	SaveFirstTurns  *float64 `json:"save_first_turns"`
	SendFirstTurns  *float64 `json:"send_first_turns"`
	JanitorsArmed   *float64 `json:"janitors_armed"`
}

func (s *side) block(n, pair int, goesFirst bool) block {
	tag := fmt.Sprintf("%d-%d", n, pair)
	b := block{Job: *job, Store: *storeArg, Fast: *fast, Width: *width, Together: n, Pair: pair, Side: s.name, GoesFirst: goesFirst, EnvSaveFirst: envHas(s.pid, "DAPR_WORKFLOW_TEST_SAVE_FIRST=true")}

	// Outside the measured time: which order does this daprd really use, and what does one commit cost here.
	probe, err := s.execute("Probe", "probe-"+tag)
	if err == nil {
		err = probe.rowsErr
	}
	if err != nil {
		log.Printf("%s probe: %v", s.name, err)
		b.Errors++
	}
	b.ProbeRows = probe.rows
	var commits []float64
	for range 21 {
		began := time.Now()
		check(s.store.oneCommit())
		commits = append(commits, ms(time.Since(began)))
	}
	b.OneCommitMs = quantile(commits, 0.5)

	time.Sleep(2 * statsInterval)
	counted := turnStats(readLog(s.logFile, 0))
	logged, before, cpu, own := len(readLog(s.logFile, 0)), s.store.stats(), cpuOf(s.pid), cpuOf(os.Getpid())
	busy, total := machine()
	startsBefore := s.starts.Load()
	var firsts []float64
	var lock sync.Mutex
	var all sync.WaitGroup
	began := time.Now()
	end := began.Add(time.Duration(*seconds) * time.Second)
	for worker := range n {
		all.Go(func() {
			for i := 0; time.Now().Before(end); i++ {
				r, err := s.execute("Chain", fmt.Sprintf("w-%s-%d-%d", tag, worker, i))
				lock.Lock()
				if err != nil {
					log.Printf("%s: %v", s.name, err)
					b.Errors++
				} else {
					b.Workflows++
					firsts = append(firsts, ms(r.first))
				}
				lock.Unlock()
			}
		})
	}
	// The workflows that still run at the end of the block go on to their end, and the time goes on with them.
	// So no turn is cut in two, which matters with 300 activities, where a block holds only a few turns.
	all.Wait()
	b.Seconds = time.Since(began).Seconds()
	starts := s.starts.Load() - startsBefore
	b.Turns = float64(b.Workflows * steps())
	b.TurnsPerS = b.Turns / b.Seconds
	b.ExtraStarts = starts - int64(b.Workflows*steps()**width)
	b.FirstActivityMs, b.FirstP90Ms = quantile(firsts, 0.5), quantile(firsts, 0.9)
	after := s.store.stats()
	b.CommitsPerTurn, b.StoreSaveMs = ratio(after.commits-before.commits, b.Turns), ratio(after.saveMs-before.saveMs, after.saves-before.saves)
	b.DaprdCPUMs, b.ClientCPUMs = perTurn(cpu, cpuOf(s.pid), b.Turns), perTurn(own, cpuOf(os.Getpid()), b.Turns)
	busy2, total2 := machine()
	b.MachineBusy = ratio(busy2-busy, total2-total)
	time.Sleep(2 * statsInterval)
	lines := readLog(s.logFile, logged)
	b.DaprdErrors = bytes.Count(lines, []byte("level=error")) + bytes.Count(lines, []byte("level=fatal"))
	if now := turnStats(readLog(s.logFile, 0)); now != nil {
		grown := func(name string) float64 { return now[name] - counted[name] }
		b.SaveMs = ratio(grown("save_sum_us")/1000, grown("save_n"))
		b.UnsavedMs = ratio(grown("unsaved_sum_us")/1000, grown("unsaved_n"))
		saveFirst, sendFirst, janitors := grown("save_first_turns"), grown("send_first_turns"), grown("janitors")
		b.SaveFirstTurns, b.SendFirstTurns, b.JanitorsArmed = &saveFirst, &sendFirst, &janitors
	}
	return b
}

var cleanups []func()

func main() {
	flag.Parse()
	names := strings.Split(*sidesArg, ",")
	if len(names) != 2 || *daprd == "" {
		log.Fatal("two sides and a daprd are needed")
	}
	check(os.MkdirAll(*folder, 0o755))
	st := openStore(*storeArg)
	sides := []*side{newSide(names[0], 1, st), newSide(names[1], 2, st)}
	out, err := os.Create(filepath.Join(*folder, *job+".jsonl"))
	check(err)
	for _, t := range strings.Split(*together, ",") {
		n, err := strconv.Atoi(t)
		check(err)
		for pair := 1; pair <= *pairs; pair++ {
			order := slices.Clone(sides)
			if pair%2 == 0 {
				slices.Reverse(order)
			}
			for i, s := range order {
				line, err := json.Marshal(s.block(n, pair, i == 0))
				check(err)
				_, err = fmt.Fprintf(out, "%s\n", line)
				check(err)
				fmt.Println(string(line))
				time.Sleep(time.Second)
			}
		}
	}
	check(out.Close())
	for _, f := range cleanups {
		f()
	}
}

func check(err error) {
	if err != nil {
		for _, f := range cleanups {
			f()
		}
		log.Fatal(err)
	}
}

func waitUntil(limit time.Duration, what string, ready func() bool) {
	for end := time.Now().Add(limit); !ready(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(end) {
			check(fmt.Errorf("%s is not ready after %s", what, limit))
		}
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func quantile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	return values[min(int(q*float64(len(values))), len(values)-1)]
}

func readLog(file string, from int) []byte {
	all, err := os.ReadFile(file)
	check(err)
	return all[from:]
}

var statsLine = regexp.MustCompile(`TURN STATS [^"]*`)

// turnStats reads the newest counters that the prototype logged. It is nil for a daprd that logs none.
func turnStats(logged []byte) map[string]float64 {
	all := statsLine.FindAll(logged, -1)
	if all == nil {
		return nil
	}
	counters := map[string]float64{}
	for _, field := range strings.Fields(string(all[len(all)-1])) {
		if name, value, found := strings.Cut(field, "="); found {
			if n, err := strconv.ParseFloat(value, 64); err == nil {
				counters[name] = n
			}
		}
	}
	return counters
}

// The three below read /proc, so they know nothing outside Linux and say so with nil.

func envHas(pid int, entry string) *bool {
	env, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil {
		return nil
	}
	has := slices.Contains(strings.Split(string(env), "\x00"), entry)
	return &has
}

func cpuOf(pid int) *float64 {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return nil
	}
	spent := cpuMs(string(stat))
	return &spent
}

// cpuMs adds the user and system time, fields 14 and 15. The name in field 2 can hold spaces. One tick is 10 ms.
func cpuMs(stat string) float64 {
	fields := strings.Fields(stat[strings.LastIndex(stat, ")")+1:])
	user, err := strconv.ParseFloat(fields[11], 64)
	check(err)
	system, err := strconv.ParseFloat(fields[12], 64)
	check(err)
	return (user + system) * 10
}

func perTurn(before, after *float64, turns float64) *float64 {
	if before == nil || after == nil {
		return nil
	}
	return ratio(*after-*before, turns)
}

// ratio is nil where there is nothing to divide by, because JSON has no word for it.
func ratio(a, b float64) *float64 {
	if b == 0 {
		return nil
	}
	q := a / b
	return &q
}

func machine() (busy, total float64) {
	stat, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	return busyTotal(string(stat))
}

// busyTotal reads the first line of /proc/stat. Fields 4 and 5 are idle and waiting for the disk, 9 and 10 repeat user time.
func busyTotal(stat string) (busy, total float64) {
	first, _, _ := strings.Cut(stat, "\n")
	for i, field := range strings.Fields(first)[1:9] {
		ticks, err := strconv.ParseFloat(field, 64)
		check(err)
		total += ticks
		if i != 3 && i != 4 {
			busy += ticks
		}
	}
	return busy, total
}

type quiet struct{}

func (quiet) Debug(...any)          {}
func (quiet) Debugf(string, ...any) {}
func (quiet) Info(...any)           {}
func (quiet) Infof(string, ...any)  {}
func (quiet) Warn(v ...any)         { log.Print(v...) }
func (quiet) Warnf(f string, v ...any) {
	log.Printf(f, v...)
}
func (quiet) Error(v ...any)            { log.Print(v...) }
func (quiet) Errorf(f string, v ...any) { log.Printf(f, v...) }
