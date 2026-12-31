package ostro

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

type one struct {
	N int `json:"n"`
}

type pair struct {
	A int `json:"a"`
	B int `json:"b"`
}

type word struct {
	W string `json:"w"`
}

type whole struct {
	Rows []int `json:"rows"`
}

type stored struct {
	Rows Ref[[]int] `json:"rows"`
}

type tabled struct {
	Rows Ref[Table[order]] `json:"rows"`
}

var (
	testDB  = Limit{Name: "db", Capacity: 2}
	tDouble = NewTask("t_double", func(_ context.Context, in one) (int, error) { return 2 * in.N, nil })
	tAdd    = NewTask("t_add", func(_ context.Context, in pair) (int, error) { return in.A + in.B, nil }, Options{
		Retry: Retry{MaxAttempts: 3, Delay: NoDelay, Backoff: 2}, Timeout: time.Minute, Lease: 90 * time.Second,
		Rule: AllDone, Limits: []LimitUse{testDB.Use(2)},
	})
	tNone = NewTask("t_none", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil })
	tWord = NewTask("t_word", func(context.Context, struct{}) (string, error) { return "a", nil })
	tBig  = NewTask("t_big", func(context.Context, struct{}) (Ref[[]int], error) { return Ref[[]int]{}, nil })
	tRows = NewTask("t_rows", func(context.Context, struct{}) (Ref[Table[order]], error) {
		return Ref[Table[order]]{Rows[order](nil)}, nil
	})
	tSum  = NewTask("t_sum", func(context.Context, whole) (int, error) { return 0, nil })
	tRead = NewTask("t_read", func(context.Context, stored) (int, error) { return 0, nil })
	tScan = NewTask("t_scan", func(context.Context, tabled) (int, error) { return 0, nil })
)

func flowOf(body func(*Graph)) Flow { return Flow{Namespace: "test", ID: "sample", Body: body} }

var sample = Flow{
	Namespace: "test", ID: "sample", Schedule: Cron("30 6 * * mon-fri", "Europe/Berlin"), CatchUp: CatchUpLatest,
	MaxActiveRuns: 2,
	Body: func(g *Graph) {
		n := Param(g, "n", 3)
		a := tDouble.Call(g, Args{"n": n})
		b := tDouble.Call(g, Args{"n": 5})
		sum := tAdd.Call(g, Args{"a": a, "b": b})
		done := tNone.Named("done").Call(g, nil)
		g.After(done, sum, a)
		tScan.Call(g, Args{"rows": tRows.Call(g, nil)})
		tRead.Call(g, Args{"rows": tBig.Call(g, nil)})
	},
}

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func TestTheDescriptionOfAFlow(t *testing.T) {
	ir, limits, problems := compile(sample, "p", "prog")
	if problems != nil {
		t.Fatal(problems)
	}
	if len(limits) != 1 || limits["db"] != 2 {
		t.Error(limits)
	}
	for key, want := range map[string]string{
		"format": `2`, "id": `"sample"`, "namespace": `"test"`, "image": `"none"`, "pool": `"p"`,
		"params":   `{"n":{"default":3,"type":{"kind":"int"}}}`,
		"schedule": `{"expression":"30 6 * * mon-fri","interval":false,"kind":"cron","tz":"Europe/Berlin"}`,
		"catch_up": `"latest"`, "max_active_runs": `2`, "max_active_tasks": `16`,
	} {
		if got := text(t, ir[key]); got != want {
			t.Errorf("%s: %s, want %s", key, got, want)
		}
	}
	tasks := ir["tasks"].([]any)
	want := `{"after":[],"code_hash":"` + digest(`{"command": ["prog", "ostro", "task", "t_add"], "image": null}`) +
		`","entrypoint":"{\"command\": [\"prog\", \"ostro\", \"task\", \"t_add\"]}","id":"t_add","inputs":[` +
		`{"from":{"output":{"name":"return","task":"t_double"}},"name":"a"},` +
		`{"from":{"output":{"name":"return","task":"t_double_2"}},"name":"b"}],"kind":"container","lease_ms":90000,` +
		`"limits":[{"name":"db","weight":2}],"mode":"warm","outputs":[{"inline":true,"name":"return",` +
		`"type":{"kind":"int"}}],"resources":{},"retry":{"backoff":2.0,"delay_ms":0,"max_attempts":3,` +
		`"max_delay_ms":3600000},"rule":"all_done","timeout_ms":60000}`
	if got := text(t, tasks[2]); got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
	// The defaults of the Python SDK, the constant, the order-only dependencies and the given id.
	done := text(t, tasks[3])
	for _, part := range []string{
		`"after":["t_add","t_double"]`, `"id":"done"`, `"inputs":[]`, `"outputs":[]`, `"lease_ms":300000`,
		`"retry":{"backoff":1.0,"delay_ms":60000,"max_attempts":1,"max_delay_ms":3600000}`, `"rule":"all_success"`,
		`"timeout_ms":null`, `\"ostro\", \"task\", \"t_none\"`,
	} {
		if !strings.Contains(done, part) {
			t.Errorf("%s is not in %s", part, done)
		}
	}
	if got := text(t, tasks[1]); !strings.Contains(got, `"from":{"constant":5}`) {
		t.Error(got)
	}
	version := ir["version"].(string)
	again, _, _ := compile(sample, "p", "prog")
	other, _, _ := compile(sample, "p", "other")
	if len(version) != 64 || again["version"] != version || other["version"] == version {
		t.Error(version, again["version"], other["version"])
	}
}

// The command and its hash are written as Python's `ostro.container` writes them, to the byte.
func TestTheEntrypointIsPythons(t *testing.T) {
	for _, c := range []struct {
		command     []string
		entry, hash string
	}{
		{[]string{"ostro-example-task"}, `{"command": ["ostro-example-task"]}`,
			"c15708b9a7421d76ae8984f448ff2b0be54dba144380abeb233d4a97e5fe08f4"},
		{[]string{"/opt/ü 😀/p\x7f\"", "ostro", "task", "x"},
			`{"command": ["/opt/\u00fc \ud83d\ude00/p\u007f\"", "ostro", "task", "x"]}`,
			"350fcda06813f05c9bd78934e7bbe43d35ebab0ac6526cb8fab3d801b18022f6"},
	} {
		entry, hash := entrypoint(c.command)
		if entry != c.entry || hash != c.hash {
			t.Error(entry, hash)
		}
	}
}

// Where a task was called, as the messages have it after its name.
var calledAt = regexp.MustCompile("(task `[^`]*`) \\(compile_test\\.go:\\d+\\)")

func TestWhatACompileRefuses(t *testing.T) {
	var elsewhere Value
	compile(flowOf(func(g *Graph) { elsewhere = tDouble.Call(g, Args{"n": 1}) }), "p", "prog")
	for _, c := range []struct {
		body func(*Graph)
		want []string
	}{
		{func(g *Graph) {
			a := tDouble.Call(g, Args{"n": 1})
			g.After(a, tDouble.Call(g, Args{"n": a}))
		}, []string{"cycle", "`t_double_2` waits for `t_double` (input `n`)", "`t_double` waits for `t_double_2` (after)"}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": tWord.Call(g, nil)}) },
			[]string{"flow `sample`, task `t_double`, input `n`: expects int but task `t_word` gives str"}},
		{func(g *Graph) { tSum.Call(g, Args{"rows": tBig.Call(g, nil)}) },
			[]string{"task `t_sum`, input `rows`", "do not convert"}},
		{func(g *Graph) { tRead.Call(g, Args{"rows": tRows.Call(g, nil)}) },
			[]string{"task `t_read`, input `rows`: expects Ref[list[int]] but task `t_rows` gives Ref[table("}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": "x"}) },
			[]string{"input `n`: the constant \"x\" does not fit int: expected int, got str"}},
		{func(g *Graph) { tRead.Call(g, Args{"rows": []int{1}}) }, []string{"only a task's output can give"}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": uint64(math.MaxUint64)}) }, []string{"64-bit signed range"}},
		{func(g *Graph) { tAdd.Call(g, Args{"a": 1}) }, []string{"task `t_add`, input `b`: it is not given: bind it in Args"}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": 1, "m": 2}) }, []string{"input `m`: `t_double` has no such input"}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": elsewhere}) }, []string{"input `n`", "gets a Value of another flow; Values cannot be shared between flows"}},
		{func(g *Graph) { tSum.Call(g, Args{"rows": []any{tDouble.Call(g, Args{"n": 1})}}) },
			[]string{"input `rows`", "pass it as an argument of its own"}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": tNone.Call(g, nil)}) }, []string{"task `t_none` returns nothing"}},
		{func(g *Graph) { tDouble.Call(g, Args{"n": Value{}}) }, []string{"input `n`", "no value of this flow"}},
		{func(g *Graph) { g.After(tNone.Call(g, nil), Param(g, "n", 1)) },
			[]string{"After got a flow parameter; it orders tasks only (compile_test.go:"}},
		{func(g *Graph) { g.After(Value{}) }, []string{"After got a Value of another flow"}},
		{func(g *Graph) { tNone.Named("x").Call(g, nil); tNone.Named("x").Call(g, nil) },
			[]string{"used by more than one task"}},
		{func(g *Graph) { tNone.Named("a b").Call(g, nil) }, []string{"the id must be 1 to 250"}},
		{func(g *Graph) { Param[Ref[[]int]](g, "r"); Param[Table[order]](g, "s") },
			[]string{"parameter `r`: flow parameters are passed inline", "parameter `s`"}},
		{func(g *Graph) { Param(g, "n", 1); Param(g, "n", 2); Param(g, "a b", 1); Param(g, "m", 1, 2) },
			[]string{"two parameters have this name", "parameter `a b`: a name", "one default"}},
	} {
		ir, _, problems := compile(flowOf(c.body), "p", "prog")
		said := strings.Join(problems, "\n")
		// Every message about a task says where it was called.
		if strings.Contains(said, ", task `") && !calledAt.MatchString(said) {
			t.Error("no file and line:", said)
		}
		said = calledAt.ReplaceAllString(said, "$1")
		for _, want := range c.want {
			if !strings.Contains(said, want) {
				t.Errorf("want %q in:\n%s", want, said)
			}
		}
		if ir != nil && len(problems) > 0 {
			t.Error("a description of a flow with problems")
		}
	}
}

func TestWhatACompileRefusesOfAFlowAndItsOptions(t *testing.T) {
	scoped(t)
	bad := func(o Options) Task[struct{}, struct{}] {
		return NewTask("t_bad", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil }, o)
	}
	options := func(o Options) Flow {
		task := bad(o)
		return flowOf(func(g *Graph) { task.Call(g, nil) })
	}
	for _, c := range []struct {
		flow Flow
		want []string
	}{
		{options(Options{Retry: Retry{MaxAttempts: -1, Delay: -2, Backoff: 0.5, MaxDelay: -1}}),
			[]string{"max_attempts", "retry delay", "backoff", "retry max_delay"}},
		{options(Options{Retry: Retry{Backoff: math.Inf(1)}, Timeout: -1, Lease: time.Microsecond, Rule: "any"}),
			[]string{"backoff", "timeout must be", "lease must be", "rule must be"}},
		{options(Options{Limits: []LimitUse{testDB.Use(3), testDB.Use(0), {Limit{"db", 5}, 1}, {Limit{"", 0}, 1}}}),
			[]string{"needs 3 of limit `db`", "is named twice", "the weight", "capacities 2 and 5", "a limit's name"}},
		{Flow{Namespace: "two words", ID: "..", MaxActiveRuns: -1, MaxActiveTasks: -1, CatchUp: -2,
			Body: func(*Graph) {}},
			[]string{"the id must", "the namespace must", "max_active_runs", "max_active_tasks", "catch_up"}},
		{Flow{Namespace: "n", ID: "limits"}, []string{"no body"}},
		{Flow{Namespace: "n", ID: "s", Schedule: Cron("61 * * * *", "Europe/Nowhere"), Body: func(g *Graph) {
			Param[int](g, "n")
		}}, []string{"cron `61 * * * *`", "unknown time zone `Europe/Nowhere`", "needs a default"}},
		{Flow{Namespace: "n", ID: "s", Schedule: Every(time.Millisecond), Body: func(*Graph) {}},
			[]string{"between one second and ten years"}},
		{Flow{Namespace: "n", ID: "s", Schedule: Daily("25:00", ""), Body: func(*Graph) {}}, []string{"HH:MM"}},
		{Flow{Namespace: "n", ID: "s", Schedule: Daily("3:00", ""), Body: func(*Graph) {}},
			[]string{`Daily("3:00"): write the time as HH:MM, such as "03:00"`}},
		{Flow{Namespace: "n", ID: "s", Schedule: Daily("+3:00", ""), Body: func(*Graph) {}}, []string{"HH:MM"}},
		{Flow{Namespace: "n", ID: "s", Schedule: Every(time.Hour, time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)),
			Body: func(*Graph) {}}, []string{"anchor"}},
	} {
		_, _, problems := compile(c.flow, "p", "prog")
		said := strings.Join(problems, "\n")
		for _, want := range c.want {
			if !strings.Contains(said, want) {
				t.Errorf("want %q in:\n%s", want, said)
			}
		}
	}
}

// The grammar of the core's cron, with the cases of the core's and the Python SDK's tests.
func TestCronGrammar(t *testing.T) {
	for _, good := range []string{
		"* * * * *", "*/15 10-20/5 1,L 1-12 mon-fri", "5/10 22-2 l jan sun", "0 0 * * 5#3", "0 0 * DEC 7",
	} {
		if why := cronProblem(good); why != "" {
			t.Errorf("%q: %s", good, why)
		}
	}
	for _, bad := range []string{
		"", "@daily", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *",
		"* * * * 8", "*/0 * * * *", "*/128 * * * *", "1- * * * *", "* * * * mon#6", "a * * * *", "-1 * * * *",
		"+1 * * * *", "* * * * ,",
	} {
		if cronProblem(bad) == "" {
			t.Errorf("%q was taken", bad)
		}
	}
}

func TestCompileWritesTheFlowsAndTheirLimits(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	var said bytes.Buffer
	args := []string{"/x/prog", "ostro", "compile", "--out", out, "--program", "/opt/prog", "--pool", "p"}
	if status := run(args, []Flow{sample}, &said); status != 0 {
		t.Fatal(status, said.String())
	}
	written, err := os.ReadFile(filepath.Join(out, "sample.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(written), "{\n  \"catch_up\": \"latest\",\n  \"format\": 2,\n") ||
		!strings.HasSuffix(string(written), "}\n") || !strings.Contains(string(written), `\"/opt/prog\"`) {
		t.Errorf("%s", written)
	}
	limits, err := os.ReadFile(filepath.Join(out, "limits.json"))
	if err != nil || string(limits) != "{\n  \"db\": 2\n}\n" {
		t.Errorf("%q %v", limits, err)
	}
	// By default the command is the program's own file name, and the pool is `default`.
	short := filepath.Join(t.TempDir(), "out")
	if status := run([]string{"prog", "ostro", "compile", "--out", short}, []Flow{sample}, &said); status != 0 {
		t.Fatal(status, said.String())
	}
	written, _ = os.ReadFile(filepath.Join(short, "sample.json"))
	executable, _ := os.Executable()
	if !strings.Contains(string(written), `\"`+filepath.Base(executable)+`\", \"ostro\"`) ||
		!strings.Contains(string(written), `"pool": "default"`) {
		t.Errorf("%s", written)
	}
}

func TestCompileWritesNothingWhenItRefuses(t *testing.T) {
	scoped(t)
	broken := Flow{Namespace: "n", ID: "broken", Body: func(g *Graph) { tDouble.Call(g, nil) }}
	other := Flow{Namespace: "n", ID: "other", Body: func(g *Graph) {
		tAdd.Call(g, Args{"a": 1, "b": 1})
		NewTask("t_other", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil },
			Options{Limits: []LimitUse{{Limit{"db", 9}, 1}}}).Call(g, nil)
	}}
	for _, c := range []struct {
		flows []Flow
		args  []string
		want  string
	}{
		{[]Flow{sample, broken}, nil, "input `n`: it is not given: bind it in Args"},
		{[]Flow{sample, other}, nil, "limit `db` is declared with capacities"},
		{[]Flow{sample, sample}, nil, "flow `sample`: two flows have this id, or ids that differ only in case"},
		// One would take the other's file.
		{[]Flow{sample, {Namespace: "n", ID: "limits", Body: sample.Body}}, nil, "flow `limits`: the id is taken by the file of limit capacities"},
		{[]Flow{sample, {Namespace: "n", ID: "Limits", Body: sample.Body}}, nil, "the id is taken by the file of limit capacities"},
		{[]Flow{sample, {Namespace: "n", ID: strings.ToUpper(sample.ID), Body: sample.Body}}, nil, "two flows have this id"},
		{nil, nil, "there is no flow to compile"},
		{[]Flow{sample}, []string{"--program", "bin/prog"},
			"the program `bin/prog` is neither a name nor an absolute path without spaces, so no worker can list it in " +
				"OSTRO_COMMANDS"},
		{[]Flow{sample}, []string{"--program", "my prog"}, "without spaces"},
		{[]Flow{sample}, []string{"--program", ""}, "neither a name nor"},
		{[]Flow{sample}, []string{"--pool", ""}, "the pool must have 1 to 250 bytes and no zero character"},
	} {
		out := filepath.Join(t.TempDir(), "out")
		var said bytes.Buffer
		status := run(append([]string{"prog", "ostro", "compile", "--out", out}, c.args...), c.flows, &said)
		if status == 0 || strings.Count(said.String(), c.want) != 1 { // said once
			t.Errorf("%v %v: %d %s", c.args, c.want, status, said.String())
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Error("something was written", err)
		}
	}
}

func TestUsage(t *testing.T) {
	for _, args := range [][]string{
		{"prog"}, {"prog", "other"}, {"prog", "ostro"}, {"prog", "ostro", "compile"},
		{"prog", "ostro", "task"}, {"prog", "ostro", "task", "a", "b"}, {"prog", "ostro", "compile", "--what"},
	} {
		var said bytes.Buffer
		status := run(args, nil, &said)
		if status != 2 || !strings.Contains(said.String(), "ostro compile --out") ||
			!strings.Contains(said.String(), "runs one task; this is what a worker starts") {
			t.Errorf("%v: %d %s", args, status, said.String())
		}
	}
}

// there is what the variable says, or else the path in this repository, where `cargo build` and `uv sync` put things.
func there(t *testing.T, variable, otherwise string) string {
	t.Helper()
	if said := os.Getenv(variable); said != "" {
		return said
	}
	path, err := filepath.Abs(filepath.Join("../..", otherwise))
	if err != nil {
		t.Fatal(err)
	}
	return path
}

// lacking ends a test for want of something that has to be built first. CI has no such excuse: there it fails, so that
// it cannot pass by skipping.
func lacking(t *testing.T, format string, args ...any) {
	t.Helper()
	if os.Getenv("CI") == "true" {
		t.Fatalf(format, args...)
	}
	t.Skipf(format, args...)
}

// The repository's server and agent, in the directory that OSTRO_BIN names, as for Python's local run.
func programs(t *testing.T, names ...string) []string {
	t.Helper()
	directory := there(t, "OSTRO_BIN", "target/debug")
	var found []string
	for _, name := range names {
		path, err := exec.LookPath(filepath.Join(directory, name))
		if err != nil {
			lacking(t, "%v: build the server and the agent, or set OSTRO_BIN to the directory that has them", err)
		}
		found = append(found, path)
	}
	return found
}

func TestTheRealCheckerTakesEveryForm(t *testing.T) {
	server := programs(t, "ostro-server")[0]
	scheduled := func(name string, s Schedule, c CatchUp) Flow {
		return Flow{Namespace: "test", ID: name, Schedule: s, CatchUp: c, Body: func(g *Graph) {
			Param(g, "when", DateTime("2026-01-02T03:04:05+00:00"))
			Param[*int](g, "n", nil)
			tNone.Call(g, nil)
		}}
	}
	flows := []Flow{
		sample,
		scheduled("daily", Daily("03:30", ""), CatchUp(24*time.Hour)),
		scheduled("every", Every(5*time.Minute), CatchUpNone),
		scheduled("anchored", Every(time.Hour, time.Date(1969, 1, 1, 0, 0, 0, 0, time.UTC)), 0),
		scheduled("unscheduled", Schedule{}, 0),
	}
	out := filepath.Join(t.TempDir(), "out")
	var said bytes.Buffer
	if status := run([]string{"prog", "ostro", "compile", "--out", out}, flows, &said); status != 0 {
		t.Fatal(status, said.String())
	}
	var files []string
	for _, f := range flows {
		files = append(files, filepath.Join(out, f.ID+".json"))
	}
	if output, err := exec.Command(server, append([]string{"check-flow"}, files...)...).CombinedOutput(); err != nil {
		t.Fatalf("%s: %s", err, output)
	}
	// That it does check: the same description with a task waiting for itself.
	broken, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	broken = bytes.Replace(broken, []byte(`"after": []`), []byte(`"after": ["t_double"]`), 1)
	if err := os.WriteFile(files[0], broken, 0o600); err != nil {
		t.Fatal(err)
	}
	output, err := exec.Command(server, "check-flow", files[0]).CombinedOutput()
	if err == nil || !strings.Contains(string(output), "cycle") {
		t.Errorf("%v: %s", err, output)
	}
	for name, want := range map[string]string{"daily": `"window_ms": 86400000`, "every": `"ms": 300000`} {
		if written, _ := os.ReadFile(filepath.Join(out, name+".json")); !strings.Contains(string(written), want) {
			t.Errorf("%s is not in %s", want, written)
		}
	}
}

// scoped forgets, when the test ends, the tasks that it makes.
func scoped(t *testing.T) {
	before := maps.Clone(registry)
	t.Cleanup(func() { registry = before })
}

// A worker asks the program for a task by its name, whether or not a flow of the program calls it.
func TestTwoTasksOfOneNameAreRefused(t *testing.T) {
	scoped(t)
	for range 2 {
		NewTask("t_twin", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil })
	}
	var said bytes.Buffer
	status := run([]string{"prog", "ostro", "compile", "--out", filepath.Join(t.TempDir(), "out")}, []Flow{sample}, &said)
	want := "two tasks are named `t_twin`: a program runs a task by its name, so each needs its own\n"
	if status != 1 || said.String() != want {
		t.Errorf("%d %q", status, said.String())
	}
}

// Without time zone data this machine cannot tell a zone's name, and the server's check is left to say.
func TestATimeZoneIsLeftToTheServerWhereThereIsNoData(t *testing.T) {
	flow := Flow{Namespace: "n", ID: "s", Schedule: Cron("0 0 * * *", "Mars/Olympus"), Body: func(*Graph) {}}
	if _, _, problems := compile(flow, "p", "prog"); len(problems) != 1 || !strings.Contains(problems[0], "unknown time zone") {
		t.Error(problems)
	}
	here := zoneinfo
	t.Cleanup(func() { zoneinfo = here })
	zoneinfo = filepath.Join(t.TempDir(), "absent")
	if _, _, problems := compile(flow, "p", "prog"); problems != nil {
		t.Error(problems)
	}
}

type wide1 struct{ A, B, C, D, E, F, G, H, I, J int }
type wide2 struct{ A, B, C, D, E, F, G, H, I, J wide1 }
type wide3 struct{ A, B, C, D, E, F, G, H, I, J wide2 }

// The platform keeps no schema over 16,384 bytes, so a task with one is not published.
func TestASchemaTooLongIsRefused(t *testing.T) {
	scoped(t)
	huge := NewTask("t_huge", func(context.Context, struct{}) (Ref[wide3], error) { return Ref[wide3]{}, nil })
	_, _, problems := compile(flowOf(func(g *Graph) { huge.Call(g, nil) }), "p", "prog")
	if said := strings.Join(problems, "\n"); !strings.Contains(said, "more than the 16384") {
		t.Error(said)
	}
}

// A task that no flow here calls is run all the same, by a flow declared in Python say.
func TestATaskOfNoFlowIsCheckedToo(t *testing.T) {
	scoped(t)
	loose := NewTask("t_loose", func(context.Context, struct{ C chan int }) (struct{}, error) { return struct{}{}, nil })
	var said bytes.Buffer
	status := run([]string{"prog", "ostro", "compile", "--out", filepath.Join(t.TempDir(), "out")}, []Flow{sample}, &said)
	if want := "task `t_loose`, input `C`: `chan int` is not a supported type\n"; status != 1 || said.String() != want {
		t.Errorf("%d %q", status, said.String())
	}
	// And the same words when it runs, with no comma left over where the trouble is not one input's.
	out := NewTask("t_out", func(context.Context, struct{}) (chan int, error) { return nil, nil })
	_, err := out.Test(context.Background(), struct{}{})
	if want := "task `t_out`: the output: `chan int` is not a supported type"; err == nil || err.Error() != want {
		t.Error(err)
	}
	if _, err := loose.Test(context.Background(), struct{ C chan int }{}); err == nil ||
		!strings.HasPrefix(err.Error(), "task `t_loose`, input `C`: ") {
		t.Error(err)
	}
}

// Said at once, beside whatever else is wrong, with the flow and the task that disagree.
func TestALimitWithTwoCapacitiesIsSaidWithItsPlace(t *testing.T) {
	scoped(t)
	holds := func(name string, capacity int) Task[struct{}, struct{}] {
		return NewTask(name, func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil },
			Options{Limits: []LimitUse{{Limit{"x", capacity}, 1}}})
	}
	four, nine := holds("t_four", 4), holds("t_nine", 9)
	flows := []Flow{
		{Namespace: "n", ID: "first", Body: func(g *Graph) { four.Call(g, nil) }},
		{Namespace: "n", ID: "second", Body: func(g *Graph) {
			nine.Call(g, nil)
			tDouble.Call(g, nil)
		}},
	}
	var said bytes.Buffer
	run([]string{"prog", "ostro", "compile", "--out", filepath.Join(t.TempDir(), "out")}, flows, &said)
	got := calledAt.ReplaceAllString(said.String(), "$1")
	for _, want := range []string{
		"flow `second`, task `t_nine`: limit `x` is declared with capacities 4 and 9\n",
		"it is not given",
	} {
		if strings.Count(got, want) != 1 {
			t.Errorf("want %q in:\n%s", want, said.String())
		}
	}
}
