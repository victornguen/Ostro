package ostro

// Speed, measured and not asserted. SDK_GO_MEASURE=1 go test -run Measure -v -timeout 30m

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

type timed struct {
	run, task []float64 // milliseconds by the core's clock
}

func median(values []float64) float64 {
	sorted := slices.Sorted(slices.Values(values))
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
}

func TestMeasure(t *testing.T) {
	if os.Getenv("SDK_GO_MEASURE") == "" {
		t.Skip("set SDK_GO_MEASURE=1 to time tasks against Python's")
	}
	s := stand(t)
	program := build(t, "./testdata/bench")
	compiledGo, compiledPython := filepath.Join(t.TempDir(), "go"), filepath.Join(t.TempDir(), "python")
	command(t, environment(), program, "ostro", "compile", "--out", compiledGo, "--program", program, "--pool", "local")
	python := environment("SDK_GO_BENCH="+program, "PYTHONDONTWRITEBYTECODE=1",
		"PYTHONPATH="+filepath.Join(s.repository, "python")+":"+filepath.Join(s.repository, "sdk/go/testdata"))
	command(t, python, s.python, "-m", "ostro", "compile", "bench", "--image", "local", "--pool", "local", "--out",
		compiledPython)

	took := map[string]*timed{}
	var results []string
	once := func(t *testing.T, compiled, flow string, modules []string, named ...string) {
		facts := s.local(t, compiled, flow, program, modules, "SDK_GO_BENCH="+program)
		if end := facts[len(facts)-1]["end"]; end != "succeeded" {
			t.Fatal(flow, " ", end)
		}
		tasks := ids(t, compiled, flow)
		at := func(f fact) float64 { return f["at"].(float64) }
		for i, id := range named {
			label := flow
			if len(named) > 1 {
				label = id
			}
			if took[label] == nil {
				took[label] = &timed{}
			}
			done := of(facts, "task_succeeded", tasks, id)
			running := of(facts, "task_running", tasks, id)
			if len(done) != 1 || len(running) != 1 {
				t.Fatal(flow, id, done, running)
			}
			took[label].task = append(took[label].task, at(done[0])-at(running[0]))
			if i == 0 {
				took[label].run = append(took[label].run, at(facts[len(facts)-1])-at(facts[0]))
			}
			if outputs := done[0]["outputs"].([]any); len(outputs) > 0 {
				results = append(results, fmt.Sprintf("%s=%v", id, outputs[0].(map[string]any)["value"]))
			}
		}
		if flow == "rows" {
			made := value(t, facts, tasks, "make_rows")["ref"].(map[string]any)
			t.Log("the table has", made["size"], "bytes")
		}
	}
	const runs = 20
	for i := range runs {
		t.Run("noop-"+strconv.Itoa(i), func(t *testing.T) {
			once(t, compiledPython, "py_noop", []string{"bench"}, "noop")
			once(t, compiledGo, "go_noop", nil, "noop")
		})
	}
	for i := range runs {
		t.Run("squares-"+strconv.Itoa(i), func(t *testing.T) {
			once(t, compiledPython, "py_squares", []string{"bench"}, "squares")
			once(t, compiledGo, "go_squares", nil, "squares")
		})
	}
	for i := range 5 {
		t.Run("rows-"+strconv.Itoa(i), func(t *testing.T) {
			once(t, compiledPython, "rows", []string{"bench"}, "sum_python", "sum_go")
		})
	}
	for _, label := range []string{"py_noop", "go_noop", "py_squares", "go_squares", "sum_python", "sum_go"} {
		if found := took[label]; found != nil {
			t.Logf("%-11s task ms: median %.1f, raw %v", label, median(found.task), found.task)
			if len(found.run) > 0 {
				t.Logf("%-11s run  ms: median %.1f, raw %v", label, median(found.run), found.run)
			}
		}
	}
	t.Log("outputs seen:", slices.Compact(slices.Sorted(slices.Values(results))))
}
