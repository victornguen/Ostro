package ostro

// Runs compiled flows on this machine with the real server and agent, as `python -m ostro run` does: the core on a
// journal in memory, one worker, and its runner host, which starts the command tasks.

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type fact = map[string]any

type bench struct {
	server, agent, python string
	repository            string
}

// stand is what a run needs: the two programs that OSTRO_BIN holds, and the Python with which the runner host runs.
func stand(t *testing.T) bench {
	t.Helper()
	found := programs(t, "ostro-server", "ostro-agent")
	python := there(t, "OSTRO_TEST_PYTHON", "python/.venv/bin/python")
	if _, err := os.Stat(python); err != nil {
		lacking(t, "%v: run `uv sync` in python/, or set OSTRO_TEST_PYTHON to the runner host's Python", err)
	}
	repository, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return bench{found[0], found[1], python, repository}
}

// environment is the developer's own, but for the settings of a worker or a server that may be in it.
func environment(extra ...string) []string {
	var kept []string
	for _, setting := range os.Environ() {
		if !strings.HasPrefix(setting, "OSTRO_") {
			kept = append(kept, setting)
		}
	}
	return append(kept, extra...)
}

type child struct {
	command *exec.Cmd
	stdin   io.Closer
	ended   chan error
}

// start starts a program in a session of its own, with a pipe as its input: its end is what stops it.
func start(t *testing.T, command *exec.Cmd) child {
	t.Helper()
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	return child{command: command, stdin: stdin, ended: make(chan error, 1)}
}

// stop ends a child that this test started: by the end of its input, and after `wait` by killing its group.
func (c child) stop(t *testing.T, wait time.Duration) {
	c.stdin.Close()
	go func() { c.ended <- c.command.Wait() }()
	select {
	case <-c.ended:
	case <-time.After(wait):
		t.Errorf("%s did not stop in %s and is killed", c.command.Path, wait)
		syscall.Kill(-c.command.Process.Pid, syscall.SIGKILL)
		<-c.ended
	}
}

// local runs the flow `flow` of the compiled directory once with its default parameters, and gives the facts that the
// core committed. modules are what the runner host imports, for the Python tasks of a flow.
func (s bench) local(t *testing.T, compiled, flow, commands string, modules []string, env ...string) []fact {
	t.Helper()
	// Not t.TempDir: a socket's path has room for about 100 bytes.
	temporary, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	directory, err := os.MkdirTemp(temporary, "ostro-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(directory) })
	if err := os.CopyFS(filepath.Join(directory, "ir"), os.DirFS(compiled)); err != nil {
		t.Fatal(err)
	}
	request := filepath.Join(directory, "request.json")
	if err := os.WriteFile(request, []byte(`{"params":{},"partition":null}`), 0o600); err != nil {
		t.Fatal(err)
	}
	open := func(name string) *os.File {
		file, err := os.Create(filepath.Join(directory, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { file.Close() })
		return file
	}
	// Registered first, so that it runs after both programs have stopped and before the directory goes.
	t.Cleanup(func() {
		if t.Failed() {
			logs, _ := filepath.Glob(filepath.Join(directory, "a", "logs", "*"))
			for _, log := range append(logs, filepath.Join(directory, "core.log"), filepath.Join(directory, "worker.log"),
				filepath.Join(directory, "a", "processes")) {
				data, _ := os.ReadFile(log)
				t.Logf("== %s\n%s", filepath.Base(log), data)
			}
		}
	})

	core := exec.Command(s.server, "local", filepath.Join(directory, "ir"), flow, request)
	core.Env = environment("RUST_LIB_BACKTRACE=0")
	core.Stderr = open("core.log")
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	core.Stdout = write
	server := start(t, core)
	write.Close()
	t.Cleanup(func() { server.stop(t, 20*time.Second); read.Close() })

	lines := make(chan []byte, 1000)
	go func() {
		scanner := bufio.NewScanner(read)
		scanner.Buffer(nil, 1<<24)
		for scanner.Scan() {
			lines <- []byte(scanner.Text())
		}
		close(lines)
	}()
	deadline := time.After(5 * time.Minute) // against a hang, and no measure of speed
	next := func() map[string]any {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatal("the core ended before the run did")
			}
			var said map[string]any
			if err := json.Unmarshal(line, &said); err != nil {
				t.Fatalf("%s: %s", err, line)
			}
			return said
		case <-deadline:
			t.Fatal("the run was not over in 5 minutes")
		}
		return nil
	}
	address, _ := next()["listening"].(string)

	worker := exec.Command(s.agent, append([]string{s.python, "-m", "ostro.runner"}, modules...)...)
	worker.Env = environment(append([]string{
		"OSTRO_AGENT=local", "OSTRO_AGENT_DIR=" + filepath.Join(directory, "a"), "OSTRO_SERVERS=" + address,
		"OSTRO_POOL=local", "OSTRO_KEEP_LOGS=yes", "OSTRO_STOP_WITH_STDIN=yes", "OSTRO_LOCAL_STORAGE=yes",
		"OSTRO_COMMANDS=" + commands, "PYTHONDONTWRITEBYTECODE=1",
		"PYTHONPATH=" + filepath.Join(s.repository, "python") + ":" + filepath.Join(s.repository, "sdk/go/testdata"),
	}, env...)...)
	worker.Stderr = open("worker.log")
	agent := start(t, worker)
	t.Cleanup(func() { agent.stop(t, 40*time.Second) })

	var facts []fact
	for {
		if said, ok := next()["fact"].(map[string]any); ok {
			facts = append(facts, said)
			if said["kind"] == "run_finished" {
				return facts
			}
		}
	}
}

// ids are the task ids of a compiled flow: a fact names a task by its place among them.
func ids(t *testing.T, compiled, flow string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(compiled, flow+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var ir struct{ Tasks []struct{ ID string } }
	if err := json.Unmarshal(data, &ir); err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, task := range ir.Tasks {
		found = append(found, task.ID)
	}
	return found
}

// of are the facts of one kind about one task.
func of(facts []fact, kind string, tasks []string, id string) []fact {
	var found []fact
	for _, f := range facts {
		if f["kind"] != kind {
			continue
		}
		task, ok := f["task"].(float64)
		if token, has := f["token"].(map[string]any); has {
			task, ok = token["task"].(float64)
		}
		if ok && tasks[int(task)] == id {
			found = append(found, f)
		}
	}
	return found
}

func value(t *testing.T, facts []fact, tasks []string, id string) map[string]any {
	t.Helper()
	done := of(facts, "task_succeeded", tasks, id)
	if len(done) != 1 {
		t.Fatalf("%s succeeded %d times", id, len(done))
	}
	return done[0]["outputs"].([]any)[0].(map[string]any)["value"].(map[string]any)
}

// build builds the example and gives the path of the program.
func build(t *testing.T, source string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "program")
	if output, err := exec.Command("go", "build", "-o", program, source).CombinedOutput(); err != nil {
		t.Fatalf("%s: %s", err, output)
	}
	return program
}

func command(t *testing.T, env []string, name string, args ...string) {
	t.Helper()
	run := exec.Command(name, args...)
	run.Env = env
	if output, err := run.CombinedOutput(); err != nil {
		t.Fatalf("%s: %s", err, output)
	}
}

func TestTheExampleRunsOnTheRealServerAndAgent(t *testing.T) {
	s := stand(t)
	program := build(t, "./example")
	compiled := filepath.Join(t.TempDir(), "compiled")
	command(t, environment(), program, "ostro", "compile", "--out", compiled, "--program", program, "--pool", "local")

	facts := s.local(t, compiled, "orders_go", program, nil)
	tasks := ids(t, compiled, "orders_go")
	if end := facts[len(facts)-1]["end"]; end != "succeeded" {
		t.Fatal("the run ", end)
	}
	if got := value(t, facts, tasks, "report")["inline"]; got != "2026-01-01: 1000 orders, 125125.00" {
		t.Error(got)
	}
	if _, byReference := value(t, facts, tasks, "extract")["ref"]; !byReference {
		t.Error("the table travelled inline")
	}
	// revenue failed once and was tried again.
	failed := of(facts, "task_failed", tasks, "revenue")
	if len(failed) != 1 || failed[0]["retry_at"] == nil || len(of(facts, "task_assigned", tasks, "revenue")) != 2 {
		t.Error(failed, of(facts, "task_assigned", tasks, "revenue"))
	}
}

func TestAPythonTaskAndAGoTaskReadEachOthersTables(t *testing.T) {
	s := stand(t)
	program := build(t, "./example")
	compiled := filepath.Join(t.TempDir(), "compiled")
	env := environment("SDK_GO_EXAMPLE="+program, "PYTHONDONTWRITEBYTECODE=1",
		"PYTHONPATH="+filepath.Join(s.repository, "python")+":"+filepath.Join(s.repository, "sdk/go/testdata"))
	command(t, env, s.python, "-m", "ostro", "compile", "mixed", "--image", "local", "--pool", "local", "--out",
		compiled)

	facts := s.local(t, compiled, "mixed", program, []string{"mixed"}, "SDK_GO_EXAMPLE="+program)
	if end := facts[len(facts)-1]["end"]; end != "succeeded" {
		t.Fatal("the run ", end)
	}
	got := value(t, facts, ids(t, compiled, "mixed"), "compare")["inline"]
	if got != "go read 1000 125125.0, python read 1000 125125.0" {
		t.Error(got)
	}
}
