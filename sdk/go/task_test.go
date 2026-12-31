package ostro

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type everyInput struct {
	N     int               `json:"n"`
	S     string            `json:"s"`
	B     bool              `json:"b"`
	F     float64           `json:"f"`
	L     []int             `json:"l"`
	R     order             `json:"r"`
	O     *int              `json:"o"`
	M     map[string]any    `json:"m"`
	Big   Ref[[]string]     `json:"big"`
	Rows  Ref[Table[order]] `json:"rows"`
	Extra Date              `json:"extra"`
}

type rows struct {
	Rows Ref[Table[order]] `json:"rows"`
}

type twoTables struct {
	Rows Ref[Table[order]] `json:"rows"`
	More Ref[Table[order]] `json:"more"`
}

type size struct {
	Size int `json:"size"`
}

var (
	cEvery = NewTask("c_every", func(_ context.Context, in everyInput) (string, error) {
		var ids []int
		for row, err := range in.Rows.V {
			if err != nil {
				return "", err
			}
			ids = append(ids, row.ID)
		}
		return fmt.Sprintf("%d %s %t %g %v %d/%s %v %v %v %v %s",
			in.N, in.S, in.B, in.F, in.L, in.R.ID, in.R.Day, in.O, in.M["k"], in.Big.V, ids, in.Extra), nil
	})
	cFail  = NewTask("c_fail", func(context.Context, struct{}) (int, error) { return 0, errors.New("boom\nsecond") })
	cPanic = NewTask("c_panic", func(context.Context, struct{}) (int, error) { panic("oh no") })
	cWho   = NewTask("c_who", func(ctx context.Context, _ struct{}) (string, error) {
		c := FromContext(ctx)
		return fmt.Sprintf("%d %s %q", c.Attempt, c.IdempotencyKey, c.Partition), nil
	})
	cRef = NewTask("c_ref", func(_ context.Context, in size) (Ref[[]int], error) {
		var numbers []int
		for i := range in.Size {
			numbers = append(numbers, i)
		}
		return Ref[[]int]{numbers}, nil
	})
	cLong = NewTask("c_long", func(_ context.Context, in size) (string, error) {
		return strings.Repeat("x", in.Size), nil
	})
	cRows = NewTask("c_rows", func(_ context.Context, in rows) (Ref[Table[order]], error) {
		return Ref[Table[order]]{func(yield func(order, error) bool) {
			for row, err := range in.Rows.V {
				row.Amount *= 2
				if !yield(row, err) {
					return
				}
			}
		}}, nil
	})
	// Ignores what its rows say, as a task written without care does.
	cBlind = NewTask("c_blind", func(_ context.Context, in rows) (int, error) {
		n := 0
		for range in.Rows.V {
			n++
		}
		return n, nil
	})
	// Reads two tables at once, as a task may.
	cBoth = NewTask("c_both", func(_ context.Context, in twoTables) (int, error) {
		var group sync.WaitGroup
		for _, table := range []Table[order]{in.Rows.V, in.More.V} {
			group.Go(func() {
				for range table {
				}
			})
		}
		group.Wait()
		return 0, nil
	})
	cNil = NewTask("c_nil", func(context.Context, struct{}) (Ref[Table[order]], error) {
		return Ref[Table[order]]{}, nil
	})
	cNone  = NewTask("c_none", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil })
	cDates = NewTask("c_date", func(context.Context, struct{}) (Date, error) { return "tomorrow", nil })
)

const orderColumns = `{"amount":{"kind":"float"},"day":{"kind":"date"},` +
	`"note":{"kind":"optional","of":{"kind":"str"}},"order_id":{"kind":"int"}}`

// What the runner writes for an input by reference: the bytes, and beside them what is known of them.
func byReference(codec, typ, data string) map[string]string {
	return map[string]string{
		"": data,
		".ref.json": `{"uri":"local://x","version_id":"1","checksum":"etag:1","size":1,"schema":{"codec":"` + codec +
			`","type":` + typ + `}}`,
	}
}

// attempt runs `ostro task name` as the runner would, on the files of in/, and gives what it wrote.
func attempt(t *testing.T, name string, inputs map[string]string) (status int, said, manifest, file string) {
	t.Helper()
	directory := t.TempDir()
	in, out := filepath.Join(directory, "in"), filepath.Join(directory, "out")
	for _, d := range []string{in, out} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for file, content := range inputs {
		if err := os.WriteFile(filepath.Join(in, file), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("OSTRO_IN", in)
	t.Setenv("OSTRO_OUT", out)
	var stderr bytes.Buffer
	status = run([]string{"prog", "ostro", "task", name}, nil, &stderr)
	written, _ := os.ReadFile(filepath.Join(out, "manifest.json"))
	stored, _ := os.ReadFile(filepath.Join(out, "return"))
	return status, stderr.String(), string(written), string(stored)
}

func asWorker(t *testing.T) {
	t.Setenv("OSTRO_CONTRACT", "1")
	t.Setenv("OSTRO_ATTEMPT", "2")
	t.Setenv("OSTRO_IDEMPOTENCY_KEY", "flow/key/0/task")
	os.Unsetenv("OSTRO_PARTITION")
}

func withRef(inputs map[string]string, name string, ref map[string]string) map[string]string {
	for suffix, content := range ref {
		inputs[name+suffix] = content
	}
	return inputs
}

func lastLine(text string) string {
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	return lines[len(lines)-1]
}

func TestEachKindOfInputIsRead(t *testing.T) {
	asWorker(t)
	inputs := map[string]string{
		"n.json": `7`, "s.json": `"<é>"`, "b.json": `true`, "f.json": `2`, "l.json": `[1,2]`,
		"r.json": `{"order_id":4,"day":"2026-01-02","amount":1,"unknown":0}`, "o.json": `null`,
		"m.json": `{"k":[1]}`, "extra.json": `"2026-12-31"`,
		// What a later runner may add keeps the number of the contract.
		"later.json": `{}`, "later": "x",
	}
	withRef(inputs, "big", byReference("json", `{"kind":"list","item":{"kind":"str"}}`, `["a","b"]`))
	withRef(inputs, "rows", byReference("jsonl", `{"kind":"table","columns":`+orderColumns+`}`,
		`{"order_id":1,"day":"2026-01-02","amount":1}`+"\n"+`{"order_id":2,"day":"2026-01-02","amount":2}`+"\n"))
	status, said, manifest, _ := attempt(t, "c_every", inputs)
	want := `{"outputs":{"return":{"value":"7 <é> true 2 [1 2] 4/2026-01-02 <nil> [1] [a b] [1 2] 2026-12-31"}}}`
	if status != 0 || manifest != want {
		t.Errorf("%d %s\n%s\nwant %s", status, said, manifest, want)
	}
}

func TestEachKindOfOutputIsWritten(t *testing.T) {
	asWorker(t)
	row := `{"order_id":1,"day":"2026-01-02","amount":0.5,"note":"<é>"}` + "\n"
	for _, c := range []struct {
		task           string
		inputs         map[string]string
		manifest, file string
	}{
		{"c_who", nil, `{"outputs":{"return":{"value":"2 flow/key/0/task \"\""}}}`, ""},
		{"c_ref", map[string]string{"size.json": "3"}, `{"outputs":{"return":{"file":"return",` +
			`"schema":{"codec":"json","type":{"item":{"kind":"int"},"kind":"list"}}}}}`, `[0,1,2]`},
		{"c_ref", map[string]string{"size.json": "0"}, `{"outputs":{"return":{"file":"return",` +
			`"schema":{"codec":"json","type":{"item":{"kind":"int"},"kind":"list"}}}}}`, `[]`},
		{"c_rows", withRef(map[string]string{}, "rows",
			byReference("jsonl", `{"kind":"table","columns":`+orderColumns+`}`,
				strings.Replace(row, "0.5", "0.25", 1))),
			`{"outputs":{"return":{"file":"return","schema":{"codec":"jsonl","type":` +
				`{"columns":` + orderColumns + `,"kind":"table"}}}}}`, row},
		{"c_none", nil, "", ""},
	} {
		status, said, manifest, file := attempt(t, c.task, c.inputs)
		if status != 0 || manifest != c.manifest || file != c.file {
			t.Errorf("%s: %d %s\n%s\n%q", c.task, status, said, manifest, file)
		}
	}
}

func TestAFailureSaysWhyInItsLastLine(t *testing.T) {
	asWorker(t)
	columns := `{"kind":"table","columns":` + orderColumns + `}`
	table := func(codec, typ, data string) map[string]string {
		return withRef(map[string]string{}, "rows", byReference(codec, typ, data))
	}
	good := `{"order_id":1,"day":"2026-01-02","amount":1}` + "\n"
	for _, c := range []struct {
		task   string
		inputs map[string]string
		want   string
	}{
		{"c_fail", nil, "boom second"},
		{"c_panic", nil, "the task panicked: oh no"},
		{"c_nil", nil, "the table is nil"},
		{"c_date", nil, "the return value: expected a date as 2026-12-31, got '"},
		{"c_long", map[string]string{"size.json": "4095"},
			"the return value is 4097 bytes of JSON, more than the 4096 a value may have inline: " +
				"declare it ostro.Ref[..] to pass it through storage"},
		{"c_ref", nil, "input `size`: it is not in $OSTRO_IN"},
		{"c_ref", map[string]string{"size.json": `null`}, "input `size`: expected int, got null"},
		{"c_ref", map[string]string{"size.json": `"3"`}, "input `size`: expected int, got str"},
		{"c_ref", withRef(map[string]string{}, "size", byReference("json", `{"kind":"int"}`, `3`)),
			"input `size` is passed by reference, but its field is not Ref[..]"},
		{"c_rows", map[string]string{"rows.json": `null`},
			"input `rows` is empty: the task before it gave nothing, and a Ref[..] input cannot be a pointer"},
		{"c_rows", map[string]string{"rows.json": `[]`}, "input `rows` is declared Ref[..] but came inline"},
		{"c_rows", table("jsonl", `{"kind":"table","columns":{"order_id":{"kind":"int"}}}`, good),
			"input `rows` was stored as a type its field does not accept: column `amount` is missing"},
		{"c_rows", table("json", columns, good), "input `rows`: its stored schema does not parse"},
		{"c_rows", table("csv", columns, good), "input `rows` is stored as `csv`, a codec this program cannot read"},
		{"c_rows", table("jsonl", `7`, good), "input `rows`: its stored schema does not parse"},
		{"c_rows", map[string]string{"rows": "", "rows.ref.json": "no"}, "input `rows`: its reference does not parse"},
		{"c_rows", table("jsonl", columns, good+`{"day":"2026-01-02","amount":1}`+"\n"),
			"input `rows`, row 1: field `order_id` is missing"},
		{"c_blind", table("jsonl", columns, "nonsense\n"+good), "input `rows`, row 0: it is not JSON"},
		{"c_both", withRef(table("jsonl", columns, "no\n"), "more", byReference("jsonl", columns, "no\n")),
			"row 0: it is not JSON"},
		{"nobody", nil, "this program has no task named `nobody`"},
	} {
		status, said, manifest, _ := attempt(t, c.task, c.inputs)
		if status != 1 || manifest != "" || !strings.Contains(lastLine(said), c.want) {
			t.Errorf("%s: %d %q, want %q", c.task, status, lastLine(said), c.want)
		}
	}
	// What led to a panic is above its line.
	if _, said, _, _ := attempt(t, "c_panic", nil); !strings.Contains(said, "task_test.go") {
		t.Error(said)
	}
}

func TestAnUnknownContractIsRefused(t *testing.T) {
	for _, c := range []struct{ number, want string }{
		{"", "OSTRO_CONTRACT is not set: `ostro task` is how a worker runs a task"},
		{"2", "this program speaks contract 1 of command tasks, and the worker says OSTRO_CONTRACT=2: build it with an " +
			"SDK that speaks the worker's"},
	} {
		asWorker(t)
		t.Setenv("OSTRO_CONTRACT", c.number)
		if c.number == "" {
			os.Unsetenv("OSTRO_CONTRACT")
		}
		status, said, manifest, _ := attempt(t, "c_who", nil)
		if status == 0 || manifest != "" || !strings.Contains(lastLine(said), c.want) {
			t.Error(status, said, manifest)
		}
	}
}

func TestOneTaskRunsWithoutAServer(t *testing.T) {
	ctx := context.Background()
	if got, err := tAdd.Test(ctx, pair{1, 2}); err != nil || got != 3 {
		t.Error(got, err)
	}
	given := WithContext(ctx, Context{Attempt: 3, IdempotencyKey: "k", Partition: "2026-01-02"})
	if got, err := cWho.Test(given, struct{}{}); err != nil || got != `3 k "2026-01-02"` {
		t.Error(got, err)
	}
	if got, err := cWho.Test(ctx, struct{}{}); err != nil || got != `1 test ""` {
		t.Error(got, err)
	}
	numbers, err := cRef.Test(ctx, size{2000})
	if err != nil || len(numbers.V) != 2000 {
		t.Error(len(numbers.V), err)
	}
	doubled, err := cRows.Test(ctx, rows{Ref[Table[order]]{Rows([]order{{ID: 1, Day: "2026-01-02", Amount: 2}})}})
	if err != nil {
		t.Fatal(err)
	}
	var got []order
	for row, err := range doubled.V {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if len(got) != 1 || got[0].Amount != 4 {
		t.Error(got)
	}
	if _, err := cNone.Test(ctx, struct{}{}); err != nil {
		t.Error(err)
	}
	// What a worker would refuse, this refuses: a value too long to travel inline.
	for _, c := range []struct {
		err  error
		want string
	}{
		{errOf(cFail.Test(ctx, struct{}{})), "boom"},
		{errOf(cPanic.Test(ctx, struct{}{})), "the task panicked: oh no"},
		{errOf(cLong.Test(ctx, size{5000})), "declare it ostro.Ref[..]"},
		{errOf(cRows.Test(ctx, rows{})), "input `rows`"},
	} {
		if c.err == nil || !strings.Contains(c.err.Error(), c.want) {
			t.Error(c.err, c.want)
		}
	}
}

func errOf[T any](_ T, err error) error { return err }

func TestARunsPartitionReachesTheTask(t *testing.T) {
	asWorker(t)
	t.Setenv("OSTRO_PARTITION", "2026-01-02")
	status, said, manifest, _ := attempt(t, "c_who", nil)
	if want := `{"outputs":{"return":{"value":"2 flow/key/0/task \"2026-01-02\""}}}`; status != 0 || manifest != want {
		t.Error(status, said, manifest)
	}
}

// What a task printed with no newline at its end does not become part of the reason's line.
func TestTheReasonIsALineOfItsOwn(t *testing.T) {
	asWorker(t)
	directory := t.TempDir()
	t.Setenv("OSTRO_IN", directory)
	t.Setenv("OSTRO_OUT", directory)
	said := bytes.NewBufferString("progress 50%")
	run([]string{"prog", "ostro", "task", "c_fail"}, nil, said)
	if got := lastLine(said.String()); got != "boom second" {
		t.Errorf("%q", got)
	}
}

// Each variable a worker sets is required: without its key a task could not tell a retry from new work.
func TestAMissingOrWrongVariableIsNamed(t *testing.T) {
	const unset = "(unset)"
	for _, c := range []struct{ name, value, want string }{
		{"OSTRO_IN", unset, "OSTRO_IN is not set"},
		{"OSTRO_OUT", unset, "OSTRO_OUT is not set"},
		{"OSTRO_ATTEMPT", unset, "OSTRO_ATTEMPT is not set"},
		{"OSTRO_ATTEMPT", "-1", "OSTRO_ATTEMPT is not a number"},
		{"OSTRO_ATTEMPT", "two", "OSTRO_ATTEMPT is not a number"},
		{"OSTRO_IDEMPOTENCY_KEY", unset, "OSTRO_IDEMPOTENCY_KEY is not set"},
	} {
		asWorker(t)
		directory := t.TempDir()
		t.Setenv("OSTRO_IN", directory)
		t.Setenv("OSTRO_OUT", directory)
		t.Setenv(c.name, c.value)
		if c.value == unset {
			os.Unsetenv(c.name)
		}
		var said bytes.Buffer
		status := run([]string{"prog", "ostro", "task", "c_who"}, nil, &said)
		if status != 1 || lastLine(said.String()) != c.want {
			t.Errorf("%s=%s: %d %q", c.name, c.value, status, said.String())
		}
	}
}
