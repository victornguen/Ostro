package ostro

// The task side of contract 1 (ADR 0020 of the platform): a program is run as a command in a directory with in/ and
// out/. An inline input x is in/x.json; one by reference is in/x, the stored bytes, beside in/x.ref.json. The program
// writes out/manifest.json and the files it names, and exits 0.

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"sync/atomic"
)

const (
	contract = "1" // the number of the arrangement of directories, files and variables that this is written for
	manifest = "manifest.json"
)

// verdict is the first input row that could not be read: it fails the attempt though the task went on. A task may
// read its tables from goroutines of its own.
type verdict = atomic.Pointer[error]

// Test runs the task's function once, as a worker would but with no server: the inputs and the output pass through
// files in a temporary directory, so that what a worker would refuse is refused here too. The function sees attempt
// 1 with the idempotency key "test", unless ctx has another from WithContext.
func (t Task[In, Out]) Test(ctx context.Context, in In) (Out, error) {
	var out Out
	sig, bad := signatureOf(t.spec)
	if len(bad) > 0 {
		return out, fmt.Errorf("%s: %s", bad[0].in("task `"+t.spec.name+"`"), bad[0].why)
	}
	directory, err := os.MkdirTemp("", "ostro-task-")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(directory)
	inside, outside := filepath.Join(directory, "in"), filepath.Join(directory, "out")
	for _, d := range []string{inside, outside} {
		if err := os.Mkdir(d, 0o700); err != nil {
			return out, err
		}
	}
	value := reflect.ValueOf(&in).Elem()
	for _, input := range sig.inputs {
		written := filepath.Join(inside, input.name)
		data, err := write(written, input.typed, value.Field(input.index).Interface())
		if err == nil && input.typed.inline {
			err = os.WriteFile(written+".json", data, 0o600)
		} else if err == nil {
			// What the runner writes beside the bytes, as far as this SDK reads it.
			if data, err = marshal(map[string]any{"schema": schemaOf(input.typed)}); err == nil {
				err = os.WriteFile(written+".ref.json", data, 0o600)
			}
		}
		if err != nil {
			return out, fmt.Errorf("input `%s`: %w", input.name, err)
		}
	}
	if FromContext(ctx) == (Context{}) {
		ctx = WithContext(ctx, Context{Attempt: 1, IdempotencyKey: "test"})
	}
	inline, err := execute(ctx, t.spec, sig, inside, outside, os.Stderr)
	if err != nil || sig.output == nil {
		return out, err
	}
	if sig.output.inline {
		return out, decode(sig.output.desc, inline, &out)
	}
	data, err := os.ReadFile(filepath.Join(outside, output))
	if err != nil {
		return out, err
	}
	var unread verdict
	open := func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(data)), nil }
	err = read(open, *sig.output, output, &out, &unread)
	return out, err
}

// runTask is `ostro task name`: one attempt, from what the worker put in $OSTRO_IN to what it takes from $OSTRO_OUT.
func runTask(name string, log io.Writer) error {
	switch number, set := os.LookupEnv("OSTRO_CONTRACT"); {
	case !set:
		return errors.New("OSTRO_CONTRACT is not set: `ostro task` is how a worker runs a task")
	case number != contract:
		return fmt.Errorf("this program speaks contract %s of command tasks, and the worker says OSTRO_CONTRACT=%s: "+
			"build it with an SDK that speaks the worker's", contract, number)
	}
	found := registry[name]
	if len(found) != 1 {
		if len(found) == 0 {
			return fmt.Errorf("this program has no task named `%s`", name)
		}
		return errors.New(twins(name))
	}
	// Each is required: without its key, say, a task could not tell a retry from new work.
	var set [4]string
	for i, variable := range []string{"OSTRO_IN", "OSTRO_OUT", "OSTRO_ATTEMPT", "OSTRO_IDEMPOTENCY_KEY"} {
		value, ok := os.LookupEnv(variable)
		if !ok {
			return fmt.Errorf("%s is not set", variable)
		}
		set[i] = value
	}
	inside, outside, key := set[0], set[1], set[3]
	attempt, err := strconv.ParseUint(set[2], 10, 32)
	if err != nil {
		return errors.New("OSTRO_ATTEMPT is not a number")
	}
	sig, bad := signatureOf(found[0])
	if len(bad) > 0 {
		return fmt.Errorf("%s: %s", bad[0].in("task `"+name+"`"), bad[0].why)
	}
	ctx := WithContext(context.Background(), Context{
		Attempt: int(attempt), IdempotencyKey: key, Partition: os.Getenv("OSTRO_PARTITION"),
	})
	inline, err := execute(ctx, found[0], sig, inside, outside, log)
	if err != nil || sig.output == nil {
		return err
	}
	var written []byte
	if sig.output.inline {
		written = slices.Concat([]byte(`{"outputs":{"return":{"value":`), inline, []byte(`}}}`))
	} else {
		of, err := marshal(schemaOf(*sig.output))
		if err != nil {
			return err
		}
		written = slices.Concat([]byte(`{"outputs":{"return":{"file":"return","schema":`), of, []byte(`}}}`))
	}
	return os.WriteFile(filepath.Join(outside, manifest), written, 0o600)
}

// execute reads the inputs from inside, calls the task and writes its output: an inline one is returned, one by
// reference is the file `return` in outside. A panic of the task's is its error, with the stack written to log.
func execute(
	ctx context.Context, s *spec, sig signature, inside, outside string, log io.Writer,
) (data []byte, err error) {
	var unread verdict
	defer func() {
		if p := recover(); p != nil {
			log.Write(debug.Stack())
			err = fmt.Errorf("the task panicked: %v", p)
		}
		if first := unread.Load(); first != nil {
			err = *first
		}
	}()
	value, err := s.call(ctx, func(in reflect.Value) error { return readInputs(sig, inside, in, &unread) })
	if err != nil || sig.output == nil {
		return nil, err
	}
	data, err = write(filepath.Join(outside, output), *sig.output, value)
	if err != nil {
		return nil, fmt.Errorf("the return value: %w", err)
	}
	if sig.output.inline && len(data) > inline {
		return nil, fmt.Errorf("the return value is %d bytes of JSON, more than the %d a value may have inline: "+
			"declare it ostro.Ref[..] to pass it through storage", len(data), inline)
	}
	return data, nil
}

// write writes a value of type t: an inline one is returned as JSON, one by reference goes to the file at path.
func write(path string, t typed, value any) ([]byte, error) {
	if t.inline {
		return encodeValue(t.desc, value)
	}
	value = value.(interface{ held() any }).held()
	if kindOf(t.desc) != "table" {
		data, err := encodeValue(t.desc, value)
		if err != nil {
			return nil, err
		}
		return nil, os.WriteFile(path, data, 0o600)
	}
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	out := bufio.NewWriterSize(file, 1<<16)
	row := desc{"kind": "record", "fields": t.desc["columns"]}
	number := 0
	var failed error
	there := value.(interface {
		each(func(any, error) bool) bool
	}).each(func(item any, err error) bool {
		var data []byte
		if failed = err; err == nil {
			if data, failed = encodeValue(row, item); failed != nil {
				failed = fmt.Errorf("row %d: %w", number, failed)
			}
		}
		if failed == nil {
			// A writer keeps its first error: Flush below says it.
			out.Write(data)
			out.WriteByte('\n')
			number++
		}
		return failed == nil
	})
	switch {
	case !there:
		return nil, errors.New("the table is nil")
	case failed != nil:
		return nil, failed
	}
	return nil, errors.Join(out.Flush(), file.Close())
}

func readInputs(sig signature, inside string, in reflect.Value, unread *verdict) error {
	// A file that is not one of the task's inputs is left alone: a later runner may add some under this contract.
	for _, input := range sig.inputs {
		if err := readInput(inside, input, in.Field(input.index).Addr().Interface(), unread); err != nil {
			return err
		}
	}
	return nil
}

// readInput reads one input into the field that target points to.
func readInput(inside string, input inputType, target any, unread *verdict) error {
	name := input.name
	path := filepath.Join(inside, name)
	ref, err := os.ReadFile(path + ".ref.json")
	if errors.Is(err, os.ErrNotExist) {
		data, err := os.ReadFile(path + ".json")
		switch {
		case errors.Is(err, os.ErrNotExist):
			return fmt.Errorf("input `%s`: it is not in $OSTRO_IN", name)
		case err != nil:
			return fmt.Errorf("input `%s`: %w", name, err)
		case !input.typed.inline && string(bytes.TrimSpace(data)) == "null":
			return fmt.Errorf("input `%s` is empty: the task before it gave nothing, and a Ref[..] input cannot be a "+
				"pointer", name)
		case !input.typed.inline:
			return fmt.Errorf("input `%s` is declared Ref[..] but came inline", name)
		}
		if err := decode(input.typed.desc, data, target); err != nil {
			return fmt.Errorf("input `%s`: %w", name, err)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if input.typed.inline {
		return fmt.Errorf("input `%s` is passed by reference, but its field is not Ref[..]", name)
	}
	if err := checkStored(input.typed, ref); err != nil {
		return fmt.Errorf("input `%s`%w", name, err)
	}
	return read(func() (io.ReadCloser, error) { return os.Open(path) }, input.typed, name, target, unread)
}

// checkStored says whether what was stored for an input, as its .ref.json has it, may be read as the field's type:
// by structure, as the compiler checks an edge. What it says follows the input's name.
func checkStored(reader typed, ref []byte) error {
	stored, err := parse(ref)
	if err != nil {
		return errors.New(": its reference does not parse")
	}
	object, _ := stored.(map[string]any)
	schema, _ := object["schema"].(map[string]any)
	codec, named := schema["codec"].(string)
	writer, _ := schema["type"].(map[string]any)
	switch {
	case named && codec != "json" && codec != "jsonl":
		return fmt.Errorf(" is stored as `%s`, a codec this program cannot read", codec)
	case !named || writer == nil || (codec == "jsonl") != (kindOf(writer) == "table"):
		return errors.New(": its stored schema does not parse")
	}
	why := mismatch(reader.desc, writer)
	if why == "" && (kindOf(reader.desc) == "table") != (codec == "jsonl") {
		why = "expected " + render(reader.desc) + ", got " + render(writer)
	}
	if why != "" {
		return fmt.Errorf(" was stored as a type its field does not accept: %s", why)
	}
	return nil
}

// read gives target, a Ref, the value by reference that open opens: all of it, or a Table that reads it as it is
// ranged over.
func read(open func() (io.ReadCloser, error), t typed, name string, target any, unread *verdict) error {
	target = target.(interface{ target() any }).target()
	if table, ok := target.(interface {
		fill(func(func(func(any) error) bool))
	}); ok {
		table.fill(jsonLines(open, desc{"kind": "record", "fields": t.desc["columns"]}, name, unread))
		return nil
	}
	file, err := open()
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	if err := decode(t.desc, data, target); err != nil {
		return fmt.Errorf("input `%s`: %w", name, err)
	}
	return nil
}

// jsonLines reads JSON lines, a row at a time. What goes wrong is also kept as the verdict.
func jsonLines(
	open func() (io.ReadCloser, error), row desc, name string, unread *verdict,
) func(func(func(any) error) bool) {
	return func(each func(decode func(into any) error) bool) {
		number := 0
		failed := func(err error) error {
			err = fmt.Errorf("input `%s`, row %d: %w", name, number, err)
			unread.CompareAndSwap(nil, &err)
			return err
		}
		file, err := open()
		if err != nil {
			each(func(any) error { return failed(err) })
			return
		}
		defer file.Close()
		reader := bufio.NewReaderSize(file, 1<<16)
		for ; ; number++ {
			line, err := reader.ReadBytes('\n')
			if len(line) > 0 {
				decoded := true
				more := each(func(into any) error {
					if err := decode(row, line, into); err != nil {
						decoded = false
						return failed(err)
					}
					return nil
				})
				if !more || !decoded {
					return
				}
			}
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				each(func(any) error { return failed(err) })
				return
			}
		}
	}
}
