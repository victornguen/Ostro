package ostro

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
)

const usage = `usage:
  PROGRAM ostro compile --out DIR [--program NAME_OR_PATH] [--pool POOL]
      writes DIR/<flow id>.json for every flow, and DIR/limits.json. --program is how a worker is to start this
      program, as its operator lists it in OSTRO_COMMANDS: its file name unless said. --pool is ` + "`default`" + ` unless said.
  PROGRAM ostro task NAME
      runs one task; this is what a worker starts
`

// Main is the whole of a program of flows:
//
//	func main() { ostro.Main(orders, cleanup) }
//
// `ostro compile` writes DIR/<flow name>.json for each flow, and DIR/limits.json. `ostro task NAME` is how a worker
// runs one task. It does not return.
func Main(flows ...Flow) { os.Exit(run(os.Args, flows, os.Stderr)) }

// run is Main with its ends left open: it gives the exit status. A failure's reason is the last line written.
func run(args []string, flows []Flow, stderr io.Writer) int {
	misused := func() int {
		io.WriteString(stderr, usage)
		return 2
	}
	if len(args) < 3 || args[1] != "ostro" {
		return misused()
	}
	switch command, rest := args[2], args[3:]; {
	case command == "task" && len(rest) == 1:
		if err := runTask(rest[0], stderr); err != nil {
			// The newline first: what the task printed last may not have ended its line.
			fmt.Fprintf(stderr, "\n%s\n", strings.NewReplacer("\r", " ", "\n", " ").Replace(err.Error()))
			return 1
		}
		return 0
	case command == "compile":
		options := flag.NewFlagSet("compile", flag.ContinueOnError)
		options.SetOutput(io.Discard)
		out := options.String("out", "", "")
		program := options.String("program", ownName(), "")
		pool := options.String("pool", "default", "")
		if options.Parse(rest) != nil || options.NArg() > 0 || *out == "" {
			return misused()
		}
		problems := compileAll(flows, *out, *program, *pool)
		for _, problem := range problems {
			fmt.Fprintln(stderr, problem)
		}
		if len(problems) > 0 {
			return 1
		}
		return 0
	}
	return misused()
}

// ownName is the program's own file name: what the worker's operator lists, if the program is on its PATH.
func ownName() string {
	path, err := os.Executable()
	if err != nil {
		path = os.Args[0]
	}
	return filepath.Base(path)
}

// compileAll writes every flow, or nothing: a set of flows is published whole or not at all.
func compileAll(flows []Flow, out, program, pool string) []string {
	var problems []string
	relative := strings.Contains(program, "/") && !filepath.IsAbs(program)
	if program == "" || relative || strings.ContainsFunc(program, unicode.IsSpace) {
		problems = append(problems, fmt.Sprintf("the program `%s` is neither a name nor an absolute path without spaces, "+
			"so no worker can list it in OSTRO_COMMANDS", program))
	}
	if pool == "" || len(pool) > 250 || strings.ContainsRune(pool, 0) {
		problems = append(problems, "the pool must have 1 to 250 bytes and no zero character")
	}
	if len(flows) == 0 {
		problems = append(problems, "there is no flow to compile")
	}
	files := map[string]any{}
	limits := map[string]int{}
	count := map[string]int{}
	for _, f := range flows {
		// A flow's file has its name, and some systems do not tell two names apart by case.
		file := strings.ToLower(f.ID)
		if count[file]++; file == "limits" {
			problems = append(problems, fmt.Sprintf("flow `%s`: the id is taken by the file of limit capacities", f.ID))
		} else if count[file] == 2 {
			problems = append(problems, fmt.Sprintf("flow `%s`: two flows have this id, or ids that differ only in case", f.ID))
		}
		ir, _, said := compile(f, pool, program, limits)
		problems = append(problems, said...)
		files[f.ID] = ir
	}
	// A worker asks the program for a task by its name, in a flow of this program or not: so one name is one function,
	// and every function's types are held to the rules. Those of the flows' tasks have been, where nothing is wrong yet.
	sound := len(problems) == 0
	for _, name := range slices.Sorted(maps.Keys(registry)) {
		if len(registry[name]) > 1 {
			problems = append(problems, twins(name))
		} else if sound {
			_, bad := signatureOf(registry[name][0])
			for _, w := range bad {
				problems = append(problems, w.in("task `"+name+"`")+": "+w.why)
			}
		}
	}
	if len(problems) > 0 {
		return problems
	}
	files["limits"] = limits
	if err := os.MkdirAll(out, 0o777); err != nil {
		return []string{err.Error()}
	}
	for name, content := range files {
		if err := writeJSON(filepath.Join(out, name+".json"), content); err != nil {
			return []string{err.Error()}
		}
	}
	return nil
}

func twins(name string) string {
	return fmt.Sprintf("two tasks are named `%s`: a program runs a task by its name, so each needs its own", name)
}

// writeJSON writes a file as `python -m ostro compile` does: keys sorted, indented by two, with a newline at its end.
func writeJSON(path string, value any) error {
	compact, err := canonical(value)
	if err != nil {
		return err
	}
	var indented bytes.Buffer
	if err := json.Indent(&indented, compact, "", "  "); err != nil {
		return err
	}
	indented.WriteByte('\n')
	return os.WriteFile(path, indented.Bytes(), 0o666)
}
