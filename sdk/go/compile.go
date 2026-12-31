package ostro

// Compiles a flow to the description the core runs. The core trusts it, so what the core would refuse, and every edge
// whose types do not fit, is found here and reported together.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	format = 2
	// The flow's image. A compiled flow ships no code of its own: its program is in the image of the pool's workers,
	// and nothing reads this but a `code:` in front of it.
	image    = "none"
	output   = "return"
	inline   = 4096  // bytes of JSON a value may have inline
	schema   = 16384 // bytes of JSON the schema of a value by reference may have
	maxTasks = 4000
	maxU32   = math.MaxUint32
	lease    = 5 * time.Minute
)

var (
	goodID   = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,250}$`)
	goodName = regexp.MustCompile(`^[\p{L}_][\p{L}\p{Nd}_]*$`) // of an input, which becomes a file
)

const badName = "a name is letters, digits and `_`, and does not start with a digit" // of an input or parameter

func badID(id string) bool { return !goodID.MatchString(id) || id == "." || id == ".." }

// signature is a task's inputs and output, by their types.
type signature struct {
	inputs []inputType
	output *typed // nil: the task returns nothing
}

type inputType struct {
	name  string
	index int // of the field in In
	typed typed
}

type wrong struct{ input, why string }

func signatureOf(s *spec) (signature, []wrong) {
	var sig signature
	var bad []wrong
	if s.in.Kind() != reflect.Struct {
		return sig, []wrong{{"", fmt.Sprintf("the inputs of a task are the fields of a struct, not `%s`", s.in)}}
	}
	fields, err := fieldsOf(s.in)
	if err != nil {
		bad = append(bad, wrong{"", err.Error()})
	}
	for _, f := range fields {
		t, err := typedOf(f.typ)
		switch {
		case !goodName.MatchString(f.name):
			bad = append(bad, wrong{f.name, badName})
		case err != nil:
			bad = append(bad, wrong{f.name, err.Error()})
		default:
			sig.inputs = append(sig.inputs, inputType{f.name, f.index, t})
		}
	}
	if s.out == reflect.TypeFor[struct{}]() {
		return sig, bad
	}
	out, err := typedOf(s.out)
	if err != nil {
		return sig, append(bad, wrong{"", "the output: " + err.Error()})
	}
	if !out.inline {
		if written, _ := marshal(schemaOf(out)); len(written) > schema {
			bad = append(bad, wrong{"", fmt.Sprintf("the schema of the output is %d bytes of JSON, more than the %d "+
				"the platform keeps", len(written), schema)})
		}
	}
	sig.output = &out
	return sig, bad
}

// in is the place of the trouble, given the task's.
func (w wrong) in(task string) string {
	if w.input == "" {
		return task
	}
	return task + ", input `" + w.input + "`"
}

// schemaOf is what is said of a value by reference: rows are JSON lines, anything else one JSON document.
func schemaOf(t typed) map[string]any {
	codec := "json"
	if kindOf(t.desc) == "table" {
		codec = "jsonl"
	}
	return map[string]any{"codec": codec, "type": t.desc}
}

// compilation is one flow being compiled: what is known so far and what is wrong.
type compilation struct {
	flow       string
	graph      *Graph
	problems   []string
	params     map[string]*typed // nil: a problem of its own
	signatures map[*node]signature
	limits     map[string]int
}

// problem reports something about the flow, or about the part of it that where names.
func (c *compilation) problem(where, format string, args ...any) {
	if where != "" {
		where = ", " + where
	}
	c.problems = append(c.problems, fmt.Sprintf("flow `%s`%s: ", c.flow, where)+fmt.Sprintf(format, args...))
}

func taskAt(n *node) string { return "task `" + n.id + "` (" + n.at + ")" }

// compile is the description of one flow, for agents of pool that run its tasks as `program ostro task NAME`, and
// the capacities of the limits it uses. The same input gives the same result. Flows compiled with one `shared` map
// must give a limit one capacity.
func compile(f Flow, pool, program string, shared ...map[string]int) (map[string]any, map[string]int, []string) {
	c := &compilation{
		flow: f.ID, graph: &Graph{},
		params: map[string]*typed{}, signatures: map[*node]signature{}, limits: map[string]int{},
	}
	if len(shared) > 0 {
		c.limits = shared[0]
	}
	if badID(f.ID) {
		c.problem("", "the id must be 1 to 250 letters, digits, `_`, `.` or `-`, not %q", f.ID)
	}
	if badID(f.Namespace) {
		c.problem("", "the namespace must be 1 to 250 letters, digits, `_`, `.` or `-`, not %q", f.Namespace)
	}
	if f.Body == nil {
		c.problem("", "it has no body")
	} else {
		f.Body(c.graph)
	}
	for _, said := range c.graph.problems {
		c.problem("", "%s", said)
	}
	params := c.parameters(f.Schedule.kind != "")
	for _, n := range c.graph.nodes {
		sig, bad := signatureOf(n.task)
		for _, w := range bad {
			c.problem(w.in(taskAt(n)), "%s", w.why)
		}
		if len(bad) == 0 {
			c.signatures[n] = sig
		}
	}
	tasks := []any{}
	for _, n := range c.graph.nodes {
		tasks = append(tasks, c.task(n, program))
	}
	c.graphIsSound()
	if len(tasks) > maxTasks {
		c.problem("", "more than %d tasks", maxTasks)
	}
	schedule, said := f.Schedule.ir()
	for _, why := range said {
		c.problem("", "%s", why)
	}
	ir := map[string]any{
		"format": format, "id": f.ID, "namespace": f.Namespace, "version": "", "image": image, "pool": pool,
		"params": params, "schedule": schedule, "catch_up": c.catchUp(f.CatchUp),
		"max_active_runs":  c.count(cmpZero(f.MaxActiveRuns, 16), "max_active_runs", ""),
		"max_active_tasks": c.count(cmpZero(f.MaxActiveTasks, 16), "max_active_tasks", ""),
		"tasks":            tasks,
	}
	if len(c.problems) > 0 {
		return nil, nil, c.problems
	}
	written, err := canonical(ir)
	if err != nil {
		return nil, nil, []string{fmt.Sprintf("flow `%s`: %v", f.ID, err)}
	}
	sum := sha256.Sum256(written)
	ir["version"] = hex.EncodeToString(sum[:])
	return ir, c.limits, nil
}

func cmpZero(value, otherwise int) int {
	if value == 0 {
		return otherwise
	}
	return value
}

// parameters is the flow's parameter schema. It fills in the parameters' types for the edges.
func (c *compilation) parameters(scheduled bool) map[string]any {
	declared := map[string]any{}
	for _, p := range c.graph.params {
		where := "parameter `" + p.name + "`"
		if _, twice := c.params[p.name]; twice {
			c.problem(where, "two parameters have this name")
			continue
		}
		c.params[p.name] = nil
		if !goodName.MatchString(p.name) {
			c.problem(where, "%s", badName)
		}
		t, err := typedOf(p.typ)
		if err != nil {
			c.problem(where, "%v", err)
			continue
		}
		if !t.inline {
			c.problem(where, "flow parameters are passed inline, Ref is not allowed")
			continue
		}
		c.params[p.name] = &t
		entry := map[string]any{"type": t.desc}
		switch {
		case p.def != nil:
			entry["default"] = c.constant(p.def[0], t, where)
		case scheduled:
			c.problem(where, "a scheduled flow gets no parameters, so this one needs a default")
		}
		declared[p.name] = entry
	}
	return declared
}

// constant is a value as JSON, checked against the type it is given to.
func (c *compilation) constant(value any, t typed, where string) any {
	if !t.inline {
		c.problem(where, "expects %s, which only a task's output can give", t)
		return nil
	}
	data, err := marshal(value)
	if err != nil {
		c.problem(where, "a constant must be JSON: %v", err)
		return nil
	}
	written, err := parse(data)
	if err == nil {
		written, _, err = conform(t.desc, written)
	}
	if err != nil {
		short := string(data)
		if len(short) > 60 {
			short = strings.ToValidUTF8(short[:57], "") + "..."
		}
		c.problem(where, "the constant %s does not fit %s: %v", short, t, err)
	}
	return written
}

func (c *compilation) task(n *node, program string) map[string]any {
	sig, known := c.signatures[n]
	s := n.task
	var o Options
	if len(s.options) > 0 {
		o = s.options[0]
	}
	if len(s.options) > 1 {
		c.problem(taskAt(n), "NewTask takes one Options")
	}

	inputs := []any{}
	if known {
		for _, in := range sig.inputs {
			from := c.input(n, in)
			inputs = append(inputs, map[string]any{"name": in.name, "from": from})
		}
		for _, name := range slices.Sorted(maps.Keys(n.args)) {
			if !slices.ContainsFunc(sig.inputs, func(in inputType) bool { return in.name == name }) {
				c.problem(taskAt(n)+", input `"+name+"`", "`%s` has no such input", s.name)
			}
		}
	}
	outputs := []any{}
	if out := sig.output; known && out != nil {
		outputs = append(outputs, map[string]any{"name": output, "type": out.desc, "inline": out.inline})
	}
	after := []string{}
	for _, up := range n.after {
		after = append(after, up.id)
	}
	// Sorted: the order of After's arguments says nothing, so it must not change the version.
	slices.Sort(after)
	after = slices.Compact(after)

	where := taskAt(n)
	rule := o.Rule
	switch rule {
	case "":
		rule = AllSuccess
	case AllSuccess, AllDone, AnyFailed:
	default:
		c.problem(where, "rule must be one of all_success, all_done, any_failed, not %q", rule)
	}
	delay := o.Retry.Delay
	switch delay {
	case 0:
		delay = time.Minute
	case NoDelay:
		delay = 0
	}
	maxDelay := o.Retry.MaxDelay
	if maxDelay == 0 {
		maxDelay = time.Hour
	}
	backoff := o.Retry.Backoff
	if backoff == 0 {
		backoff = 1
	}
	// The core uses at least 1, so a smaller number would be ignored without a word.
	if !(backoff >= 1) || math.IsInf(backoff, 1) {
		c.problem(where, "retry backoff must be a finite number of 1 or more, not %v", backoff)
	}
	var timeout any
	if o.Timeout != 0 {
		timeout = c.duration(o.Timeout, 1, "timeout", where)
	}
	held := o.Lease
	if held == 0 {
		held = lease
	}

	command := []string{program, "ostro", "task", s.name}
	entry, hash := entrypoint(command)
	return map[string]any{
		"id": n.id, "kind": "container", "entrypoint": entry, "code_hash": hash,
		"inputs": inputs, "after": after, "rule": string(rule), "outputs": outputs,
		"retry": map[string]any{
			"max_attempts": c.count(cmpZero(o.Retry.MaxAttempts, 1), "max_attempts", where),
			"delay_ms":     c.duration(delay, 0, "retry delay", where),
			"backoff":      backoff,
			"max_delay_ms": c.duration(maxDelay, 0, "retry max_delay", where),
		},
		"timeout_ms": timeout, "lease_ms": c.duration(held, 1, "lease", where), "limits": c.uses(o.Limits, where),
		// The description has these; nothing acts on them yet.
		"resources": map[string]any{}, "mode": "warm",
	}
}

// input is where one input comes from, after checking the edge it makes.
func (c *compilation) input(n *node, in inputType) map[string]any {
	where := taskAt(n) + ", input `" + in.name + "`"
	nothing := map[string]any{"constant": nil}
	given, bound := n.args[in.name]
	if !bound {
		c.problem(where, "it is not given: bind it in Args")
		return nothing
	}
	value, isValue := given.(Value)
	if !isValue {
		return map[string]any{"constant": c.constant(given, in.typed, where)}
	}
	if value.graph != c.graph {
		if value.graph == nil {
			c.problem(where, "it gets no value of this flow")
		} else {
			c.problem(where, "gets a Value of another flow; Values cannot be shared between flows")
		}
		return nothing
	}
	var from map[string]any
	var writer *typed
	var origin string
	var known bool
	if up := value.node; up == nil {
		from, origin = map[string]any{"param": value.param}, "flow parameter `"+value.param+"`"
		writer = c.params[value.param]
		known = writer != nil
	} else {
		from = map[string]any{"output": map[string]any{"task": up.id, "name": output}}
		origin = "task `" + up.id + "`"
		var sig signature
		sig, known = c.signatures[up]
		writer = sig.output
	}
	// An unknown side has a problem of its own already: one report per mistake.
	switch reader := in.typed; {
	case !known:
	case writer == nil:
		c.problem(where, "%s returns nothing", origin)
	case reader.inline != writer.inline:
		c.problem(where, "expects %s but %s gives %s; a Ref and an inline value do not convert into each other",
			reader, origin, writer)
	default:
		if why := mismatch(reader.desc, writer.desc); why != "" {
			said := fmt.Sprintf("expects %s but %s gives %s", reader, origin, writer)
			// The detail names the field that differs; for two plain types it would only repeat them.
			if why != "expected "+render(reader.desc)+", got "+render(writer.desc) {
				said += ": " + why
			}
			c.problem(where, "%s", said)
		}
	}
	return from
}

type edge struct {
	to  *node
	how string
}

// graphIsSound checks the ids and that no task waits for itself through others.
func (c *compilation) graphIsSound() {
	first := map[string]*node{}
	twice := false
	for _, n := range c.graph.nodes {
		if badID(n.id) {
			c.problem(taskAt(n), "the id must be 1 to 250 letters, digits, `_`, `.` or `-`")
		}
		if first[n.id] == nil {
			first[n.id] = n
		} else {
			c.problem(taskAt(n), "the id is used by more than one task; give each its own with Named")
			twice = true
		}
	}
	if twice {
		return
	}
	upstream := func(n *node) []edge {
		var edges []edge
		for _, name := range slices.Sorted(maps.Keys(n.args)) {
			if v, ok := n.args[name].(Value); ok && v.graph == c.graph && v.node != nil {
				edges = append(edges, edge{v.node, "input `" + name + "`"})
			}
		}
		for _, up := range n.after {
			edges = append(edges, edge{up, "after"})
		}
		return edges
	}
	var path []string // how each node on the way waits for the next
	on := map[*node]int{}
	done := map[*node]bool{}
	var walk func(n *node) bool
	walk = func(n *node) bool {
		on[n] = len(path)
		for _, e := range upstream(n) {
			step := fmt.Sprintf("`%s` waits for `%s` (%s)", n.id, e.to.id, e.how)
			if from, cycle := on[e.to]; cycle {
				c.problem("", "tasks wait for each other in a cycle: %s", strings.Join(append(path[from:], step), ", "))
				return true
			}
			if !done[e.to] {
				path = append(path, step)
				if walk(e.to) {
					return true
				}
				path = path[:len(path)-1]
			}
		}
		delete(on, n)
		done[n] = true
		return false
	}
	for _, n := range c.graph.nodes {
		if !done[n] && walk(n) {
			return
		}
	}
}

func (c *compilation) uses(uses []LimitUse, where string) []any {
	written := []any{}
	seen := map[string]bool{}
	for _, use := range uses {
		name, capacity := use.Limit.Name, use.Limit.Capacity
		if name == "" || len(name) > 250 || strings.ContainsRune(name, 0) {
			c.problem(where, "a limit's name has 1 to 250 bytes and no zero character, not %q", name)
		}
		if seen[name] {
			c.problem(where, "limit `%s` is named twice", name)
		}
		seen[name] = true
		if other, ok := c.limits[name]; !ok {
			c.limits[name] = capacity
		} else if other != capacity {
			c.problem(where, "limit `%s` is declared with capacities %d and %d", name, other, capacity)
		}
		c.count(use.Weight, "the weight of limit `"+name+"`", where)
		c.count(capacity, "the capacity of limit `"+name+"`", where)
		if use.Weight > capacity && capacity > 0 {
			c.problem(where, "needs %d of limit `%s`, whose capacity is %d, so it never runs", use.Weight, name, capacity)
		}
		written = append(written, map[string]any{"name": name, "weight": use.Weight})
	}
	return written
}

func (c *compilation) catchUp(policy CatchUp) any {
	switch {
	case policy == CatchUpNone:
		return "none"
	case policy == CatchUpLatest:
		return "latest"
	case policy < 0:
		c.problem("", "catch_up must be CatchUpNone, CatchUpLatest or a window, not %d", policy)
		return "none"
	}
	window := c.duration(time.Duration(policy), 1, "the catch_up window", "")
	return map[string]any{"all": map[string]any{"window_ms": window}}
}

// count checks a number the core keeps as u32 and needs positive.
func (c *compilation) count(value int, what, where string) int {
	if value < 1 || uint64(value) > maxU32 {
		c.problem(where, "%s must be a whole number from 1 to %d, not %d", what, uint64(maxU32), value)
	}
	return value
}

// duration is d in milliseconds, at least `least` of them.
func (c *compilation) duration(d time.Duration, least int64, what, where string) int64 {
	if d < 0 || d.Milliseconds() < least || d > longest {
		c.problem(where, "%s must be between %d ms and ten years, not %s", what, least, d)
	}
	return d.Milliseconds()
}

// entrypoint is where a command task's command runs, and the hash behind it, both written to the byte as the Python
// SDK writes them for `ostro.container`. The hash covers the command and nothing of the program it names.
func entrypoint(command []string) (string, string) {
	quoted := make([]string, len(command))
	for i, word := range command {
		quoted[i] = string(appendString(nil, word, true))
	}
	list := "[" + strings.Join(quoted, ", ") + "]"
	sum := sha256.Sum256([]byte(`{"command": ` + list + `, "image": null}`))
	return `{"command": ` + list + `}`, hex.EncodeToString(sum[:])
}
