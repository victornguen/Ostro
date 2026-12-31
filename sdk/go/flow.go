// Package ostro writes flows and their tasks in Go.
//
// A project builds one program. It is the compiler of its flows (`program ostro compile --out DIR`) and it is each
// of their tasks (`program ostro task NAME`), which a worker runs as a command. Main does both.
package ostro

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"time"
)

// Task is a named function with typed inputs, the fields of In, and one output, Out. A struct{} for In is no
// inputs, and for Out no output.
type Task[In, Out any] struct {
	spec  *spec
	id    string // of its next node: the task's name, unless Named gave another
	named bool
}

type spec struct {
	name    string
	in, out reflect.Type
	options []Options
	call    func(ctx context.Context, fill func(in reflect.Value) error) (any, error)
}

// Every task that NewTask made, by name: what `ostro task NAME` may run.
var registry = map[string][]*spec{}

// Options are those of the Python SDK's @task, with the same defaults. The zero value is all of them.
type Options struct {
	Retry   Retry
	Limits  []LimitUse
	Timeout time.Duration // none
	Lease   time.Duration // how long an attempt goes on when no renewal of it is answered: 5 minutes
	Rule    Rule          // AllSuccess
}

// Retry says how often a task may fail in its own code, and how long to wait in between.
type Retry struct {
	MaxAttempts int           // the first included: 1, which is no retry
	Delay       time.Duration // before the second attempt: 1 minute; NoDelay for none
	Backoff     float64       // each wait is the one before times this, 1 or more: 1
	MaxDelay    time.Duration // no wait is longer: 1 hour
}

// NoDelay is a Retry.Delay of nothing, as zero is the default of a minute.
const NoDelay time.Duration = -1

// Limit is a named capacity shared by every task that uses it, across flows.
type Limit struct {
	Name     string
	Capacity int
}

// Use is that much of the limit, held by one task while it has a place on a worker.
func (l Limit) Use(weight int) LimitUse { return LimitUse{l, weight} }

// LimitUse is one of a task's limits.
type LimitUse struct {
	Limit  Limit
	Weight int
}

// Rule says when a task is ready, given how those before it ended.
type Rule string

// The rules.
const (
	AllSuccess Rule = "all_success"
	AllDone    Rule = "all_done"
	AnyFailed  Rule = "any_failed"
)

// NewTask makes a function a task. Declare tasks as package variables: `ostro task NAME` runs the one of that name.
func NewTask[In, Out any](name string, run func(context.Context, In) (Out, error), options ...Options) Task[In, Out] {
	s := &spec{name: name, in: reflect.TypeFor[In](), out: reflect.TypeFor[Out](), options: options}
	s.call = func(ctx context.Context, fill func(reflect.Value) error) (any, error) {
		var in In
		if err := fill(reflect.ValueOf(&in).Elem()); err != nil {
			return nil, err
		}
		return run(ctx, in)
	}
	registry[name] = append(registry[name], s)
	return Task[In, Out]{spec: s, id: name}
}

// Named is the same task under the id `id` in the flow. A task used more than once is otherwise name, name_2, ...
// in call order, so that adding a call renames those after it.
func (t Task[In, Out]) Named(id string) Task[In, Out] {
	t.id, t.named = id, true
	return t
}

// Call adds the task to the flow as a node, with each of its inputs bound to a constant, to a parameter of the flow
// or to what another call returned. The result stands for the task's output.
func (t Task[In, Out]) Call(g *Graph, args Args) Value {
	id := t.id
	taken := func(id string) bool { return slices.ContainsFunc(g.nodes, func(n *node) bool { return n.id == id }) }
	for n := 2; !t.named && taken(id); n++ {
		id = t.id + "_" + strconv.Itoa(n)
	}
	added := &node{task: t.spec, id: id, args: maps.Clone(args), at: caller()}
	g.nodes = append(g.nodes, added)
	return Value{graph: g, node: added}
}

// caller is the file and line of whoever called the function that calls this: where a mistake of theirs is.
func caller() string {
	_, file, line, _ := runtime.Caller(2)
	return filepath.Base(file) + ":" + strconv.Itoa(line)
}

// Args binds a task's inputs, by name.
type Args map[string]any

// Flow is a graph of tasks that runs as one.
type Flow struct {
	Namespace string
	ID        string   // what a cluster knows the flow by
	Schedule  Schedule // none: the flow runs when it is triggered
	CatchUp   CatchUp  // CatchUpNone
	// Runs of this flow that run at once, and tasks of one run that hold a place on a worker at once: 16 each.
	MaxActiveRuns, MaxActiveTasks int
	// Body declares the parameters and wires the tasks. It runs when the flow is compiled, not when it runs, so a
	// value in it stands for one that is not there yet.
	Body func(*Graph)
}

// Graph is what the body of one flow builds.
type Graph struct {
	nodes    []*node
	params   []param
	problems []string
}

type node struct {
	task  *spec
	id    string
	args  Args
	after []*node
	at    string // the file and line of the call
}

type param struct {
	name string
	typ  reflect.Type
	def  []any // one, or none
}

// Value is a parameter of a flow or the output of a call, as the flow's body sees it.
type Value struct {
	graph *Graph
	node  *node // of a call
	param string
}

// MarshalJSON refuses: a Value inside a constant would otherwise be written as an empty object.
func (Value) MarshalJSON() ([]byte, error) {
	return nil, errors.New("a task's output or a flow parameter inside a list, map or struct is not supported; " +
		"pass it as an argument of its own")
}

// Param declares a parameter of the flow, with its default if it has one:
//
//	day := ostro.Param[ostro.Date](g, "day")
//	n := ostro.Param(g, "n", 1000)
func Param[T any](g *Graph, name string, def ...T) Value {
	p := param{name: name, typ: reflect.TypeFor[T]()}
	switch {
	case len(def) > 1:
		g.problems = append(g.problems, "parameter `"+name+"`: a parameter has one default")
	case len(def) == 1:
		p.def = []any{def[0]}
	}
	g.params = append(g.params, p)
	return Value{graph: g, param: name}
}

// After makes the call that returned task wait for those that returned upstream, without passing data.
func (g *Graph) After(task Value, upstream ...Value) {
	at := caller()
	for _, v := range append([]Value{task}, upstream...) {
		var why string
		switch {
		case v.graph != g:
			why = "After got a Value of another flow; Values cannot be shared"
		case v.node == nil:
			why = "After got a flow parameter; it orders tasks only"
		default:
			continue
		}
		g.problems = append(g.problems, why+" ("+at+")")
		return
	}
	for _, v := range upstream {
		task.node.after = append(task.node.after, v.node)
	}
}

// Context is what a running task knows of its attempt.
type Context struct {
	Attempt        int    // counts from 1
	IdempotencyKey string // the same for every attempt of this task in this run
	Partition      string // "" when the run has none
}

type contextKey struct{}

// WithContext gives parent an attempt, for a test of a task that reads one.
func WithContext(parent context.Context, c Context) context.Context {
	return context.WithValue(parent, contextKey{}, c)
}

// FromContext is the attempt that a task's function was called for. Outside one it is the zero Context.
func FromContext(ctx context.Context) Context {
	c, _ := ctx.Value(contextKey{}).(Context)
	return c
}
