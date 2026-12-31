package ostro

// The likeness flow, written here as in every SDK. testdata/golden.json is what the Python compiler writes for it, and
// this compiler must write the same bytes.

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type skuLine struct {
	Sku string `json:"sku"`
	Qty int    `json:"qty"`
}

type sale struct {
	ID     int            `json:"order_id"`
	Day    Date           `json:"day"`
	At     DateTime       `json:"at"`
	Amount Decimal        `json:"amount"`
	Rate   float64        `json:"rate"`
	Paid   bool           `json:"paid"`
	Note   *string        `json:"note"`
	Lines  []skuLine      `json:"lines"`
	Extra  map[string]int `json:"extra"`
}

type extractIn struct {
	Day Date `json:"day"`
	N   int  `json:"n"`
}

type salesIn struct {
	Orders Ref[Table[sale]] `json:"orders"`
}

type reportIn struct {
	Count int        `json:"count"`
	IDs   Ref[[]int] `json:"ids"`
	Tag   *string    `json:"tag"`
	Order sale       `json:"order"`
	Ratio float64    `json:"ratio"`
	Eps   float64    `json:"eps"` // a constant that Python writes with an exponent
}

func TestTheLikenessFlowIsWrittenAsPythonWritesIt(t *testing.T) {
	scoped(t)
	database := Limit{Name: "database", Capacity: 4}
	extract := NewTask("extract", func(context.Context, extractIn) (Ref[Table[sale]], error) {
		return Ref[Table[sale]]{}, nil
	}, Options{
		Retry:   Retry{MaxAttempts: 3, Delay: 10 * time.Second, Backoff: 2, MaxDelay: 10 * time.Minute},
		Timeout: 2 * time.Minute, Lease: time.Minute, Limits: []LimitUse{database.Use(2)},
	})
	count := NewTask("count", func(context.Context, salesIn) (int, error) { return 0, nil },
		Options{Limits: []LimitUse{database.Use(1)}})
	ids := NewTask("ids", func(context.Context, salesIn) (Ref[[]int], error) { return Ref[[]int]{}, nil })
	report := NewTask("report", func(context.Context, reportIn) (struct{}, error) { return struct{}{}, nil },
		Options{Rule: AllDone})
	ping := NewTask("ping", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil })

	golden := Flow{
		Namespace: "examples", ID: "golden", Schedule: Cron("30 6 * * mon-fri", "Europe/Berlin"),
		CatchUp: CatchUp(24 * time.Hour), MaxActiveRuns: 1, MaxActiveTasks: 4,
		Body: func(g *Graph) {
			day := Param(g, "day", Date("2026-01-02"))
			n := Param(g, "n", 10)
			rows := extract.Call(g, Args{"day": day, "n": n})
			total := count.Call(g, Args{"orders": rows})
			listed := ids.Call(g, Args{"orders": rows})
			done := report.Call(g, Args{
				"count": total, "ids": listed, "tag": "Z\u00fcrich \x7f \U0001f600", "ratio": n, "eps": 1e-05,
				"order": sale{
					ID: 1, Day: "2026-01-02", At: "2026-01-02T03:04:05+00:00", Amount: "9.50", Rate: 1, Paid: true,
					Lines: []skuLine{{"a-1", 2}}, Extra: map[string]int{"b": 2},
				},
			})
			first := ping.Call(g, nil)
			ping.Named("ping_last").Call(g, nil)
			ping.Call(g, nil)
			g.After(first, done, total, total)
		},
	}
	out := t.TempDir()
	if problems := compileAll([]Flow{golden}, out, "pipeline", "default"); problems != nil {
		t.Fatal(problems)
	}
	got, err := os.ReadFile(filepath.Join(out, "golden.json"))
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("testdata/golden.json")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		line := 0
		for at := 0; at < len(got) && at < len(want) && got[at] == want[at]; at++ {
			if got[at] == '\n' {
				line++
			}
		}
		t.Errorf("differs from line %d:\n%s", line+1, got)
	}
}
