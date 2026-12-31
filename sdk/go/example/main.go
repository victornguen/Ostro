// Command pipeline is a project with one flow: take a day's orders, count them and add up their revenue side by side,
// and report both.
//
// The one program it builds compiles the flow and runs its tasks:
//
//	go build -o pipeline ./example
//	./pipeline ostro compile --out build    # build/orders_go.json, for `ostro-server put-flow`
//
// A worker runs a task as `pipeline ostro task NAME`, so `pipeline` must be on the worker and in its OSTRO_COMMANDS.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"ostro.invalid/sdk"
)

// Order is one row of the table that extract returns. The json names are the columns.
type Order struct {
	ID     int        `json:"id"`
	Day    ostro.Date `json:"day"`
	City   string     `json:"city"`
	Amount float64    `json:"amount"`
}

// The inputs of a task are the fields of a struct.
type extractInput struct {
	Day   ostro.Date `json:"day"`
	Count int        `json:"count"`
}

// The orders of a day, made up here where a real task would query them. Rows are written one at a time.
var extract = ostro.NewTask("extract", func(_ context.Context, in extractInput) (ostro.Ref[ostro.Table[Order]], error) {
	return ostro.Ref[ostro.Table[Order]]{V: func(yield func(Order, error) bool) {
		for id := 1; id <= in.Count; id++ {
			city := "Zürich"
			if id%2 == 0 {
				city = "Oslo"
			}
			if !yield(Order{ID: id, Day: in.Day, City: city, Amount: float64(id) * 0.25}, nil) {
				return
			}
		}
	}}, nil
}, ostro.Options{Timeout: 10 * time.Minute})

// What count and revenue take: the field's name is the input's.
type ordersInput struct {
	Orders ostro.Ref[ostro.Table[Order]] `json:"orders"`
}

var count = ostro.NewTask("count", func(_ context.Context, in ordersInput) (int, error) {
	count := 0
	for _, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		count++
	}
	return count, nil
})

var revenue = ostro.NewTask("revenue", func(ctx context.Context, in ordersInput) (float64, error) {
	// Stands for a service that is not up yet. An error fails the attempt, and Retry gives the task another.
	if ostro.FromContext(ctx).Attempt == 1 {
		return 0, errors.New("the price service is not up yet")
	}
	total := 0.0
	for order, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		total += order.Amount
	}
	return total, nil
}, ostro.Options{Retry: ostro.Retry{MaxAttempts: 3, Delay: time.Second}})

type reportInput struct {
	Day     ostro.Date `json:"day"`
	Orders  int        `json:"orders"`
	Revenue float64    `json:"revenue"`
}

// At most two reports at once, over all runs of all flows.
var reports = ostro.Limit{Name: "reports", Capacity: 2}

var report = ostro.NewTask("report", func(_ context.Context, in reportInput) (string, error) {
	return fmt.Sprintf("%s: %d orders, %.2f", in.Day, in.Orders, in.Revenue), nil
}, ostro.Options{Limits: []ostro.LimitUse{reports.Use(1)}})

var orders = ostro.Flow{
	Namespace: "examples",
	ID:        "orders_go",
	Schedule:  ostro.Daily("03:00", "UTC"),
	// The body runs when the flow is compiled: it wires the tasks, and sees no values.
	Body: func(g *ostro.Graph) {
		// A scheduled run is given no parameters, so each has a default.
		day := ostro.Param(g, "day", ostro.Date("2026-01-01"))
		size := ostro.Param(g, "count", 1000)

		rows := extract.Call(g, ostro.Args{"day": day, "count": size})
		number := count.Call(g, ostro.Args{"orders": rows})
		total := revenue.Call(g, ostro.Args{"orders": rows})
		report.Call(g, ostro.Args{"day": day, "orders": number, "revenue": total})
	},
}

func main() { ostro.Main(orders) }
