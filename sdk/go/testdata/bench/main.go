// Command bench holds the tasks that measure_test.go times beside the same tasks in Python (../bench.py).
package main

import (
	"context"
	"math"

	"ostro.invalid/sdk"
)

type order struct {
	ID     int        `json:"order_id"`
	Day    ostro.Date `json:"day"`
	Amount float64    `json:"amount"`
}

type squaresInput struct {
	N int `json:"n"`
}

type sumInput struct {
	Orders ostro.Ref[ostro.Table[order]] `json:"orders"`
}

var noop = ostro.NewTask("noop", func(context.Context, struct{}) (struct{}, error) { return struct{}{}, nil })

// The sum of the squares of 1 to n, modulo 2^63: the exact sum does not fit a value.
var squares = ostro.NewTask("squares", func(_ context.Context, in squaresInput) (int, error) {
	var sum uint64
	for i := uint64(1); i <= uint64(in.N); i++ {
		sum += i * i
	}
	return int(sum & math.MaxInt64), nil
})

// Run by the flow of bench.py, over the rows that a Python task wrote.
var _ = ostro.NewTask("sum_rows", func(_ context.Context, in sumInput) (float64, error) {
	var sum float64
	for row, err := range in.Orders.V {
		if err != nil {
			return 0, err
		}
		sum += row.Amount
	}
	return sum, nil
})

func main() {
	ostro.Main(
		ostro.Flow{Namespace: "bench", ID: "go_noop", Body: func(g *ostro.Graph) { noop.Call(g, nil) }},
		ostro.Flow{Namespace: "bench", ID: "go_squares", Body: func(g *ostro.Graph) {
			squares.Call(g, ostro.Args{"n": ostro.Param(g, "n", 20_000_000)})
		}},
	)
}
