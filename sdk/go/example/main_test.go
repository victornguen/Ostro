package main

// Each task by itself, with no server.

import (
	"context"
	"slices"
	"testing"

	"ostro.invalid/sdk"
)

func TestRevenueIsAddedUpOnceThePriceServiceIsUp(t *testing.T) {
	order := Order{ID: 1, Day: "2026-01-01", City: "Oslo", Amount: 2.5}
	in := ordersInput{ostro.Ref[ostro.Table[Order]]{V: ostro.Rows([]Order{order, order})}}
	if _, err := revenue.Test(context.Background(), in); err == nil || err.Error() != "the price service is not up yet" {
		t.Fatal(err)
	}
	second := ostro.WithContext(context.Background(), ostro.Context{Attempt: 2, IdempotencyKey: "test"})
	if total, err := revenue.Test(second, in); err != nil || total != 5 {
		t.Fatal(total, err)
	}
}

func TestExtractMakesTheOrdersItIsAskedFor(t *testing.T) {
	made, err := extract.Test(context.Background(), extractInput{Day: "2026-03-05", Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	var amounts []float64
	for order, err := range made.V {
		if err != nil {
			t.Fatal(err)
		}
		amounts = append(amounts, order.Amount)
	}
	if !slices.Equal(amounts, []float64{0.25, 0.5, 0.75}) {
		t.Error(amounts)
	}
}
