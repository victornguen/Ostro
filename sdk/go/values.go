package ostro

import (
	"fmt"
	"iter"
	"reflect"
	"time"
)

// Date is a calendar date written "2026-01-02": the date of a Python flow.
type Date string

// DateTime is a time written as Python's isoformat writes it, such as "2026-01-02T03:04:05+00:00". See DateTimeOf.
type DateTime string

// DateTimeOf writes t as Python does. A part of a second finer than a microsecond is dropped.
func DateTimeOf(t time.Time) DateTime {
	text := t.Format("2006-01-02T15:04:05")
	if micro := t.Nanosecond() / 1000; micro != 0 {
		text += fmt.Sprintf(".%06d", micro)
	}
	return DateTime(text + t.Format("-07:00"))
}

// Decimal is a decimal number as text, such as "9.50": Python's Decimal.
type Decimal string

// Ref is a value that lives in object storage: only its reference travels. A value over 4,096 bytes of JSON needs
// it. An input is read whole before the task's function runs, but for a Table, which is read as it is ranged over.
type Ref[T any] struct{ V T }

func (Ref[T]) refElem() reflect.Type { return reflect.TypeFor[T]() }
func (r *Ref[T]) target() any        { return &r.V }
func (r Ref[T]) held() any           { return r.V }

// Table is rows with the columns of Row, a struct. It travels only by reference, as JSON lines: a task takes and
// returns it as a Ref[Table[Row]].
//
// A task that takes one gets its rows as it ranges over it, never all in memory:
//
//	for row, err := range in.Orders.V {
//		if err != nil {
//			return 0, err
//		}
//		...
//	}
//
// A row that cannot be read fails the attempt even if the task goes on. A task that returns one yields its rows, or
// an error that fails the attempt; Rows makes one of a slice.
type Table[Row any] iter.Seq2[Row, error]

// Rows is the table of the rows in a slice.
func Rows[Row any](rows []Row) Table[Row] {
	return func(yield func(Row, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func (Table[Row]) rowType() reflect.Type { return reflect.TypeFor[Row]() }

// fill makes the table yield what rows gives, one at a time, until one of them cannot be decoded.
func (t *Table[Row]) fill(rows func(each func(decode func(into any) error) bool)) {
	*t = func(yield func(Row, error) bool) {
		rows(func(decode func(into any) error) bool {
			var row Row
			if err := decode(&row); err != nil {
				var zero Row
				yield(zero, err)
				return false
			}
			return yield(row, nil)
		})
	}
}

// each gives the rows a task returned to f, until f says to stop. It says whether there is a table at all.
func (t Table[Row]) each(f func(row any, err error) bool) bool {
	if t == nil {
		return false
	}
	t(func(row Row, err error) bool { return f(row, err) })
	return true
}
