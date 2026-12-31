package ostro

// When a flow runs by itself. Cron is checked with the grammar the core reads, so that a schedule that compiles is one
// the core takes.

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// longest is ten years: the longest duration the core takes.
const longest = 10 * 366 * 24 * time.Hour

// zoneinfo is where this machine keeps its time zones.
var zoneinfo = "/usr/share/zoneinfo"

// Schedule says when a flow runs by itself. The zero value is no schedule.
type Schedule struct {
	kind, expression, tz string
	interval             time.Duration
	anchor               []time.Time // one, or none
	problem              string
}

// Cron is a five-field cron schedule in the time zone tz, "" for UTC.
func Cron(expression, tz string) Schedule {
	if tz == "" {
		tz = "UTC"
	}
	return Schedule{kind: "cron", expression: expression, tz: tz}
}

// Daily is every day at `at`, written "HH:MM", in the time zone tz, "" for UTC.
func Daily(at, tz string) Schedule {
	// time.Parse alone takes an hour of one digit, which the other SDKs do not.
	clock, err := time.Parse("15:04", at)
	if err != nil || len(at) != len("15:04") {
		return Schedule{kind: "cron", problem: fmt.Sprintf("Daily(%q): write the time as HH:MM, such as \"03:00\"", at)}
	}
	return Cron(fmt.Sprintf("%d %d * * *", clock.Minute(), clock.Hour()), tz)
}

// Every is a run every interval, counted from anchor, or from 1970-01-01 00:00 UTC without one.
func Every(interval time.Duration, anchor ...time.Time) Schedule {
	s := Schedule{kind: "every", interval: interval, anchor: anchor}
	if len(anchor) > 1 {
		s.problem = "Every takes one anchor"
	}
	return s
}

// CatchUp says what happens to due times that passed while nothing handled them: CatchUpNone, CatchUpLatest, or a
// window, as ostro.CatchUp(24*time.Hour), within which each of them gets a run.
type CatchUp time.Duration

const (
	// CatchUpNone starts a run only when exactly one due time has passed since the last one handled.
	CatchUpNone CatchUp = 0
	// CatchUpLatest starts one run, for the latest due time.
	CatchUpLatest CatchUp = -1
)

// ir is the schedule as the description writes it, and what is wrong with it.
func (s Schedule) ir() (any, []string) {
	switch {
	case s.kind == "":
		return nil, nil
	case s.problem != "":
		return nil, []string{s.problem}
	case s.kind == "cron":
		var problems []string
		if why := cronProblem(s.expression); why != "" {
			problems = append(problems, fmt.Sprintf("cron `%s`: %s", s.expression, why))
		}
		if !knownTimeZone(s.tz) {
			problems = append(problems, fmt.Sprintf("unknown time zone `%s`", s.tz))
		}
		return map[string]any{"kind": "cron", "expression": s.expression, "tz": s.tz, "interval": false}, problems
	}
	var problems []string
	if s.interval < time.Second || s.interval > longest {
		problems = append(problems, "an interval must be between one second and ten years")
	}
	var anchor int64
	if len(s.anchor) == 1 {
		if year := s.anchor[0].UTC().Year(); year < 1 || year > 9998 {
			problems = append(problems, "the anchor of Every is out of range")
		}
		anchor = s.anchor[0].UnixMilli()
	}
	return map[string]any{
		"kind": "every", "ms": s.interval.Milliseconds(), "anchor": anchor, "interval": false,
	}, problems
}

// knownTimeZone goes by this machine's time zones, as the Python compiler does. Where it has none, the server's check
// is left to tell: it has the database that the runs go by.
func knownTimeZone(tz string) bool {
	if _, err := os.Stat(zoneinfo); err != nil {
		return true
	}
	file, err := os.Stat(filepath.Join(zoneinfo, tz))
	return err == nil && file.Mode().IsRegular() && filepath.IsLocal(tz)
}

var (
	months   = []string{"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}
	weekdays = []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
)

// cronProblem says what is wrong with a cron expression, or "".
func cronProblem(expression string) string {
	fields := strings.Fields(strings.ToLower(expression))
	if len(fields) != 5 {
		return "expected five fields"
	}
	days := slices.DeleteFunc(strings.Split(fields[2], ","), func(day string) bool { return day == "l" })
	err := cronField(fields[0], 0, 59, nil)
	if err == nil {
		err = cronField(fields[1], 0, 23, nil)
	}
	if err == nil && len(days) > 0 {
		err = cronField(strings.Join(days, ","), 1, 31, nil)
	}
	if err == nil {
		err = cronField(fields[3], 1, 12, months)
	}
	var plain []string
	for part := range strings.SplitSeq(fields[4], ",") {
		day, which, nth := strings.Cut(part, "#") // `5#3`: the third Friday
		switch {
		case !nth:
			plain = append(plain, part)
		case err == nil:
			if err = cronNumber(day, 0, 7, weekdays); err == nil {
				err = cronNumber(which, 1, 5, nil)
			}
		}
	}
	if err == nil && len(plain) > 0 {
		err = cronField(strings.Join(plain, ","), 0, 7, weekdays)
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

// cronField takes `*`, `5`, `1-5`, `22-2`, `*/15`, `10-30/5`, `5/10` and lists of them.
func cronField(text string, low, high int, names []string) error {
	for part := range strings.SplitSeq(text, ",") {
		values, step, stepped := strings.Cut(part, "/")
		if stepped {
			if err := cronNumber(step, 1, 127, nil); err != nil {
				return err
			}
		}
		if values == "*" {
			continue
		}
		start, end, ranged := strings.Cut(values, "-")
		if err := cronNumber(start, low, high, names); err != nil {
			return err
		}
		if ranged {
			if err := cronNumber(end, low, high, names); err != nil {
				return err
			}
		}
	}
	return nil
}

func cronNumber(text string, low, high int, names []string) error {
	value := low + slices.Index(names, text)
	if value < low {
		digits := strings.TrimLeft(text, "0123456789") == ""
		n, err := strconv.Atoi(text)
		if err != nil || !digits {
			return fmt.Errorf("`%s` is not understood", text)
		}
		value = n
	}
	if value < low || value > high {
		return fmt.Errorf("`%s` is not understood", text)
	}
	return nil
}
