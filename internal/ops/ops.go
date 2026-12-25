// Package ops answers questions about what went wrong, such as "why did checkout
// errors spike at 20:03?". Plain code collects the evidence from logs and metrics.
// Claude may then put it into words, but it never supplies a fact.
package ops

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Problem is a group of log lines that say the same thing.
type Problem struct {
	Service string    `json:"service"`
	What    string    `json:"what"`
	Count   int       `json:"count"`
	First   time.Time `json:"first_seen"`
	Last    time.Time `json:"last_seen"`
	Example string    `json:"example_request_id,omitempty"`
}

type RouteHealth struct {
	Service  string  `json:"service"`
	Route    string  `json:"route"`
	Requests float64 `json:"requests"`
	P95Ms    float64 `json:"p95_ms"`
}

// Report is the evidence for one period. The period before it, of the same length,
// shows what was normal.
type Report struct {
	From            time.Time      `json:"from"`
	To              time.Time      `json:"to"`
	Problems        []Problem      `json:"problems"`
	ProblemsBefore  int            `json:"problem_count_in_period_before"`
	ProblemsNow     int            `json:"problem_count_in_period"`
	WorstMinute     string         `json:"worst_minute,omitempty"`
	WorstMinuteHits int            `json:"worst_minute_problem_count,omitempty"`
	OrdersFinished  map[string]int `json:"orders_finished"`
	Refused         map[string]int `json:"requests_refused_on_purpose"`
	Routes          []RouteHealth  `json:"busiest_routes"`
	Notes           []string       `json:"notes,omitempty"`
}

var IST = time.FixedZone("IST", 5*3600+1800)

const problemQuery = `{service=~".+"} | json | level=~"WARN|ERROR"`

// Investigate collects the evidence for a period.
func (s Sources) Investigate(ctx context.Context, from, to time.Time) (Report, error) {
	if !from.Before(to) || to.Sub(from) > 6*time.Hour {
		return Report{}, errors.New("the period must be between 0 and 6 hours long")
	}
	r := Report{From: from.In(IST), To: to.In(IST), OrdersFinished: map[string]int{}, Refused: map[string]int{}}
	lines, err := s.logs(ctx, problemQuery, from, to)
	if err != nil {
		return r, err
	}
	r.ProblemsNow = len(lines)
	if len(lines) == maxLines {
		r.Notes = append(r.Notes, fmt.Sprintf("There were more than %d problem lines, so the counts are too low.", maxLines))
	}
	r.Problems = group(lines)
	r.WorstMinute, r.WorstMinuteHits = worstMinute(lines)

	before, err := s.logs(ctx, problemQuery, from.Add(-to.Sub(from)), from)
	if err != nil {
		return r, err
	}
	r.ProblemsBefore = len(before)

	moved, err := s.logs(ctx, `{service="checkout"} | json | msg="order moved" | status=~"CONFIRMED|CANCELLED|REFUNDED"`, from, to)
	if err != nil {
		return r, err
	}
	for _, l := range moved {
		key := fmt.Sprint(l.Status)
		if l.Reason != "" {
			key += " (" + l.Reason + ")"
		}
		r.OrdersFinished[key]++
	}

	// The logs are enough for an answer, so missing metrics are only a note.
	if err := s.addMetrics(ctx, &r, from, to); err != nil {
		r.Notes = append(r.Notes, "Metrics were not available: "+err.Error())
	}
	return r, nil
}

func (s Sources) addMetrics(ctx context.Context, r *Report, from, to time.Time) error {
	period := fmt.Sprintf("[%ds]", int(to.Sub(from).Seconds()))
	count, err := s.metric(ctx, `topk(8, sum by (job, route) (increase(http_requests_total{route!~".*healthz"}`+period+`)))`, to)
	if err != nil {
		return err
	}
	p95, err := s.metric(ctx, `histogram_quantile(0.95, sum by (job, route, le) (rate(http_request_seconds_bucket`+period+`)))`, to)
	if err != nil {
		return err
	}
	slow := map[string]float64{}
	for _, m := range p95 {
		slow[m.labels["job"]+m.labels["route"]] = m.value
	}
	for _, m := range count {
		if m.value >= 1 {
			r.Routes = append(r.Routes, RouteHealth{
				Service: m.labels["job"], Route: m.labels["route"], Requests: math.Round(m.value),
				P95Ms: math.Round(slow[m.labels["job"]+m.labels["route"]] * 1000),
			})
		}
	}
	refused, err := s.metric(ctx, `sum by (why) (increase(gateway_refused_total`+period+`))`, to)
	if err != nil {
		return err
	}
	for _, m := range refused {
		if m.value >= 1 {
			r.Refused[m.labels["why"]] = int(math.Round(m.value))
		}
	}
	return nil
}

var (
	ourIDs  = regexp.MustCompile(`\b(ord|rsv|pay|evt|req|usr)_[A-Z0-9]+`)
	numbers = regexp.MustCompile(`:\d{4,5}->|:\d{4,5}\b`)
)

// group puts lines together that differ only in ids and ports.
func group(lines []Line) []Problem {
	byWhat := map[string]*Problem{}
	for _, l := range lines {
		what := l.Msg
		switch {
		case l.Error != "":
			what += ": " + l.Error
		case l.Route != "":
			what = fmt.Sprintf("%s answered %v", l.Route, l.Status)
		}
		what = numbers.ReplaceAllString(ourIDs.ReplaceAllString(what, "${1}_…"), "")
		key := l.Service + "\x00" + what
		p := byWhat[key]
		if p == nil {
			p = &Problem{Service: l.Service, What: what, First: l.Time.In(IST), Example: l.RequestID}
			byWhat[key] = p
		}
		p.Count++
		p.Last = l.Time.In(IST)
	}
	out := make([]Problem, 0, len(byWhat))
	for _, p := range byWhat {
		out = append(out, *p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].First.Before(out[j].First)
	})
	return out[:min(len(out), 10)]
}

func worstMinute(lines []Line) (string, int) {
	perMinute := map[string]int{}
	worst, most := "", 0
	for _, l := range lines {
		m := l.Time.In(IST).Format("15:04")
		perMinute[m]++
		if perMinute[m] > most {
			worst, most = m, perMinute[m]
		}
	}
	return worst, most
}

var validID = regexp.MustCompile(`^[A-Za-z0-9_-]{4,64}$`)

// Timeline returns everything the logs say about one purchase, given its order id or
// request id, for the last 24 hours.
func (s Sources) Timeline(ctx context.Context, id string) ([]Line, error) {
	if !validID.MatchString(id) { // it goes into a query, so it must be plain
		return nil, errors.New("that is not an order id or request id")
	}
	to := time.Now()
	from := to.Add(-24 * time.Hour)
	lines, err := s.logs(ctx, `{service=~".+"} |= "`+id+`"`, from, to)
	if err != nil {
		return nil, err
	}
	for _, l := range lines {
		if l.RequestID != "" && l.RequestID != id && validID.MatchString(l.RequestID) && l.Msg == "order moved" {
			return s.logs(ctx, `{service=~".+"} |= "`+l.RequestID+`"`, from, to)
		}
	}
	return lines, nil
}

var clock = regexp.MustCompile(`(?i)\b(\d{1,2}):(\d{2})\s*(am|pm)?\b`)

// Period finds the time that a question is about: five minutes either side of a
// clock time in India, or else the last 15 minutes.
func Period(question string, now time.Time) (from, to time.Time) {
	now = now.In(IST)
	m := clock.FindStringSubmatch(question)
	if m == nil {
		return now.Add(-15 * time.Minute), now
	}
	var hour, minute int
	fmt.Sscan(m[1], &hour)   //nolint:errcheck // the pattern allows only digits
	fmt.Sscan(m[2], &minute) //nolint:errcheck
	switch strings.ToLower(m[3]) {
	case "pm":
		if hour < 12 {
			hour += 12
		}
	case "am":
		if hour == 12 {
			hour = 0
		}
	}
	if hour > 23 || minute > 59 {
		return now.Add(-15 * time.Minute), now
	}
	at := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, IST)
	if at.After(now) || strings.Contains(strings.ToLower(question), "yesterday") {
		at = at.AddDate(0, 0, -1)
	}
	from, to = at.Add(-5*time.Minute), at.Add(6*time.Minute) // to the end of that minute
	if to.After(now) {
		to = now
	}
	return from, to
}
