package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"
)

// Sources reads logs from Loki and metrics from Prometheus.
type Sources struct {
	LokiURL, PrometheusURL string
	HTTP                   *http.Client
}

const maxLines = 5000 // Loki's own limit for one query

// Line is one log line of any of our services.
type Line struct {
	Time      time.Time `json:"time"`
	Service   string    `json:"service"`
	Level     string    `json:"level"`
	Msg       string    `json:"msg"`
	Error     string    `json:"error,omitempty"`
	RequestID string    `json:"request_id,omitempty"`
	OrderID   string    `json:"order_id,omitempty"`
	Status    any       `json:"status,omitempty"` // a number for requests, a word for orders
	Reason    string    `json:"reason,omitempty"`
	Route     string    `json:"route,omitempty"`
	Path      string    `json:"path,omitempty"`
	Ms        float64   `json:"ms,omitempty"`
}

func (s Sources) get(ctx context.Context, base, path string, q url.Values, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path+"?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	res, err := s.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 32<<20))
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s gave status %d: %.200s", path, res.StatusCode, body)
	}
	return json.Unmarshal(body, out)
}

// logs returns matching lines, oldest first.
func (s Sources) logs(ctx context.Context, query string, from, to time.Time) ([]Line, error) {
	var out struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	err := s.get(ctx, s.LokiURL, "/loki/api/v1/query_range", url.Values{
		"query": {query}, "limit": {strconv.Itoa(maxLines)}, "direction": {"forward"},
		"start": {strconv.FormatInt(from.UnixNano(), 10)}, "end": {strconv.FormatInt(to.UnixNano(), 10)},
	}, &out)
	if err != nil {
		return nil, fmt.Errorf("read logs: %w", err)
	}
	var lines []Line
	for _, stream := range out.Data.Result {
		for _, v := range stream.Values {
			var l Line
			if json.Unmarshal([]byte(v[1]), &l) == nil {
				l.Time = l.Time.In(IST)
				lines = append(lines, l)
			}
		}
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Time.Before(lines[j].Time) })
	return lines, nil
}

type sample struct {
	labels map[string]string
	value  float64
}

func (s Sources) metric(ctx context.Context, query string, at time.Time) ([]sample, error) {
	var out struct {
		Data struct {
			Result []struct {
				Metric map[string]string  `json:"metric"`
				Value  [2]json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	err := s.get(ctx, s.PrometheusURL, "/api/v1/query", url.Values{
		"query": {query}, "time": {strconv.FormatInt(at.Unix(), 10)},
	}, &out)
	if err != nil {
		return nil, fmt.Errorf("read metrics: %w", err)
	}
	var samples []sample
	for _, r := range out.Data.Result {
		var text string
		if json.Unmarshal(r.Value[1], &text) != nil {
			continue
		}
		// NaN is what Prometheus says when there was no traffic at all.
		if v, err := strconv.ParseFloat(text, 64); err == nil && v == v {
			samples = append(samples, sample{r.Metric, v})
		}
	}
	return samples, nil
}
