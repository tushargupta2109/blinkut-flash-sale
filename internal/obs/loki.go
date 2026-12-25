package obs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"
)

// Loki is a writer that sends log lines to Loki in the background. Logging must
// never slow down or stop a sale. So if Loki is slow or down, lines are dropped here
// and only the copy on standard output remains.
type Loki struct {
	url, service string
	lines        chan [2]string // time in nanoseconds, line
	done         chan struct{}
	http         *http.Client
}

func NewLoki(url, service string) *Loki {
	l := &Loki{
		url: url + "/loki/api/v1/push", service: service,
		lines: make(chan [2]string, 10_000), done: make(chan struct{}),
		http: &http.Client{Timeout: 5 * time.Second},
	}
	go l.run()
	return l
}

func (l *Loki) Write(p []byte) (int, error) {
	line := [2]string{strconv.FormatInt(time.Now().UnixNano(), 10), string(bytes.TrimRight(p, "\n"))}
	select {
	case l.lines <- line:
	default:
	}
	return len(p), nil
}

// Close sends what is left. Nothing may be written after it.
func (l *Loki) Close(ctx context.Context) {
	close(l.lines)
	select {
	case <-l.done:
	case <-ctx.Done():
	}
}

func (l *Loki) run() {
	defer close(l.done)
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	var batch [][2]string
	send := func() {
		if len(batch) == 0 {
			return
		}
		if err := l.push(batch); err != nil {
			// Not through the logger, because that would come straight back here.
			fmt.Fprintf(os.Stderr, "could not send %d log lines to Loki: %v\n", len(batch), err)
		}
		batch = nil
	}
	for {
		select {
		case line, open := <-l.lines:
			if !open {
				send()
				return
			}
			if batch = append(batch, line); len(batch) >= 1000 {
				send()
			}
		case <-tick.C:
			send()
		}
	}
}

func (l *Loki) push(batch [][2]string) error {
	body, err := json.Marshal(map[string]any{"streams": []any{map[string]any{
		"stream": map[string]string{"service": l.service}, "values": batch,
	}}})
	if err != nil {
		return err
	}
	res, err := l.http.Post(l.url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("status %d", res.StatusCode)
	}
	return nil
}
