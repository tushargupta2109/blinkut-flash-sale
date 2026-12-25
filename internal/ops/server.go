package ops

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tushargupta2109/blinkut-flash-sale/internal/httpx"
)

type explainInput struct {
	Question string `json:"question" jsonschema:"The question, with a time in India if there is one, such as: why did checkout errors spike at 20:03?"`
}

type timelineInput struct {
	ID string `json:"id" jsonschema:"An order id (ord_...) or a request id (req_...)"`
}

type timelineOutput struct {
	Lines []Line `json:"lines"`
}

type recentInput struct {
	Minutes int `json:"minutes" jsonschema:"How many minutes to look back, from 1 to 360"`
}

// mcpServer offers the same evidence to any AI assistant. Every tool only reads.
func (c *Copilot) mcpServer() *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "blinkut-ops", Version: "1.0.0"}, nil)
	mcp.AddTool(s, &mcp.Tool{
		Name:        "explain_errors",
		Description: "Explains what went wrong around a time: the likely cause, grouped errors, failed orders, and the period before for comparison.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in explainInput) (*mcp.CallToolResult, Answer, error) {
		from, to := Period(in.Question, time.Now())
		r, err := c.Investigate(ctx, from, to)
		// The caller is an AI itself, so it gets the evidence and does not need Claude.
		return nil, Answer{Answer: byRules(r), Source: "rules", Evidence: r}, err
	})
	mcp.AddTool(s, &mcp.Tool{
		Name:        "order_timeline",
		Description: "Lists every log line about one purchase, across all services, in order of time.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in timelineInput) (*mcp.CallToolResult, timelineOutput, error) {
		lines, err := c.Timeline(ctx, in.ID)
		return nil, timelineOutput{Lines: lines}, err
	})
	mcp.AddTool(s, &mcp.Tool{
		Name:        "recent_health",
		Description: "Shows traffic, response times, errors and finished orders for the last minutes.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in recentInput) (*mcp.CallToolResult, Report, error) {
		now := time.Now()
		r, err := c.Investigate(ctx, now.Add(-time.Duration(in.Minutes)*time.Minute), now)
		return nil, r, err
	})
	return s
}

func (c *Copilot) Handler(token string) http.Handler {
	api := http.NewServeMux()
	api.HandleFunc("POST /internal/ask", func(w http.ResponseWriter, r *http.Request) {
		var in explainInput
		if !httpx.ReadJSON(w, r, &in) {
			return
		}
		in.Question = strings.TrimSpace(in.Question)
		if in.Question == "" || len(in.Question) > 500 {
			httpx.WriteError(w, http.StatusBadRequest, "bad_request", "a question of up to 500 characters is required")
			return
		}
		a, err := c.Ask(r.Context(), in.Question)
		if err != nil {
			c.log.ErrorContext(r.Context(), "could not investigate", "error", err)
			httpx.WriteError(w, http.StatusServiceUnavailable, "unavailable", "logs could not be read, please try again")
			return
		}
		httpx.WriteJSON(w, http.StatusOK, a)
	})
	server := c.mcpServer()
	api.Handle("/internal/mcp", mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	root.Handle("/internal/", httpx.RequireToken(token, api))
	return root
}
