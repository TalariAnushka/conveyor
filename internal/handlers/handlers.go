// Package handlers contains the built-in job types a worker can run.
// Handlers must be idempotent: Conveyor delivers at least once.
package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/worker"
)

// Register adds every built-in handler to r.
func Register(r worker.Registry) {
	r["echo"] = Echo
	r["sleep"] = Sleep
	r["flaky"] = Flaky
	r["llm.summarize"] = Summarize
}

// Echo returns its payload unchanged.
func Echo(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
	return j.Payload, nil
}

// Sleep waits payload.ms milliseconds (respecting cancellation). Useful for
// load tests and for the chaos demo, where workers are killed mid-job.
func Sleep(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
	var p struct {
		MS int `json:"ms"`
	}
	_ = json.Unmarshal(j.Payload, &p)
	p.MS = max(0, min(p.MS, 60_000)) // at most a minute, so nobody can park workers
	select {
	case <-time.After(time.Duration(p.MS) * time.Millisecond):
		return json.RawMessage(fmt.Sprintf(`{"slept_ms":%d}`, p.MS)), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Flaky fails with probability payload.fail_rate (default 0.5), to exercise
// retries, backoff and the dead-letter queue.
func Flaky(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
	p := struct {
		FailRate float64 `json:"fail_rate"`
	}{FailRate: 0.5}
	_ = json.Unmarshal(j.Payload, &p)
	if rand.Float64() < p.FailRate {
		return nil, fmt.Errorf("flaky: simulated failure on attempt %d", j.Attempts)
	}
	return json.RawMessage(fmt.Sprintf(`{"ok":true,"attempt":%d}`, j.Attempts)), nil
}

// Summarize summarises payload.text with an LLM via Groq's OpenAI-compatible
// API when GROQ_API_KEY is set; otherwise it returns a deterministic stub so
// the demo works offline.
func Summarize(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
	var p struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(j.Payload, &p); err != nil || strings.TrimSpace(p.Text) == "" {
		return nil, errors.New("payload.text is required")
	}
	key := os.Getenv("GROQ_API_KEY")
	if key == "" {
		words := strings.Fields(p.Text)
		if len(words) > 20 {
			words = words[:20]
		}
		return json.Marshal(map[string]string{"summary": strings.Join(words, " ") + "...", "model": "stub"})
	}
	model := os.Getenv("GROQ_MODEL")
	if model == "" {
		model = "llama-3.1-8b-instant"
	}
	body, _ := json.Marshal(map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "system", "content": "Summarise the user's text in 2-3 sentences."},
			{"role": "user", "content": p.Text},
		},
		"temperature": 0.2,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://api.groq.com/openai/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err // network error: retried with backoff
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return nil, fmt.Errorf("groq: retryable status %d", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("groq: status %d", resp.StatusCode)
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || len(out.Choices) == 0 {
		return nil, fmt.Errorf("groq: bad response: %v", err)
	}
	return json.Marshal(map[string]string{"summary": out.Choices[0].Message.Content, "model": model})
}
