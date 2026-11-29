package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TalariAnushka/conveyor/internal/api"
	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/testutil"
)

func do(t *testing.T, h http.Handler, method, path, body string, hdr map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAPI(t *testing.T) {
	b := testutil.Broker(t, broker.Options{})
	h := api.New(b, "test-node").Handler()

	rec := do(t, h, "POST", "/v1/jobs", `{"type":"echo","payload":{"x":1}}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("enqueue: %d %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("X-Conveyor-Node") != "test-node" {
		t.Fatal("missing node header")
	}
	var j broker.Job
	json.Unmarshal(rec.Body.Bytes(), &j)

	rec = do(t, h, "GET", "/v1/jobs/"+j.ID, "", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":"queued"`) {
		t.Fatalf("get: %d %s", rec.Code, rec.Body)
	}
	if rec = do(t, h, "GET", "/v1/jobs/nope", "", nil); rec.Code != 404 {
		t.Fatalf("missing job: %d", rec.Code)
	}

	// Idempotency: same key twice -> one job, second response is a 200 replay.
	hdr := map[string]string{"Idempotency-Key": "k1"}
	r1 := do(t, h, "POST", "/v1/jobs", `{"type":"echo"}`, hdr)
	r2 := do(t, h, "POST", "/v1/jobs", `{"type":"echo"}`, hdr)
	var a, c broker.Job
	json.Unmarshal(r1.Body.Bytes(), &a)
	json.Unmarshal(r2.Body.Bytes(), &c)
	if r1.Code != 202 || r2.Code != 200 || a.ID != c.ID || r2.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("idempotency: %d %d %s %s", r1.Code, r2.Code, a.ID, c.ID)
	}

	for _, bad := range []string{`{}`, `{"type":"x","unknown":1}`, `not json`, `{"type":"x","max_attempts":500}`} {
		if rec := do(t, h, "POST", "/v1/jobs", bad, nil); rec.Code != 400 {
			t.Fatalf("%s -> %d, want 400", bad, rec.Code)
		}
	}

	rec = do(t, h, "GET", "/v1/queues", "", nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"ready":2`) {
		t.Fatalf("queues: %s", rec.Body)
	}
	if rec = do(t, h, "POST", "/v1/jobs/"+j.ID+"/retry", "", nil); rec.Code != 409 {
		t.Fatalf("retry non-dead: %d", rec.Code)
	}
	if rec = do(t, h, "GET", "/healthz", "", nil); rec.Code != 200 {
		t.Fatalf("health: %d", rec.Code)
	}
	rec = do(t, h, "GET", "/metrics", "", nil)
	if !strings.Contains(rec.Body.String(), `conveyor_queue_jobs{queue="default",state="ready"} 2`) {
		t.Fatalf("metrics missing queue depth:\n%s", rec.Body)
	}
}

func TestPublicAccessPolicy(t *testing.T) {
	b := testutil.Broker(t, broker.Options{})
	h := api.NewWithOptions(b, "n", api.Options{
		AdminToken: "secret", PublicTypes: []string{"echo", "sleep"}, PublicQueues: []string{"demo"},
	}).Handler()
	admin := map[string]string{"Authorization": "Bearer secret"}
	wrong := map[string]string{"Authorization": "Bearer nope"}

	cases := []struct {
		name, body string
		hdr        map[string]string
		want       int
	}{
		{"public type and queue", `{"queue":"demo","type":"echo"}`, nil, 202},
		{"paid job type needs token", `{"queue":"demo","type":"llm.summarize","payload":{"text":"x"}}`, nil, 403},
		{"private queue needs token", `{"queue":"emails","type":"echo"}`, nil, 403},
		{"public attempt cap", `{"queue":"demo","type":"echo","max_attempts":50}`, nil, 403},
		{"public delay cap", `{"queue":"demo","type":"echo","delay_seconds":86400}`, nil, 403},
		{"wrong token is public", `{"queue":"emails","type":"echo"}`, wrong, 403},
		{"admin can do anything", `{"queue":"emails","type":"llm.summarize","payload":{"text":"x"}}`, admin, 202},
	}
	for _, c := range cases {
		if rec := do(t, h, "POST", "/v1/jobs", c.body, c.hdr); rec.Code != c.want {
			t.Errorf("%s: got %d (%s), want %d", c.name, rec.Code, rec.Body, c.want)
		}
	}
	// Reads stay open; retrying dead jobs does not.
	if rec := do(t, h, "GET", "/v1/queues", "", nil); rec.Code != 200 {
		t.Errorf("queues: %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/v1/jobs/x/retry", "", nil); rec.Code != 403 {
		t.Errorf("public retry: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/", "", nil); rec.Code != 200 || !strings.Contains(rec.Body.String(), "Conveyor") {
		t.Errorf("dashboard: %d", rec.Code)
	}
}

func TestBatchEnqueue(t *testing.T) {
	b := testutil.Broker(t, broker.Options{})
	h := api.NewWithOptions(b, "n", api.Options{
		AdminToken: "secret", PublicTypes: []string{"echo"}, PublicQueues: []string{"demo"},
	}).Handler()

	jobs := func(n int, typ string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = `{"queue":"demo","type":"` + typ + `"}`
		}
		return `{"jobs":[` + strings.Join(parts, ",") + `]}`
	}
	rec := do(t, h, "POST", "/v1/jobs/batch", jobs(100, "echo"), nil)
	var out struct{ IDs []string }
	json.Unmarshal(rec.Body.Bytes(), &out)
	if rec.Code != 202 || len(out.IDs) != 100 {
		t.Fatalf("batch: %d %d", rec.Code, len(out.IDs))
	}
	if rec := do(t, h, "POST", "/v1/jobs/batch", jobs(101, "echo"), nil); rec.Code != 400 {
		t.Fatalf("public batch over 100: %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/v1/jobs/batch", jobs(101, "echo"),
		map[string]string{"Authorization": "Bearer secret"}); rec.Code != 202 {
		t.Fatalf("admin batch of 101: %d", rec.Code)
	}
	// One forbidden job rejects the whole batch before anything is stored.
	mixed := `{"jobs":[{"queue":"demo","type":"echo"},{"queue":"demo","type":"llm.summarize"}]}`
	if rec := do(t, h, "POST", "/v1/jobs/batch", mixed, nil); rec.Code != 403 {
		t.Fatalf("mixed batch: %d", rec.Code)
	}
	rec = do(t, h, "GET", "/v1/queues", "", nil)
	if !strings.Contains(rec.Body.String(), `"enqueued":201`) {
		t.Fatalf("counters after batches: %s", rec.Body)
	}
}
