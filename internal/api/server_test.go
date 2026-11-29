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
