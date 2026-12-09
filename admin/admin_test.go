package admin

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/aryan-choudhary3232/goqueue"
	"github.com/jackc/pgx/v5/pgxpool"
)

func setup(t *testing.T) (*goqueue.Client, http.Handler) {
	t.Helper()
	url := os.Getenv("GOQUEUE_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("GOQUEUE_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	schema := "a_" + hex.EncodeToString(b)
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	cfg, _ := pgxpool.ParseConfig(url)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	if err := goqueue.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	c := goqueue.NewClient(pool)
	return c, NewHandler(c, Options{AllowedOrigin: "http://localhost:3000"})
}

func do(t *testing.T, h http.Handler, method, path, body string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s %s: response is not JSON: %s", method, path, rec.Body.String())
		}
	}
	return rec, out
}

func TestEnqueueListGetDelete(t *testing.T) {
	_, h := setup(t)

	rec, out := do(t, h, "POST", "/api/jobs", `{"kind":"email.send","queue":"mail","payload":{"to":"x@y.z"},"priority":2}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("enqueue: %d %v", rec.Code, out)
	}
	job := out["job"].(map[string]any)
	id := int64(job["id"].(float64))
	if job["queue"] != "mail" || job["status"] != "pending" {
		t.Fatalf("job: %v", job)
	}

	rec, out = do(t, h, "GET", "/api/jobs?status=pending&queue=mail", "")
	if rec.Code != 200 || len(out["jobs"].([]any)) != 1 {
		t.Fatalf("list: %d %v", rec.Code, out)
	}
	if rec, _ := do(t, h, "GET", "/api/jobs?status=bogus", ""); rec.Code != 400 {
		t.Fatalf("bad status filter: %d", rec.Code)
	}

	path := "/api/jobs/" + jsonNum(id)
	if rec, _ := do(t, h, "GET", path, ""); rec.Code != 200 {
		t.Fatalf("get: %d", rec.Code)
	}
	// Retrying a pending job is a conflict.
	if rec, _ := do(t, h, "POST", path+"/retry", ""); rec.Code != http.StatusConflict {
		t.Fatalf("retry pending: %d", rec.Code)
	}
	if rec, _ := do(t, h, "DELETE", path, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec, _ := do(t, h, "GET", path, ""); rec.Code != 404 {
		t.Fatalf("get deleted: %d", rec.Code)
	}
	if rec, _ := do(t, h, "GET", "/api/jobs/abc", ""); rec.Code != 400 {
		t.Fatalf("bad id: %d", rec.Code)
	}
}

func TestEnqueueValidationAndIdempotency(t *testing.T) {
	_, h := setup(t)
	for _, body := range []string{`{}`, `{"kind":"x","unknown":1}`, `not json`, `{"kind":"x","delay_seconds":-1}`, `{"kind":"x","max_attempts":-3}`} {
		if rec, _ := do(t, h, "POST", "/api/jobs", body); rec.Code != 400 {
			t.Errorf("body %s: got %d, want 400", body, rec.Code)
		}
	}
	body := `{"kind":"charge","idempotency_key":"order-1"}`
	if rec, _ := do(t, h, "POST", "/api/jobs", body); rec.Code != 201 {
		t.Fatalf("first: %d", rec.Code)
	}
	rec, out := do(t, h, "POST", "/api/jobs", body)
	if rec.Code != 200 || out["duplicate"] != true {
		t.Fatalf("duplicate: %d %v", rec.Code, out)
	}
}

func TestStatsHealthAndCORS(t *testing.T) {
	c, h := setup(t)
	_, _ = c.Enqueue(context.Background(), "k", nil, goqueue.WithQueue("q"))

	rec, out := do(t, h, "GET", "/api/stats", "")
	if rec.Code != 200 {
		t.Fatalf("stats: %d", rec.Code)
	}
	qs := out["queues"].([]any)
	if len(qs) != 1 || qs[0].(map[string]any)["pending"].(float64) != 1 {
		t.Fatalf("stats body: %v", out)
	}
	if rec, _ := do(t, h, "GET", "/healthz", ""); rec.Code != 200 {
		t.Fatalf("health: %d", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
		t.Fatalf("CORS header = %q", got)
	}
	req := httptest.NewRequest("OPTIONS", "/api/jobs", bytes.NewReader(nil))
	pre := httptest.NewRecorder()
	h.ServeHTTP(pre, req)
	if pre.Code != http.StatusNoContent {
		t.Fatalf("preflight: %d", pre.Code)
	}
}

func jsonNum(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}
