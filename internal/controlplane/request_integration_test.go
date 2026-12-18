//go:build integration

package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/loadforge/loadforge/internal/health"
	"github.com/loadforge/loadforge/internal/runstate"
	"github.com/loadforge/loadforge/internal/stubserver"
	"github.com/loadforge/loadforge/internal/timingtest"
	"github.com/loadforge/loadforge/internal/transport"
)

// TestIntegrationRequestHeadersBodyAndRedaction runs a JSON POST with an
// Authorization and an API-key header through the whole stack while the
// target stalls for 2s. Every request must reach the target intact, the
// stall must show in the results (CLAUDE.md workflow rule 2), and the
// secret must appear nowhere it is stored or shown: no Postgres table of
// the run's schema, no Redis key, neither API view, no log line.
func TestIntegrationRequestHeadersBodyAndRedaction(t *testing.T) {
	timingtest.Exclusive(t)
	logs := captureLog(t)
	e := newEnv(t)
	ids := e.addWorkers(2)
	c := e.controller()
	e.waitSeen(c, ids)
	api := httptest.NewServer(c.Handler())
	t.Cleanup(api.Close)

	const secret = "it-s3cr3t-bearer-9f2c"
	body := `{"order":{"id":42,"items":[1,2,3],"note":"` + strings.Repeat("x", 2048) + `"}}`
	e.stub.Expect(stubserver.Expectation{
		Method: http.MethodPost, Host: "orders.example.test", Body: []byte(body),
		Header: map[string]string{"Authorization": "Bearer " + secret, "X-Api-Key": secret,
			"Content-Type": "application/json", "X-Request-Tag": "loadforge-it"},
	})
	req := e.request(ids, func(r *RunRequest) {
		r.Method = http.MethodPost
		r.Headers = map[string]string{
			"Authorization": "Bearer " + secret, "X-Api-Key": secret,
			"Content-Type": "application/json", "X-Request-Tag": "loadforge-it", "Host": "orders.example.test",
		}
		r.Body = &body
	})
	var created struct{ ID string }
	if code := doJSON(t, "POST", api.URL+"/runs", req, &created); code != http.StatusAccepted {
		t.Fatalf("POST /runs: %d", code)
	}
	id := created.ID
	until(t, 20*time.Second, "RUNNING", func() bool { return e.state(id) == runstate.Running })
	time.Sleep(itConfig().StartLead + 4*time.Second)
	const stall = 2 * time.Second
	e.stub.Stall(stall)

	var live LiveView
	var v RunView
	until(t, 60*time.Second, "a verdict", func() bool {
		v = RunView{}
		doJSON(t, "GET", api.URL+"/runs/"+id, nil, &v)
		if v.State == string(runstate.Running) {
			doJSON(t, "GET", api.URL+"/runs/"+id+"/live", nil, &live)
		}
		return v.Verdict != ""
	})
	if v.State != string(runstate.Completed) {
		t.Fatalf("state %s, events %+v", v.State, v.Events)
	}

	// The request reached the target intact, every time.
	in, th, err := e.st.VerdictInputs(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	res, _ := health.Evaluate(in, th)
	if len(res.Invalid) != 0 || len(res.Unmeasured) != 0 {
		t.Errorf("verdict %s, invalid %v, unmeasured %v", v.Verdict, res.Invalid, res.Unmeasured)
	}
	r := v.Results
	if r == nil {
		t.Fatalf("no results (verdict %s)", v.Verdict)
	}
	matched, mismatched := e.stub.Counts()
	if r.Intended == 0 || matched != r.Intended || mismatched != 0 || r.OK != r.Intended {
		t.Errorf("intended %d ok %d; the target saw %d intact requests and %d altered", r.Intended, r.OK, matched, mismatched)
	}
	// The stall is in the tail, as for a GET.
	if r.MaxUS < (stall-20*time.Millisecond).Microseconds() || r.P99US < (1800*time.Millisecond).Microseconds() {
		t.Errorf("p99 %dµs max %dµs do not reflect the %v stall", r.P99US, r.MaxUS, stall)
	}

	// The stored config is the redacted PREPARE, body kept.
	var stored transport.Prepare
	if err := json.Unmarshal(v.Config, &stored); err != nil {
		t.Fatal(err)
	}
	if !stored.Redacted || stored.Headers["Authorization"] != transport.RedactedValue ||
		stored.Headers["X-Api-Key"] != transport.RedactedValue || string(stored.Body) != body {
		t.Errorf("stored config %+v", stored)
	}

	// The secret is nowhere it could be read back.
	found := map[string]bool{}
	for table, text := range dumpSchema(t, e.dsn) {
		if strings.Contains(text, secret) {
			found["postgres table "+table] = true
		}
	}
	keys, err := e.rdb.Keys(context.Background(), "*"+id+"*").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if h, _ := e.rdb.HGetAll(context.Background(), k).Result(); strings.Contains(mustString(h), secret) {
			found["redis "+k] = true
		}
		if s, _ := e.rdb.Get(context.Background(), k).Result(); strings.Contains(s, secret) {
			found["redis "+k] = true
		}
	}
	for what, b := range map[string][]byte{
		"GET /runs/{id}":      mustJSON(v),
		"GET /runs/{id}/live": mustJSON(live),
		"logs":                []byte(logs.String()),
	} {
		if bytes.Contains(b, []byte(secret)) {
			found[what] = true
		}
	}
	for where := range found {
		t.Errorf("the secret header value is stored or shown in %s", where)
	}
}

// dumpSchema returns every row of every table in the test's schema as
// text, by table.
func dumpSchema(t *testing.T, dsn string) map[string]string {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	rows, err := pool.Query(ctx, `SELECT table_name FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'`)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) == 0 {
		t.Fatal("no tables in the test schema")
	}
	out := map[string]string{}
	for _, tb := range tables {
		var text string
		if err := pool.QueryRow(ctx, `SELECT coalesce(string_agg(t::text, E'\n'), '') FROM `+pgx.Identifier{tb}.Sanitize()+` t`).Scan(&text); err != nil {
			t.Fatalf("%s: %v", tb, err)
		}
		out[tb] = text
	}
	return out
}

func mustString(m map[string]string) string { return string(mustJSON(m)) }
