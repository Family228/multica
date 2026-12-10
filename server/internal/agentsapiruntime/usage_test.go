package agentsapiruntime

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
)

func int64Ptr(v int64) *int64 {
	return &v
}

func outputSession(total int64, models ...modelUsage) *sessionUsage {
	return &sessionUsage{tokenCounts: tokenCounts{Output: int64Ptr(total)}, Models: models}
}

func modelOutput(model string, output int64) modelUsage {
	return modelUsage{Model: model, tokenCounts: tokenCounts{Output: int64Ptr(output)}}
}

func TestUsageParsesOutputOnlyCredit(t *testing.T) {
	var e event
	body := `{"id":"x","type":"session.usage","usage":{"input_tokens":1000,"cache_read_input_tokens":20,"cache_creation_input_tokens":10,"output_tokens":1005,"list_cost":{"amount":"99","currency":"CNY"}}}`
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		t.Fatal(err)
	}
	rows, ok := e.Usage.taskRows(nil, nil)
	if !ok || len(rows) != 1 || rows[0].Credits == nil || *rows[0].Credits != 1_005_000 || rows[0].Model != "" {
		t.Fatalf("output-only usage = %+v", rows)
	}
}

func TestUsageRowCarriesOnlyCredits(t *testing.T) {
	rows, ok := outputSession(3, modelOutput("gpt-5", 3)).taskRows(nil, nil)
	if !ok || len(rows) != 1 || rows[0].Credits == nil || *rows[0].Credits != 3_000 {
		t.Fatalf("usage row = %+v", rows)
	}
	raw, err := json.Marshal(rows[0])
	if err != nil {
		t.Fatal(err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatal(err)
	}
	for _, banned := range []string{"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "cost_cny_fen", "cost_usd_ticks"} {
		if _, ok := keys[banned]; ok {
			t.Fatalf("usage row serialized %s: %s", banned, raw)
		}
	}
	if len(keys) != 3 {
		t.Fatalf("usage row keys = %v, want provider/model/credits", keys)
	}
}

func TestSessionUsageCreditsFollowOutput(t *testing.T) {
	base := outputSession(6)
	rows, ok := outputSession(10).taskRows(base, nil)
	if !ok || len(rows) != 1 || rows[0].Credits == nil || *rows[0].Credits != 4_000 {
		t.Fatalf("continued usage = %+v", rows)
	}

	rows, ok = outputSession(0).taskRows(nil, nil)
	if !ok || len(rows) != 1 || rows[0].Credits == nil || *rows[0].Credits != 0 {
		t.Fatalf("zero output lost its zero credit: %+v", rows)
	}

	missing := outputSession(0)
	missing.Output = nil
	if rows, ok := missing.taskRows(nil, nil); ok || len(rows) != 0 {
		t.Fatalf("missing output was billed: %+v", rows)
	}

	if rows, ok := outputSession(4).taskRows(base, nil); ok || len(rows) != 0 {
		t.Fatalf("stale snapshot was billed: %+v", rows)
	}
	rows, ok = outputSession(6).taskRows(base, nil)
	if !ok || len(rows) != 1 || rows[0].Credits == nil || *rows[0].Credits != 0 {
		t.Fatalf("explicit zero increment lost its zero credit: %+v", rows)
	}

	current := run{UsageBase: base}
	current.advanceUsageBase(outputSession(4))
	current.advanceUsageBase(missing)
	if current.UsageBase != base {
		t.Fatal("stale or incomplete receipt replaced the baseline")
	}
	fresh := run{}
	fresh.advanceUsageBase(missing)
	if fresh.UsageBase != nil {
		t.Fatal("incomplete receipt became the baseline")
	}
	fresh.advanceUsageBase(outputSession(3))
	if fresh.UsageBase == nil {
		t.Fatal("complete receipt did not become the baseline")
	}
}

func TestSessionUsageBoundariesAndReplay(t *testing.T) {
	ctx := context.Background()
	stored := map[string]usageRow{}
	failNext := false
	posts := 0
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if failNext {
			failNext = false
			http.Error(w, "retry", 503)
			return
		}
		var payload struct {
			Usage    []json.RawMessage
			Snapshot bool
			Replace  string `json:"replace_provider"`
		}
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil || !payload.Snapshot || payload.Replace != Provider || len(payload.Usage) != 1 {
			t.Errorf("invalid snapshot %+v, %v", payload, err)
			return
		}
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(payload.Usage[0], &keys); err != nil {
			t.Errorf("invalid usage row %s: %v", payload.Usage[0], err)
			return
		}
		for _, banned := range []string{"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "cost_cny_fen", "cost_usd_ticks"} {
			if _, ok := keys[banned]; ok {
				t.Errorf("usage row leaked %s: %s", banned, payload.Usage[0])
				return
			}
		}
		var row usageRow
		if err := json.Unmarshal(payload.Usage[0], &row); err != nil {
			t.Errorf("invalid usage row %s: %v", payload.Usage[0], err)
			return
		}
		stored[req.URL.Path] = row
		posts++
	}))
	defer sink.Close()
	api, err := newAPI(sink.URL, "test", "")
	if err != nil {
		t.Fatal(err)
	}
	b := Bridge{multica: api}
	one := event{ID: "one", Type: "session.usage", Usage: outputSession(2, modelOutput("gpt-5", 2))}
	two := event{ID: "two", Type: "session.usage", Usage: outputSession(6, modelOutput("gpt-5", 6))}
	three := event{ID: "three", Type: "session.usage", Usage: outputSession(10, modelOutput("gpt-5", 10))}
	first := &run{TaskID: "first", InputEventID: "input1", Started: true}
	second := &run{TaskID: "second", InputEventID: "input2", Continued: true, UsageBase: one.Usage}
	forward := func(r *run, e event) {
		t.Helper()
		if err := b.forwardEvent(ctx, r, e); err != nil {
			t.Fatal(err)
		}
	}
	forward(first, one)
	forward(second, one) // Previous idle arrives before the new input starts.
	second.Started = true
	failNext = true
	if err := b.forwardEvent(ctx, second, two); err == nil {
		t.Fatal("lost failed usage delivery")
	}
	forward(second, two) // Usage is visible before approval and before terminal delivery.
	idle := event{Type: "session.status_idle"}
	idle.StopReason.Type = "requires_action"
	forward(second, idle)
	if row := stored["/api/daemon/tasks/second/usage"]; row.Model != "gpt-5" || row.Credits == nil || *row.Credits != 4_000 {
		t.Fatalf("waiting snapshot: %+v", row)
	}
	raw, err := json.Marshal(second)
	if err != nil {
		t.Fatal(err)
	}
	var resumed run
	if err := json.Unmarshal(raw, &resumed); err != nil {
		t.Fatal(err)
	}
	forward(&resumed, two)
	forward(&resumed, three)
	forward(&resumed, two)
	forward(&resumed, event{Type: "session.status_terminated"})
	if posts != 3 || resumed.Outcome != "failed" {
		t.Fatalf("posts=%d outcome=%s", posts, resumed.Outcome)
	}
	a, z := stored["/api/daemon/tasks/first/usage"], stored["/api/daemon/tasks/second/usage"]
	if a.Model != "gpt-5" || a.Credits == nil || *a.Credits != 2_000 ||
		z.Model != "gpt-5" || z.Credits == nil || *z.Credits != 8_000 {
		t.Fatalf("task rows %+v %+v", a, z)
	}
	// A continued run whose GET carried no usable baseline adopts its first
	// complete snapshot instead of billing earlier turns again, then reports
	// only the increment over that baseline.
	old := &run{TaskID: "old", Continued: true, Started: true}
	forward(old, three)
	if posts != 3 {
		t.Fatalf("adopted baseline was billed: posts=%d", posts)
	}
	forward(old, event{ID: "four", Type: "session.usage", Usage: outputSession(13, modelOutput("gpt-5", 13))})
	if posts != 4 || stored["/api/daemon/tasks/old/usage"].Credits == nil || *stored["/api/daemon/tasks/old/usage"].Credits != 3_000 {
		t.Fatalf("continuation increment = posts=%d rows=%+v", posts, stored["/api/daemon/tasks/old/usage"])
	}
	forward(&resumed, event{Type: "session.usage", ID: "missing"})
	if posts != 4 {
		t.Fatal("unknown usage was billed")
	}
}

func TestUsageRecoveryHistoryAndModelSplit(t *testing.T) {
	base := outputSession(6, modelOutput("gpt-5", 4), modelOutput("other", 2))
	current := run{UsageBase: base}
	current.advanceUsageBase(outputSession(4, modelOutput("gpt-5", 4)))
	if current.UsageBase != base {
		t.Fatal("history rewound the baseline")
	}
	current.advanceUsageBase(outputSession(8, modelOutput("gpt-5", 6), modelOutput("other", 2)))
	if current.UsageBase == base {
		t.Fatal("complete history did not advance the baseline")
	}

	finish := outputSession(12, modelOutput("gpt-5", 9), modelOutput("other", 3))
	rows, ok := finish.taskRows(current.UsageBase, nil)
	if !ok || len(rows) != 2 ||
		rows[0].Model != "gpt-5" || rows[0].Credits == nil || *rows[0].Credits != 3_000 ||
		rows[1].Model != "other" || rows[1].Credits == nil || *rows[1].Credits != 1_000 {
		t.Fatalf("model credit split = %+v", rows)
	}

	unbalanced := outputSession(10, modelOutput("gpt-5", 5), modelOutput("other", 2))
	rows, ok = unbalanced.taskRows(base, nil)
	if !ok || len(rows) != 2 ||
		rows[0].Model != "gpt-5" || rows[0].Credits == nil || *rows[0].Credits != 1_000 ||
		rows[1].Model != "" || rows[1].Credits == nil || *rows[1].Credits != 3_000 {
		t.Fatalf("under-attributed model receipts lost a provable slice: %+v", rows)
	}

	overshoot := outputSession(10, modelOutput("gpt-5", 9), modelOutput("other", 3))
	rows, ok = overshoot.taskRows(base, nil)
	if !ok || len(rows) != 1 || rows[0].Model != "" || rows[0].Credits == nil || *rows[0].Credits != 4_000 {
		t.Fatalf("overshooting model receipts = %+v", rows)
	}
}

type usageCapture struct {
	posts int
	rows  []usageRow
	fail  bool
}

func (c *usageCapture) bridge(t *testing.T) *Bridge {
	t.Helper()
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if c.fail {
			c.fail = false
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		var payload struct {
			Usage    []usageRow
			Snapshot bool
			Replace  string `json:"replace_provider"`
		}
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil || !payload.Snapshot || payload.Replace != Provider {
			t.Errorf("invalid usage snapshot %+v: %v", payload, err)
			http.Error(w, "invalid", http.StatusBadRequest)
			return
		}
		c.rows = payload.Usage
		c.posts++
	}))
	t.Cleanup(sink.Close)
	api, err := newAPI(sink.URL, "test", "")
	if err != nil {
		t.Fatal(err)
	}
	return &Bridge{multica: api}
}

func TestUsageHighWaterKeepsLargerSnapshot(t *testing.T) {
	ctx := context.Background()
	capture := &usageCapture{}
	b := capture.bridge(t)
	current := &run{TaskID: "task", InputEventID: "input", Started: true}
	forward := func(r *run, id string, output int64) {
		t.Helper()
		if err := b.forwardEvent(ctx, r, event{ID: id, Type: "session.usage", Usage: outputSession(output)}); err != nil {
			t.Fatal(err)
		}
	}
	forward(current, "a", 14)
	forward(current, "b", 12)
	if capture.posts != 1 || len(capture.rows) != 1 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 14_000 {
		t.Fatalf("smaller snapshot replaced a higher total: posts=%d rows=%+v", capture.posts, capture.rows)
	}

	raw, err := json.Marshal(current)
	if err != nil {
		t.Fatal(err)
	}
	var resumed run
	if err := json.Unmarshal(raw, &resumed); err != nil {
		t.Fatal(err)
	}
	forward(&resumed, "c", 16)
	if capture.posts != 2 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 16_000 {
		t.Fatalf("higher snapshot after restart was not replaced: posts=%d rows=%+v", capture.posts, capture.rows)
	}
	forward(&resumed, "d", 15)
	if capture.posts != 2 {
		t.Fatalf("stale snapshot after restart was posted: posts=%d", capture.posts)
	}
}

func TestUsageExplicitZeroOnContinuation(t *testing.T) {
	ctx := context.Background()
	capture := &usageCapture{}
	b := capture.bridge(t)
	current := &run{TaskID: "task", InputEventID: "input", Started: true, Continued: true, UsageBase: outputSession(5)}
	forward := func(id string, output int64) {
		t.Helper()
		if err := b.forwardEvent(ctx, current, event{ID: id, Type: "session.usage", Usage: outputSession(output)}); err != nil {
			t.Fatal(err)
		}
	}
	forward("zero", 5)
	if capture.posts != 1 || len(capture.rows) != 1 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 0 {
		t.Fatalf("explicit zero increment = posts=%d rows=%+v", capture.posts, capture.rows)
	}
	forward("next", 8)
	if capture.posts != 2 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 3_000 {
		t.Fatalf("increment after explicit zero = posts=%d rows=%+v", capture.posts, capture.rows)
	}
	forward("replay", 7)
	if capture.posts != 2 {
		t.Fatalf("smaller snapshot after a posted total was billed: posts=%d", capture.posts)
	}
}

func TestUsageContinuationAdoptsUnknownBaseline(t *testing.T) {
	ctx := context.Background()

	t.Run("no baseline from session GET", func(t *testing.T) {
		capture := &usageCapture{}
		b := capture.bridge(t)
		current := &run{TaskID: "task", InputEventID: "input", Started: true, Continued: true}
		forward := func(id string, output int64) {
			t.Helper()
			if err := b.forwardEvent(ctx, current, event{ID: id, Type: "session.usage", Usage: outputSession(output)}); err != nil {
				t.Fatal(err)
			}
		}
		forward("a", 4)
		if capture.posts != 0 {
			t.Fatalf("first snapshot of an unknown baseline was billed: posts=%d rows=%+v", capture.posts, capture.rows)
		}
		forward("b", 7)
		if capture.posts != 1 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 3_000 {
			t.Fatalf("increment over an adopted baseline = posts=%d rows=%+v", capture.posts, capture.rows)
		}
		forward("c", 6)
		if capture.posts != 1 {
			t.Fatalf("stale snapshot over an adopted baseline was billed: posts=%d", capture.posts)
		}
	})

	t.Run("baseline without output_tokens", func(t *testing.T) {
		capture := &usageCapture{}
		b := capture.bridge(t)
		incomplete := &sessionUsage{tokenCounts: tokenCounts{Input: int64Ptr(19)}}
		current := &run{TaskID: "task", InputEventID: "input", Started: true, Continued: true, UsageBase: incomplete}
		forward := func(id string, output int64) {
			t.Helper()
			if err := b.forwardEvent(ctx, current, event{ID: id, Type: "session.usage", Usage: outputSession(output)}); err != nil {
				t.Fatal(err)
			}
		}
		forward("a", 4)
		if capture.posts != 0 {
			t.Fatalf("incomplete baseline was treated as zero: posts=%d rows=%+v", capture.posts, capture.rows)
		}
		forward("b", 6)
		if capture.posts != 1 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 2_000 {
			t.Fatalf("increment over an incomplete baseline = posts=%d rows=%+v", capture.posts, capture.rows)
		}
	})

	t.Run("prior cumulative is not billed again", func(t *testing.T) {
		// The previous turn already reported 20 output. This run's session GET
		// omitted output_tokens, so the first complete snapshot (20) becomes
		// the baseline and only 23-20 is charged.
		capture := &usageCapture{}
		b := capture.bridge(t)
		current := &run{TaskID: "task", InputEventID: "input", Started: true, Continued: true}
		forward := func(id string, output int64) {
			t.Helper()
			if err := b.forwardEvent(ctx, current, event{ID: id, Type: "session.usage", Usage: outputSession(output)}); err != nil {
				t.Fatal(err)
			}
		}
		forward("prior", 20)
		if capture.posts != 0 {
			t.Fatalf("prior cumulative was billed again: posts=%d rows=%+v", capture.posts, capture.rows)
		}
		forward("current", 23)
		if capture.posts != 1 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 3_000 {
			t.Fatalf("reported %d micros, want only the 3-token increment", firstCredit(capture.rows))
		}
	})

	t.Run("explicit zero still records zero", func(t *testing.T) {
		capture := &usageCapture{}
		b := capture.bridge(t)
		current := &run{TaskID: "task", InputEventID: "input", Started: true, Continued: true}
		forward := func(id string, output int64) {
			t.Helper()
			if err := b.forwardEvent(ctx, current, event{ID: id, Type: "session.usage", Usage: outputSession(output)}); err != nil {
				t.Fatal(err)
			}
		}
		forward("zero", 0)
		if capture.posts != 1 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 0 {
			t.Fatalf("explicit zero over an unknown baseline = posts=%d rows=%+v", capture.posts, capture.rows)
		}
		forward("next", 3)
		if capture.posts != 2 || capture.rows[0].Credits == nil || *capture.rows[0].Credits != 3_000 {
			t.Fatalf("increment after explicit zero = posts=%d rows=%+v", capture.posts, capture.rows)
		}
	})
}

func firstCredit(rows []usageRow) int64 {
	if len(rows) == 0 || rows[0].Credits == nil {
		return -1
	}
	return *rows[0].Credits
}

func TestUsageOverflowDoesNotGoNegative(t *testing.T) {
	const big = math.MaxInt64/creditMicrosPerOutputToken + 1
	rows, ok := outputSession(big).taskRows(nil, nil)
	if !ok || len(rows) != 1 || rows[0].Credits == nil {
		t.Fatalf("overflow lost its row: %+v", rows)
	}
	if *rows[0].Credits < 0 || *rows[0].Credits != math.MaxInt64 {
		t.Fatalf("overflow credits = %d, want saturated non-negative", *rows[0].Credits)
	}
}

func TestUsageMultiModelRemainderKeepsAttribution(t *testing.T) {
	rows, ok := outputSession(10, modelOutput("gpt-5", 6), modelOutput("other", 2)).taskRows(nil, nil)
	if !ok || len(rows) != 3 ||
		rows[0].Model != "gpt-5" || rows[0].Credits == nil || *rows[0].Credits != 6_000 ||
		rows[1].Model != "other" || rows[1].Credits == nil || *rows[1].Credits != 2_000 ||
		rows[2].Model != "" || rows[2].Credits == nil || *rows[2].Credits != 2_000 {
		t.Fatalf("under-attributed multi-model rows = %+v", rows)
	}
}

func TestUsageRejectsUnusableCounts(t *testing.T) {
	negative := outputSession(-1)
	if rows, ok := negative.taskRows(nil, nil); ok || len(rows) != 0 {
		t.Fatalf("negative output was billed: %+v", rows)
	}

	var empty *sessionUsage
	if rows, ok := empty.taskRows(nil, nil); ok || len(rows) != 0 {
		t.Fatalf("nil usage was billed: %+v", rows)
	}
}
