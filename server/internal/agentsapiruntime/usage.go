package agentsapiruntime

import (
	"context"
	"math"
)

// Agents API input excludes both cache buckets. Reasoning is already in output.
// Only output_tokens drives the temporary credit figure; the other counters are
// still decoded so a partial receipt can be told apart from a stale one.
type tokenCounts struct {
	Input  *int64 `json:"input_tokens"`
	Read   *int64 `json:"cache_read_input_tokens"`
	Write  *int64 `json:"cache_creation_input_tokens"`
	Output *int64 `json:"output_tokens"`
}

type modelUsage struct {
	Model string `json:"model"`
	tokenCounts
}

type sessionUsage struct {
	tokenCounts
	Models []modelUsage `json:"model_usage"`
}

// Agents API reports credit-only usage until native credit metering is available.
type usageRow struct {
	Provider string `json:"provider"`
	Model    string `json:"model,omitempty"`
	Credits  *int64 `json:"credits_micros,omitempty"`
}

// One thousand output tokens count as one credit.
const creditMicrosPerOutputToken = 1_000

// creditMicros converts output tokens into millionths of a credit. A malformed
// upstream count must never wrap into a negative charge, so saturate instead.
func creditMicros(output int64) *int64 {
	if output > math.MaxInt64/creditMicrosPerOutputToken {
		micros := int64(math.MaxInt64)
		return &micros
	}
	micros := output * creditMicrosPerOutputToken
	return &micros
}

// output reports an explicit, non-negative token count. nil means the provider
// did not meter it; that is unknown, never zero.
func (u tokenCounts) output() (int64, bool) {
	if u.Output == nil || *u.Output < 0 {
		return 0, false
	}
	return *u.Output, true
}

// outputDelta reports the output tokens added since base. Output is the only
// counter the credit figure needs, so a receipt that omits input or cache
// counts is still usable. A base without output is not a comparable baseline;
// the caller decides whether to fall back to the run total.
func (u tokenCounts) outputDelta(base *tokenCounts) (int64, bool) {
	current, ok := u.output()
	if !ok {
		return 0, false
	}
	if base == nil {
		return current, true
	}
	previous, ok := base.output()
	if !ok || current < previous {
		return 0, false
	}
	return current - previous, true
}

// taskRows returns the complete set of rows this snapshot should replace the
// task's current rows with. base is the session total before this run started
// and posted is the highest cumulative snapshot Multica already accepted.
//
// Rows always carry this run's cumulative figure, never the difference
// between two snapshots: the server replaces rows per (task, provider, model),
// so a delta would erase usage this run already reported. A snapshot at or
// below the posted high-water is stale, which keeps a smaller cumulative
// receipt from overwriting a larger one, including after a restart.
func (u *sessionUsage) taskRows(base, posted *sessionUsage) ([]usageRow, bool) {
	if u == nil {
		return nil, false
	}
	var baseCounts *tokenCounts
	if base != nil {
		// recordUsage adopts the first complete snapshot when the session GET
		// omitted output_tokens, so an unusable base normally never reaches
		// here. Only a run that already posted (adoption is skipped) can fall
		// back to the run total, keeping its next replace absolute instead of
		// freezing usage reporting.
		if _, ok := base.output(); ok {
			baseCounts = &base.tokenCounts
		}
	}
	delta, ok := u.outputDelta(baseCounts)
	if !ok {
		return nil, false
	}
	if posted != nil {
		postedDelta, ok := posted.outputDelta(baseCounts)
		if !ok || delta <= postedDelta {
			return nil, false
		}
	}
	return u.rowsSince(base, delta), true
}

// rowsSince splits this run's cumulative output across the models that
// produced it. Models with no cumulative output are omitted. A receipt whose
// model slices exceed the session total cannot be trusted and falls back to a
// single session-wide row; a receipt that under-attributes keeps the slices it
// can prove and leaves only the unexplained remainder unattributed.
func (u *sessionUsage) rowsSince(base *sessionUsage, delta int64) []usageRow {
	oldModels := map[string]*tokenCounts{}
	if base != nil {
		for i := range base.Models {
			m := &base.Models[i]
			oldModels[m.Model] = &m.tokenCounts
		}
	}
	var rows []usageRow
	remaining := delta
	for _, m := range u.Models {
		if m.Model == "" {
			return sessionRow(delta)
		}
		modelDelta, ok := m.outputDelta(oldModels[m.Model])
		if !ok || modelDelta > remaining {
			return sessionRow(delta)
		}
		if modelDelta == 0 {
			continue
		}
		remaining -= modelDelta
		rows = append(rows, usageRow{Provider: Provider, Model: m.Model, Credits: creditMicros(modelDelta)})
	}
	if len(rows) == 0 {
		// No trustworthy model slice. This also carries an explicit zero so the
		// run is recorded as metered at 0 rather than left unreported.
		return sessionRow(delta)
	}
	if remaining > 0 {
		rows = append(rows, usageRow{Provider: Provider, Credits: creditMicros(remaining)})
	}
	return rows
}

func sessionRow(delta int64) []usageRow {
	return []usageRow{{Provider: Provider, Credits: creditMicros(delta)}}
}

// A recovering turn may publish its final usage between the session GET
// and the new input receipt. History before the receipt can only advance
// that GET baseline, never rewind it to an older turn, and a receipt without
// output cannot replace a trusted one. Once this run has posted a cumulative
// total the baseline is frozen: moving it later would make the next replace
// smaller than what Multica already stores.
func (r *run) advanceUsageBase(u *sessionUsage) {
	if u == nil || r.UsagePosted != nil {
		return
	}
	if _, ok := u.output(); !ok {
		return
	}
	if r.UsageBase != nil {
		if _, ok := r.UsageBase.output(); ok {
			if _, ok := u.outputDelta(&r.UsageBase.tokenCounts); !ok {
				return
			}
		}
	}
	r.UsageBase = u
}

func (b *Bridge) recordUsage(ctx context.Context, r *run, e event) error {
	if e.Usage == nil || r.UsageEvents[e.ID] {
		return nil
	}
	if r.InputEventID != "" && !r.Started {
		// Recovery can finish the previous turn after this input was queued.
		// That history belongs to the previous task, not this one.
		r.advanceUsageBase(e.Usage)
		return r.ackUsageEvent(e)
	}
	if r.UsagePosted == nil && ((r.UsageBase != nil && !hasOutput(r.UsageBase)) || (r.UsageBase == nil && r.Continued)) {
		// The session GET could not report output, so this run's start is
		// unknown. Adopt the first complete cumulative snapshot as the
		// baseline instead of treating the unknown start as zero, which would
		// bill every earlier turn of the session again.
		if r.adoptUsageBaseline(e.Usage) {
			return r.ackUsageEvent(e)
		}
	}
	if rows, post := e.Usage.taskRows(r.UsageBase, r.UsagePosted); post {
		body := map[string]any{"usage": rows, "snapshot": true, "replace_provider": Provider}
		if err := b.taskCall(ctx, r, "/usage", body, nil); err != nil {
			return err
		}
		// Remember the accepted cumulative only after the replace succeeds. It
		// is persisted with the run, so a later smaller snapshot stays stale
		// even across a bridge restart. The caller persists the event.
		r.UsagePosted = e.Usage
	}
	return r.ackUsageEvent(e)
}

// adoptUsageBaseline uses the first complete cumulative receipt as the run's
// comparable baseline when the session GET could not provide one. It reports
// true when that receipt was fully consumed as a baseline and must not be
// charged. A first snapshot of zero is both a baseline and a real zero, so it
// falls through and the run still records credits_micros=0.
func (r *run) adoptUsageBaseline(u *sessionUsage) bool {
	r.advanceUsageBase(u)
	if !hasOutput(r.UsageBase) {
		return true
	}
	output, _ := r.UsageBase.output()
	return output > 0
}

func hasOutput(u *sessionUsage) bool {
	if u == nil {
		return false
	}
	_, ok := u.output()
	return ok
}

func (r *run) ackUsageEvent(e event) error {
	if r.UsageEvents == nil {
		r.UsageEvents = make(map[string]bool)
	}
	r.UsageEvents[e.ID] = true
	return nil
}
