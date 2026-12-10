package agentsapiruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type streamWorker struct {
	id     uint64
	cancel context.CancelFunc
}

type streamItem struct {
	TaskID   string
	StreamID uint64
	Frame    streamFrame
	Err      error
}

type previewKey struct {
	TaskID  string
	EventID string
}

type previewBuffer struct {
	Type string
	Text string
}

// startStream 每次只启动一代 SSE 连接。连接关闭或传输失败后，主循环先按
// 已确认游标补读历史，再用推进后的 after 游标重新订阅，避免游标并发写乱序。
func (b *Bridge) startStream(r *run) bool {
	if r.ReconcileUsageBase || b.rootCtx == nil || b.streamEvents == nil || b.streams == nil || r.SessionID == "" {
		return false
	}
	if _, ok := b.streams[r.TaskID]; ok {
		return true
	}
	b.nextStreamID++
	streamCtx, cancel := context.WithCancel(b.rootCtx)
	worker := &streamWorker{id: b.nextStreamID, cancel: cancel}
	b.streams[r.TaskID] = worker
	sessionID, after, taskID, streamID := r.SessionID, r.Cursor, r.TaskID, worker.id
	go func() {
		err := b.remote.streamEvents(streamCtx, sessionEventsPath(sessionID)+"/stream", after, func(frame streamFrame) error {
			select {
			case b.streamEvents <- streamItem{TaskID: taskID, StreamID: streamID, Frame: frame}:
				return nil
			case <-streamCtx.Done():
				return streamCtx.Err()
			}
		})
		if err == nil {
			err = fmt.Errorf("Agents API event stream closed")
		}
		select {
		case b.streamEvents <- streamItem{TaskID: taskID, StreamID: streamID, Err: err}:
		case <-streamCtx.Done():
		}
	}()
	return true
}

func (b *Bridge) stopStream(taskID string) {
	worker := b.streams[taskID]
	if worker == nil {
		return
	}
	delete(b.streams, taskID)
	worker.cancel()
}

func (b *Bridge) stopAllStreams() {
	for taskID := range b.streams {
		b.stopStream(taskID)
	}
}

func (b *Bridge) run(taskID string) *run {
	for _, r := range b.state.Runs {
		if r.TaskID == taskID {
			return r
		}
	}
	return nil
}

func (b *Bridge) handleStreamItem(ctx context.Context, item streamItem) error {
	r := b.run(item.TaskID)
	worker := b.streams[item.TaskID]
	if r == nil || worker == nil || worker.id != item.StreamID {
		return nil
	}
	if item.Err != nil {
		if errors.Is(item.Err, errStreamIdle) {
			b.log.WarnContext(ctx, "Agents API event stream idle, reading history", "task_id", item.TaskID)
		}
		delete(b.streams, item.TaskID)
		b.historyDue[item.TaskID] = true
		return b.flushPreviews(ctx, item.TaskID)
	}
	return b.handleStreamFrame(ctx, r, item.Frame)
}

func (b *Bridge) handleStreamFrame(ctx context.Context, r *run, frame streamFrame) error {
	switch frame.Event {
	case "event_start":
		var start struct {
			Event struct {
				ID   string `json:"id"`
				Type string `json:"type"`
			} `json:"event"`
		}
		if err := json.Unmarshal(frame.Data, &start); err != nil {
			return fmt.Errorf("invalid Agents API event_start frame")
		}
		if start.Event.ID == "" {
			return nil
		}
		var messageType string
		switch start.Event.Type {
		case "agent.message":
			messageType = "text"
		case "agent.thinking":
			messageType = "thinking"
		default:
			return nil
		}
		key := previewKey{TaskID: r.TaskID, EventID: start.Event.ID}
		if _, exists := b.preview[key]; !exists {
			b.preview[key] = previewBuffer{Type: messageType}
			b.previewOrder = append(b.previewOrder, key)
		}
		return nil
	case "event_delta":
		var delta struct {
			EventID string `json:"event_id"`
			Delta   struct {
				Type    string `json:"type"`
				Content struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"delta"`
		}
		if err := json.Unmarshal(frame.Data, &delta); err != nil {
			return fmt.Errorf("invalid Agents API event_delta frame")
		}
		if delta.Delta.Type != "content_delta" || delta.Delta.Content.Type != "text" || delta.Delta.Content.Text == "" {
			return nil
		}
		key := previewKey{TaskID: r.TaskID, EventID: delta.EventID}
		buffer, ok := b.preview[key]
		if !ok {
			return nil
		}
		buffer.Text += delta.Delta.Content.Text
		b.preview[key] = buffer
		b.schedulePreviewTimer()
		return nil
	default:
		var e event
		if err := json.Unmarshal(frame.Data, &e); err != nil {
			return fmt.Errorf("invalid Agents API persistent event")
		}
		if e.ID == "" {
			e.ID = frame.ID
		}
		if e.ID == "" {
			return fmt.Errorf("Agents API persistent event has no ID")
		}
		if frame.ID != "" && e.ID != frame.ID {
			return fmt.Errorf("Agents API event ID changed between SSE headers and body")
		}
		// 持久事件必须排在它自己的临时预览之后，先刷新预览才能保留正确时间线。
		if err := b.flushPreviews(ctx, r.TaskID); err != nil {
			return err
		}
		if e.ID == r.Cursor {
			return nil
		}
		if err := b.forwardEvent(ctx, r, e); err != nil {
			b.stopStream(r.TaskID)
			b.historyDue[r.TaskID] = true
			return err
		}
		r.Cursor = e.ID
		// 实时流已推进，上一份历史快照的页位置不能再用于这个断点。
		r.Page, r.PageOffset, r.FoundCursor = "", 0, false
		if err := b.persist(); err != nil {
			return err
		}
		if r.Phase == "final" {
			b.stopStream(r.TaskID)
			return b.deliver(ctx, r)
		}
		return nil
	}
}

func (b *Bridge) schedulePreviewTimer() {
	if b.previewTimer != nil {
		return
	}
	b.previewTimer = time.NewTimer(b.cfg.SSEPreviewInterval)
}

func (b *Bridge) clearPreviewTimer() {
	if b.previewTimer == nil {
		return
	}
	if !b.previewTimer.Stop() {
		select {
		case <-b.previewTimer.C:
		default:
		}
	}
	b.previewTimer = nil
}

// flushPreviews 对每个预览事件最多发送一个合并片段。Multica 会把相邻的
// text/thinking 行重新拼接，因此 100ms 刷新既能实时展示，也避免每个 token 落库。
func (b *Bridge) flushPreviews(ctx context.Context, onlyTask string) error {
	b.clearPreviewTimer()
	var remaining []previewKey
	for _, key := range b.previewOrder {
		buffer, ok := b.preview[key]
		if !ok {
			continue
		}
		if onlyTask != "" && key.TaskID != onlyTask {
			remaining = append(remaining, key)
			continue
		}
		r := b.run(key.TaskID)
		if r == nil || buffer.Text == "" {
			delete(b.preview, key)
			continue
		}
		if r.Preview == nil {
			r.Preview = make(map[string]string)
		}
		content := buffer.Text
		msg := map[string]any{
			"type":            buffer.Type,
			"content":         content,
			"seq":             r.Seq + 1,
			"idempotency_key": fmt.Sprintf("agents-api:preview:%s:%d", key.EventID, r.Seq+1),
		}
		if err := b.taskCall(ctx, r, "/messages", map[string]any{"messages": []map[string]any{msg}}, nil); err != nil {
			// 保留缓冲，下一轮以相同 seq 和幂等键重试，避免部分送达后产生重复行。
			remaining = append(remaining, key)
			continue
		}
		r.Preview[key.EventID] += content
		r.Seq++
		delete(b.preview, key)
		if err := b.persist(); err != nil {
			return err
		}
	}
	b.previewOrder = remaining
	if len(b.preview) > 0 {
		b.schedulePreviewTimer()
	}
	return nil
}
