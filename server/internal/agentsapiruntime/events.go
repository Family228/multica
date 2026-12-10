package agentsapiruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type event struct {
	Usage        *sessionUsage   `json:"usage"`
	ID           string          `json:"id"`
	InputEventID string          `json:"input_event_id"`
	ErrorCode    string          `json:"error_code"`
	Status       string          `json:"status"`
	Type         string          `json:"type"`
	ThreadID     string          `json:"session_thread_id"`
	Name         string          `json:"name"`
	ToolUseID    string          `json:"tool_use_id"`
	MCPUseID     string          `json:"mcp_tool_use_id"`
	Permission   string          `json:"evaluated_permission"`
	Result       string          `json:"result"`
	Input        map[string]any  `json:"input"`
	Structured   json.RawMessage `json:"structured_content"`
	IsError      bool            `json:"is_error"`
	Content      []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason struct {
		Type string `json:"type"`
	} `json:"stop_reason"`
	Error struct {
		Message string `json:"message"`
		Details struct {
			Code string `json:"error_code"`
		} `json:"details"`
	} `json:"error"`
	RetryStatus struct {
		Type    string `json:"type"`
		Attempt int    `json:"attempt"`
	} `json:"retry_status"`
}

func (e event) text() string {
	var parts []string
	for _, block := range e.Content {
		if block.Type == "text" {
			parts = append(parts, block.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// Keep session failures scoped to the reported thread or retry attempt. A
// nearby tool call may belong to another thread and need not have failed.
func (e event) errorText(primaryThread string) string {
	var context []string
	if e.Error.Details.Code != "" {
		context = append(context, e.Error.Details.Code)
	}
	if e.RetryStatus.Type == "retrying" {
		retry := "retrying"
		if e.RetryStatus.Attempt > 0 {
			retry = fmt.Sprintf("retrying, attempt %d", e.RetryStatus.Attempt)
		}
		context = append(context, retry)
	}
	if e.ThreadID != "" && primaryThread != "" && e.ThreadID != primaryThread {
		context = append(context, e.ThreadID)
	}
	if len(context) == 0 {
		return e.Error.Message
	}
	return strings.TrimSpace(e.Error.Message + " (" + strings.Join(context, ", ") + ")")
}

type eventPage struct {
	Data     []event `json:"data"`
	HasMore  bool    `json:"has_more"`
	NextPage string  `json:"next_page"`
}

func sessionEventsPath(sessionID string) string {
	return "/sessions/" + url.PathEscape(sessionID) + "/events"
}

func (b *Bridge) sendInput(ctx context.Context, r *run) error {
	content := []any{map[string]any{"type": "text", "text": r.Prompt}}
	for _, source := range r.Images {
		// 兼容升级前已写入 journal 的旧 base64 source，避免恢复时再次触发 invalid_media。
		if source["type"] == "base64" {
			source = map[string]string{
				"type": "url",
				"url":  "data:" + source["media_type"] + ";base64," + source["data"],
			}
		}
		content = append(content, map[string]any{"type": "image", "source": source})
	}
	for _, block := range r.Previews {
		content = append(content, block)
	}
	body := map[string]any{"events": []map[string]any{{"type": "user.message", "content": content}}}
	var receipt eventPage
	err := b.remote.call(ctx, http.MethodPost, sessionEventsPath(r.SessionID), body, &receipt, "multica:"+r.TaskID)
	if rateLimited(err) {
		r.RetryAt = time.Now().Add(30 * time.Second)
		return b.persist()
	}
	if sessionRecoveryPending(err) {
		// 恢复尚未完成时保留原输入及幂等键，不能另建 Session 或重复发送新任务。
		return err
	}
	if definitelyRejected(err) {
		return b.reject(ctx, r, "Agents API rejected the task message: "+err.Error())
	}
	if err != nil {
		return err
	}
	if len(receipt.Data) != 1 || receipt.Data[0].ID == "" || receipt.Data[0].Type != "user.message" {
		return fmt.Errorf("Agents API returned an invalid message receipt")
	}
	// 回执 ID 比消息正文可靠，同一句话的后续轮次也能从准确的边界开始。
	r.Cursor = receipt.Data[0].ID
	r.InputEventID = receipt.Data[0].ID
	r.ThreadID = receipt.Data[0].ThreadID
	// 回执只确认入队；实际开始以该输入的 started 事件为准，入队后不再套发送确认期限。
	r.Phase, r.Started, r.Images = "running", false, nil
	r.Previews = nil
	r.SubmissionDeadline = time.Time{}
	return b.persist()
}

func (b *Bridge) events(ctx context.Context, r *run) error {
	// 每个 Agents API 游标绑定首屏快照，
	// 读完再从新快照定位上一个已处理 ID。限制每次扫页数以留出心跳时间。
	for range 8 {
		// SSE 会确认每个持久事件，包括未展示的运行状态。补读须使用相同的事件集合。
		query := url.Values{"limit": {"20"}}
		if r.Page != "" {
			query.Set("page", r.Page)
		}
		var page eventPage
		if err := b.remote.call(ctx, http.MethodGet, sessionEventsPath(r.SessionID)+"?"+query.Encode(), nil, &page); err != nil {
			var remoteErr *apiError
			if errors.As(err, &remoteErr) && remoteErr.Status == http.StatusBadRequest && r.Page != "" {
				// 页游标绑定过滤器快照；升级或快照失效后保留已确认事件，从首屏重新定位。
				r.Page, r.PageOffset, r.FoundCursor = "", 0, false
				if persistErr := b.persist(); persistErr != nil {
					return persistErr
				}
			}
			if errors.As(err, &remoteErr) && remoteErr.Status == http.StatusNotFound {
				return b.reject(ctx, r, "Agents API session no longer exists")
			}
			return err
		}
		if r.PageOffset > len(page.Data) {
			return fmt.Errorf("Agents API event page changed during reconciliation")
		}
		for _, e := range page.Data[r.PageOffset:] {
			if e.ID == "" {
				return fmt.Errorf("Agents API event has no ID")
			}
			if r.FoundCursor {
				if err := b.forwardEvent(ctx, r, e); err != nil {
					return err
				}
				r.Cursor = e.ID
			} else if e.ID == r.Cursor {
				r.ReconcileUsageBase = false
				r.FoundCursor = true
			} else if r.ReconcileUsageBase && e.Type == "session.usage" && e.Usage != nil {
				r.advanceUsageBase(e.Usage)
			}
			r.PageOffset++
			if err := b.persist(); err != nil {
				return err
			}
			if r.Phase == "final" {
				return b.deliver(ctx, r)
			}
		}
		if !page.HasMore {
			found := r.FoundCursor
			r.Page, r.PageOffset, r.FoundCursor = "", 0, false
			if err := b.persist(); err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("Agents API event history does not contain the last acknowledged event")
			}
			return nil
		}
		if page.NextPage == "" || page.NextPage == r.Page {
			return fmt.Errorf("Agents API pagination cursor did not advance")
		}
		r.Page, r.PageOffset = page.NextPage, 0
		if err := b.persist(); err != nil {
			return err
		}
	}
	return nil
}

func (b *Bridge) forwardEvent(ctx context.Context, r *run, e event) error {
	msg := map[string]any{}
	switch e.Type {
	case "session.usage":
		return b.recordUsage(ctx, r, e)
	case "session.input_status":
		if e.InputEventID != "" && e.InputEventID == r.InputEventID {
			switch e.Status {
			case "started":
				r.Started = true
			case "rejected", "unknown":
				r.Phase, r.Outcome, r.Failure = "final", "failed", "Agents API input status: "+e.Status
				if e.Status == "rejected" && e.ErrorCode == "work_resume_cleanup_timeout" {
					r.Failure = "Agents API could not confirm Harness cleanup in time. The queued message was not executed."
				}
			}
		}
	case "agent.message":
		r.Output = e.text()
		if content := unseenPreviewSuffix(r.Preview[e.ID], r.Output); content != "" {
			msg["type"], msg["content"] = "text", content
		}
		delete(r.Preview, e.ID)
	case "agent.thinking":
		if text := unseenPreviewSuffix(r.Preview[e.ID], e.text()); text != "" {
			msg["type"], msg["content"] = "thinking", text
		}
		delete(r.Preview, e.ID)
	case "agent.tool_use", "agent.mcp_tool_use", "agent.custom_tool_use":
		msg["type"], msg["call_id"], msg["tool"], msg["input"] = "tool_use", e.ID, e.Name, e.Input
		if r.Started && e.Type != "agent.custom_tool_use" && e.Permission == "ask" {
			if r.PendingApprovals == nil {
				r.PendingApprovals = make(map[string]bool)
			}
			r.PendingApprovals[e.ID] = true
			msg["content"] = "agents-api:approval-request"
		}
	case "user.tool_confirmation":
		if e.Result == "allow" || e.Result == "deny" {
			delete(r.PendingApprovals, e.ToolUseID)
		}
	case "agent.tool_result", "agent.mcp_tool_result":
		ref := e.ToolUseID
		if e.Type == "agent.mcp_tool_result" {
			ref = e.MCPUseID
		}
		delete(r.PendingApprovals, ref)
		output := e.text()
		if len(e.Structured) > 0 && string(e.Structured) != "null" {
			output = strings.TrimSpace(strings.Join([]string{output, string(e.Structured)}, "\n"))
		}
		if e.IsError {
			output = strings.TrimSpace("Tool failed\n" + output)
		}
		msg["type"], msg["call_id"], msg["output"] = "tool_result", ref, output
	case "session.error":
		msg["type"], msg["content"] = "error", e.errorText(r.ThreadID)
		// 子线程失败不一定结束主线程，也不能把自动重试当最终失败。
		if e.RetryStatus.Type == "exhausted" && (e.ThreadID == "" || e.ThreadID == r.ThreadID) {
			r.Failure = e.Error.Message
			switch e.Error.Details.Code {
			case "work_resume_waiting_for_input":
				// The provider keeps the original input queued until a new message wakes the session.
				if !r.Started {
					r.Failure = strings.TrimSpace(e.Error.Message + " The original input remains queued.")
				}
				r.Phase, r.Outcome = "final", "failed"
			case "work_recovery_required":
				r.Phase, r.Outcome = "final", "failed"
			}
		}
	case "session.status_idle":
		// 新输入已经入队时，恢复旧轮次产生的 idle 不能结束尚未开始的新任务。
		if r.InputEventID != "" && !r.Started {
			return nil
		}
		if e.StopReason.Type == "requires_action" {
			return nil
		}
		r.Phase = "final"
		if e.StopReason.Type == "end_turn" && r.Failure == "" {
			r.Outcome = "completed"
		} else {
			r.Outcome = "failed"
			if r.Failure == "" {
				r.Failure = "Agents API stopped: " + e.StopReason.Type
			}
		}
	case "session.status_terminated", "session.deleted":
		r.Phase, r.Outcome, r.Failure = "final", "failed", "Agents API session terminated"
	}
	if len(msg) == 0 {
		return nil
	}
	msg["seq"] = r.Seq + 1
	msg["idempotency_key"] = "agents-api:" + e.ID
	if err := b.taskCall(ctx, r, "/messages", map[string]any{"messages": []map[string]any{msg}}, nil); err != nil {
		return err
	}
	r.Seq++
	return nil
}

// unseenPreviewSuffix 避免在临时 SSE 增量之后再次展示完整持久正文。
// 上游若最终修改了正文，仍保留相同前缀，只补发最长未展示后缀。
func unseenPreviewSuffix(seen, full string) string {
	if seen == "" {
		return full
	}
	var prefix int
	maxPrefix := min(len(seen), len(full))
	for prefix < maxPrefix && seen[prefix] == full[prefix] {
		prefix++
	}
	return full[prefix:]
}
