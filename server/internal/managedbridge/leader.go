package managedbridge

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/multica-ai/multica/server/internal/util"
)

const LeaderInstructions = `Return your Squad Operating Protocol decision and comment in your final message. The bridge posts the delegation comment and records the evaluation for this task. Do not submit either action yourself through the CLI or another tool. Do not change code or open pull requests. End your turn with a final message in exactly this form:

OUTCOME: action | no_action | failed
REASON: <one short line>
<the comment body to post on the issue, using the exact mention markdown from the Squad Roster; leave it empty for no_action>
`

var leaderOutcomeLine = regexp.MustCompile(`(?im)^\s*\**OUTCOME\**\s*:\s*\**\s*(action|no_action|failed)\b.*$`)
var leaderReasonLine = regexp.MustCompile(`(?im)^\s*\**REASON\**\s*:\s*\**\s*(.*)$`)

// ParseLeaderOutput reads the contract in LeaderInstructions. Output without an
// OUTCOME line is treated as an action whose whole text is the comment, so a
// leader that ignored the format still delegates.
func ParseLeaderOutput(output string) (outcome, reason, comment string) {
	loc := leaderOutcomeLine.FindStringSubmatchIndex(output)
	if loc == nil {
		return "action", "", strings.TrimSpace(output)
	}
	outcome = strings.ToLower(output[loc[2]:loc[3]])
	rest := output[loc[1]:]
	if m := leaderReasonLine.FindStringSubmatchIndex(rest); m != nil && strings.TrimSpace(rest[:m[0]]) == "" {
		reason = strings.TrimSpace(strings.Trim(rest[m[2]:m[3]], "*"))
		rest = rest[m[1]:]
	}
	comment = strings.TrimSpace(rest)
	if outcome == "no_action" {
		comment = ""
	}
	return outcome, reason, comment
}

type TriggerOutcome struct {
	TargetType string `json:"target_type"`
	TargetID   string `json:"target_id"`
	Status     string `json:"status"`
	ReasonCode string `json:"reason_code"`
}

func BlockedDelegationReason(comment string, outcomes []TriggerOutcome) string {
	// Use labels already visible in the delegation, without looking up
	// names the task may not have permission to read.
	labels := make(map[string]string)
	for _, mention := range util.MentionRe.FindAllStringSubmatch(comment, -1) {
		labels[mention[2]+":"+strings.ToLower(mention[3])] = strings.TrimSpace(mention[1])
	}
	var blocked []string
	for _, target := range outcomes {
		if target.Status == "blocked" {
			label := target.TargetID
			if name := labels[target.TargetType+":"+strings.ToLower(target.TargetID)]; name != "" {
				label = fmt.Sprintf("%s [%s]", name, target.TargetID)
			}
			blocked = append(blocked, fmt.Sprintf("%s (%s)", label, target.ReasonCode))
		}
	}
	if len(blocked) > 0 {
		return "squad delegation blocked for " + strings.Join(blocked, ", ") + "; other targets may already be running, so do not repeat the delegation"
	}
	return ""
}
