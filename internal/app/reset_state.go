package app

import (
	"net/http"
	"time"
)

// resetRuntimeState clears in-memory state that otherwise survives until a
// process restart: per-IP rate-limit slots (windows and inflight counters),
// strict-model/quota cooldowns, and temporary account quarantines. It does not
// touch the DB/proxy/cookie/account configuration.
func resetRuntimeState() map[string]int {
	slotsMu.Lock()
	slotCount := len(slots)
	slots = map[int64]*ipSlot{}
	slotsMu.Unlock()

	downgradeMu.Lock()
	downgradeCount := len(downgradeUntil)
	quotaCount := len(quotaCooldownUntil)
	downgradeUntil = map[downgradeKey]time.Time{}
	quotaCooldownUntil = map[downgradeKey]time.Time{}
	downgradeMu.Unlock()

	accountBlockMu.Lock()
	blockedCount := len(accountBlocked)
	accountBlocked = map[int64]accountBlockEntry{}
	accountBlockMu.Unlock()

	graphqlStallCount := clearGraphQLState()

	return map[string]int{
		"ratelimit_slots":        slotCount,
		"strict_model_cooldowns": downgradeCount,
		"quota_cooldowns":        quotaCount,
		"blocked_accounts":       blockedCount,
		"graphql_stalls":         graphqlStallCount,
	}
}

func handleAdminResetState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	cleared := resetRuntimeState()
	writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "cleared": cleared})
}
