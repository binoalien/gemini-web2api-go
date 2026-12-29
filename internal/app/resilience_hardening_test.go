package app

import (
	"testing"
	"time"
)

func TestCookieKeyStableAcrossTSRotationAndDeleteCleanup(t *testing.T) {
	c1 := "__Secure-1PSID=sid-abc; __Secure-1PSIDTS=ts-1; SAPISID=sapi-xyz; __Secure-1PSIDCC=cc-1"
	c2 := "__Secure-1PSID=sid-abc; __Secure-1PSIDTS=ts-2; SAPISID=sapi-xyz; __Secure-1PSIDCC=cc-2"
	if cookieKey(c1) != cookieKey(c2) {
		t.Fatalf("cookieKey changed across TS/CC rotation: %q vs %q", cookieKey(c1), cookieKey(c2))
	}
	c3 := "__Secure-1PSID=sid-other; __Secure-1PSIDTS=ts-2; SAPISID=sapi-xyz"
	if cookieKey(c1) == cookieKey(c3) {
		t.Fatalf("cookieKey collided for different __Secure-1PSID: %q", cookieKey(c1))
	}
	// Anonymous cookies without SAPISID / __Secure-1PSID must not collide onto "|".
	anon1 := "NID=anon-session-1"
	anon2 := "NID=anon-session-2"
	if cookieKey(anon1) == cookieKey(anon2) {
		t.Fatalf("cookieKey collided for distinct non-login cookies: %q", cookieKey(anon1))
	}

	const testAcctID int64 = 9990021
	key := downgradeKey{accountID: testAcctID, model: "4 Neon", thinkWire: thinkingExtended}
	downgradeMu.Lock()
	downgradeUntil[key] = time.Now().Add(time.Hour)
	quotaCooldownUntil[key] = time.Now().Add(time.Hour)
	downgradeMu.Unlock()

	clearAccountDowngrades(testAcctID)

	downgradeMu.Lock()
	_, dExists := downgradeUntil[key]
	_, qExists := quotaCooldownUntil[key]
	downgradeMu.Unlock()
	if dExists || qExists {
		t.Fatalf("expected downgrade & quota entries for account %d to be cleared (downgrade=%v quota=%v)", testAcctID, dExists, qExists)
	}
}
