package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestGQWrapLegacyLineRoundTrip(t *testing.T) {
	text := "Quantum entanglement describes multi-particle states that cannot be factored into independent single-particle states."
	line := gqWrapLegacyLine(text, "", "Helium", hexHydrogen4, "c_abc123", "r_1", "FPver", false)
	if len(line) < 200 {
		t.Fatalf("line too short for textsInLine guard: %d", len(line))
	}
	raw := line + "\n"
	if got := extractResponseText(raw); got != text {
		t.Fatalf("extractResponseText = %q, want %q", got, text)
	}
	if got := extractUpstreamModel(raw); got != "Helium" {
		t.Fatalf("extractUpstreamModel = %q, want Helium", got)
	}
	if !hasContentFrame(raw) {
		t.Fatal("hasContentFrame = false")
	}
	if cid, rid, _, fp := parseConvIDs(raw); cid != "c_abc123" || rid != "r_1" || fp != "FPver" {
		t.Fatalf("parseConvIDs cid=%q rid=%q fp=%q", cid, rid, fp)
	}

	// Reasoning line
	rline := gqWrapLegacyLine("", "Step 1: analyze the constraints carefully and derive the exact answer.", "Helium High", hexHydrogen4, "c_1", "r_1", "", false)
	if got := reasoningInLine(rline); !strings.Contains(got, "Step 1:") {
		t.Fatalf("reasoningInLine = %q", got)
	}

	// Short text must still pass the >=200 byte line guard
	shortLine := gqWrapLegacyLine("ok", "", "Helium", hexHydrogen4, "", "", "", false)
	if got := extractResponseText(shortLine); got != "ok" {
		t.Fatalf("short line text = %q (len %d)", got, len(shortLine))
	}

	// Empty model must not produce a bogus model attribution
	noModelLine := gqWrapLegacyLine("hello world", "", "", hexHydrogen4, "", "", "", false)
	if got := extractUpstreamModel(noModelLine); got != "" {
		t.Fatalf("extractUpstreamModel with empty model = %q, want empty", got)
	}

	// Failure flag propagates to failureReplyInLine / hasFailureReply
	failLine := gqWrapLegacyLine("I seem to be encountering an error.", "", "Helium", hexHydrogen4, "", "", "", true)
	if !failureReplyInLine(failLine) || !hasFailureReply(failLine+"\n") {
		t.Fatalf("expected failure flag to be detected in wrapped line")
	}

	// Failure phrase and streaming prefix detection
	if !gqMightBeFailurePrefix("I seem to be") {
		t.Fatal("expected short failure prefix to be buffered")
	}
	if gqMightBeFailurePrefix("PONG") || gqMightBeFailurePrefix("I seem to be encountering an error. Can I try something else?") {
		t.Fatal("unexpected prefix classification")
	}
	if !gqIsFailureText("I seem to be encountering an error. Can I try something else for you?") ||
		!gqIsFailureText("Sorry, something went wrong. Please try again.") ||
		!gqIsFailureText("I encountered an error doing what you asked.") {
		t.Fatal("expected known failure replies to be detected")
	}
	if gqIsFailureText("PONG") {
		t.Fatal("normal reply misclassified as failure")
	}
}

func TestGQParseGeneratePayload(t *testing.T) {
	pj := `{
  "data": {
    "generate": {
      "phase": "COMPLETED",
      "conversationId": "c_4fc277e0dc07ac3f",
      "requestId": "r_132986e2a341f2af",
      "sequenceNumber": 8.0,
      "error": null,
      "conversationContinuationIdentifiers": {"conversationId": "c_4fc277e0dc07ac3f", "fpHistoryVersion": "AwAAA"},
      "turn": {
        "response": {
          "modelAttributionName": "Helium",
          "modelResponses": [{
            "responseId": "rc_1",
            "textResponse": {"text": "The answer is 42."},
            "thoughts": {"thoughtSteps": [
              {"title": "Analyze question", "text": "Compute the answer carefully."},
              {"title": "Verify result", "text": "Confirmed: 42."}
            ]}
          }],
          "thinkingLevel": "THINKING_LEVEL_EXTENDED"
        }
      }
    }
  }
}`
	fi, ok := gqParseGeneratePayload(pj)
	if !ok {
		t.Fatal("gqParseGeneratePayload failed")
	}
	if fi.text != "The answer is 42." || fi.model != "Helium" || fi.phase != "COMPLETED" ||
		fi.convID != "c_4fc277e0dc07ac3f" || fi.reqID != "r_132986e2a341f2af" || fi.fpVer != "AwAAA" {
		t.Fatalf("unexpected fi: %+v", fi)
	}
	for _, want := range []string{"Analyze question", "Compute the answer carefully.", "Verify result", "Confirmed: 42."} {
		if !strings.Contains(fi.reason, want) {
			t.Fatalf("fi.reason missing %q: %q", want, fi.reason)
		}
	}
}

func TestGQThinkLevelAndCat(t *testing.T) {
	if gqThinkLevel(thinkingNormal) != "THINKING_LEVEL_STANDARD" ||
		gqThinkLevel(thinkingExtended) != "THINKING_LEVEL_EXTENDED" ||
		gqThinkLevel(thinkingMedium) != "THINKING_LEVEL_MEDIUM" {
		t.Fatal("gqThinkLevel mapping wrong")
	}
	if (gqTurnParams{Mode: 1}).cat() != "MODE_CATEGORY_FAST" {
		t.Fatalf("mode 1 cat = %s", (gqTurnParams{Mode: 1}).cat())
	}
	if (gqTurnParams{Mode: 6}).cat() != "MODE_CATEGORY_FAST" {
		t.Fatalf("mode 6 cat = %s", (gqTurnParams{Mode: 6}).cat())
	}
	if (gqTurnParams{Mode: 3}).cat() != "MODE_CATEGORY_PRO" {
		t.Fatalf("mode 3 cat = %s", (gqTurnParams{Mode: 3}).cat())
	}
	if (gqTurnParams{Mode: 8}).cat() != "MODE_CATEGORY_PRO" {
		t.Fatalf("mode 8 cat = %s", (gqTurnParams{Mode: 8}).cat())
	}

	p := gqTurnParams{
		HexID:  hexHydrogen4,
		Mode:   1,
		ConvID: "c_1",
		FpVer:  "fp1",
		Attachments: []gqAttachment{{
			Name: "message.txt",
			Blob: gqBlob{FileType: "FILE_TYPE_TEXT", MimeType: "text/plain", BlobID: "/contrib_service/ttl_1d/abc", CacheKey: "k1"},
		}},
	}
	initM := gqRequestTemplate(p, "", "tid", true)
	if _, hasAttach := initM["query"].(map[string]interface{})["attachments"]; hasAttach {
		t.Fatal("initialRequest must not include attachments")
	}
	startM := gqRequestTemplate(p, "hi", "tid", false)
	cc, ok := startM["conversationContinuationIdentifiers"].(map[string]interface{})
	if !ok || cc["conversationId"] != "c_1" || cc["fpHistoryVersion"] != "fp1" {
		t.Fatalf("continuation identifiers = %v", startM["conversationContinuationIdentifiers"])
	}
	if _, hasAttach := startM["query"].(map[string]interface{})["attachments"]; !hasAttach {
		t.Fatal("start request missing attachments")
	}
}

func TestGQHTTPHeadersAuthAndRedaction(t *testing.T) {
	tok := &gqTokens{apiKey: "AIzaTestKey", serverToken: "srv-tok"}
	anon := gqHTTPHeaders(tok, "", "ignored-sapisid", 0)
	if strings.Contains(anon, "Authorization") || strings.Contains(anon, "X-Goog-AuthUser") {
		t.Fatalf("anonymous headers must not carry auth: %q", anon)
	}
	if !strings.Contains(anon, "X-Goog-Api-Key:AIzaTestKey\r\n") || !strings.Contains(anon, "X-Server-Token:srv-tok\r\n") {
		t.Fatalf("missing key/serverToken: %q", anon)
	}
	signed := gqHTTPHeaders(tok, "SAPISID=abc", "abc", 2)
	if !strings.Contains(signed, "Authorization:SAPISIDHASH ") || !strings.Contains(signed, "SAPISID1PHASH ") ||
		!strings.Contains(signed, "X-Goog-AuthUser:2\r\n") {
		t.Fatalf("signed headers missing auth/authuser: %q", signed)
	}

	u := "https://127.0.0.1:1/v1/executeGraphqlStream?VER=8&%24httpHeaders=Authorization%3ASAPISIDHASH+secret999"
	for _, proxy := range []string{"", "http://127.0.0.1:1", "ftp://invalid.proxy:8080"} {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := gqSend(ctx, "POST", u, "count=0", "", proxy)
		cancel()
		if err == nil {
			t.Fatalf("proxy=%q: expected error", proxy)
		}
		if strings.Contains(err.Error(), "secret999") || strings.Contains(err.Error(), "SAPISIDHASH") {
			t.Fatalf("proxy=%q: error leaked query credentials: %v", proxy, err)
		}
	}
}

func TestGQErrBlamesExitAndHedgePolicy(t *testing.T) {
	uerr := func(inner error) error {
		return &url.Error{Op: "Post", URL: gqEndpoint + "?<redacted>", Err: inner}
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"EOF", uerr(io.EOF), true},
		{"unexpected EOF", uerr(io.ErrUnexpectedEOF), true},
		{"connection reset", uerr(errors.New("read tcp 127.0.0.1:1->1.2.3.4:443: connection reset by peer")), true},
		{"dial refused", uerr(errors.New("dial tcp 127.0.0.1:7909: connect: connection refused")), true},
		{"context deadline", uerr(context.DeadlineExceeded), false},
		{"context canceled", uerr(context.Canceled), false},
		{"idle timeout", fmt.Errorf("%w: graphql first-output timeout", errIdleTimeout), false},
		{"upstream timeout", fmt.Errorf("graphql timeout: %w", errUpstreamTimeout), false},
		{"hedge superseded", errors.New("hedge superseded"), false},
		{"failure reply", errUpstreamFailureReply, false},
		{"custom non-url error", errors.New("upstream returned no content frame"), false},
	}
	for _, c := range cases {
		if got := gqErrBlamesExit(c.err); got != c.want {
			t.Errorf("%s: gqErrBlamesExit = %v, want %v", c.name, got, c.want)
		}
	}

	if gqShouldHedgeEarlyFailure(200, &ModelDowngradedError{Requested: "4 Neon", Reported: "Helium"}) {
		t.Fatal("must not hedge ModelDowngradedError")
	}
	if gqShouldHedgeEarlyFailure(200, errUpstreamFailureReply) {
		t.Fatal("must not hedge errUpstreamFailureReply")
	}
	for _, st := range []int{200, 400, 401, 403, 429} {
		if gqShouldHedgeEarlyFailure(st, nil) {
			t.Fatalf("must not hedge deterministic HTTP %d", st)
		}
	}
	if !gqShouldHedgeEarlyFailure(502, nil) || !gqShouldHedgeEarlyFailure(0, uerr(io.EOF)) {
		t.Fatal("transient 502/EOF should be eligible for early hedge")
	}
}

func TestGQFirstTextTimeoutDisabledWhenZero(t *testing.T) {
	rtMu.Lock()
	old := rtVal.GraphQLFirstTextSec
	rtVal.GraphQLFirstTextSec = 0
	rtMu.Unlock()
	t.Cleanup(func() {
		rtMu.Lock()
		rtVal.GraphQLFirstTextSec = old
		rtMu.Unlock()
	})
	if got := gqFirstTextTimeout(); got != 0 {
		t.Fatalf("gqFirstTextTimeout() = %v when GraphQLFirstTextSec=0, want 0", got)
	}
	rtMu.Lock()
	rtVal.GraphQLFirstTextSec = 30
	rtMu.Unlock()
	if got := gqFirstTextTimeout(); got != 30*time.Second {
		t.Fatalf("gqFirstTextTimeout() = %v, want 30s", got)
	}
}

func TestGQStallBackoffAndResetState(t *testing.T) {
	clearGraphQLState()
	t.Cleanup(func() { clearGraphQLState() })

	a1 := addTestAccount(t, "gqStall1")
	a2 := addTestAccount(t, "gqStall2")

	gqMarkStall(a1, hexNeon4)
	ex := gqSkipStalled(map[int64]bool{}, hexNeon4)
	if !ex[a1] || ex[a2] {
		t.Fatalf("expected only stalled account %d skipped, got %v", a1, ex)
	}
	// When all accounts are stalled, at least one enabled account must remain unexcluded.
	gqMarkStall(a2, hexNeon4)
	exAll := gqSkipStalled(map[int64]bool{}, hexNeon4)
	if exAll[a1] && exAll[a2] {
		t.Fatalf("gqSkipStalled must leave at least one enabled account available: %v", exAll)
	}

	cleared := resetRuntimeState()
	if cleared["graphql_stalls"] < 2 {
		t.Fatalf("expected resetRuntimeState to clear graphql_stalls, got %v", cleared)
	}
	if got := gqSkipStalled(map[int64]bool{}, hexNeon4); len(got) != 0 {
		t.Fatalf("expected empty skip map after resetRuntimeState, got %v", got)
	}
}

func TestGQPageTokensReuseAndInvalidation(t *testing.T) {
	cookie := "SAPISID=test-gq-sapisid; __Secure-1PSID=test-gq-psid"
	key := xsrfKey(cookie, 0)
	invalidateXSRF(cookie)
	t.Cleanup(func() { invalidateXSRF(cookie) })

	xsrfMu.Lock()
	xsrfCache[key] = xsrfEntry{
		token:       "snlm:1",
		serverToken: "srv-cached-123",
		apiKey:      "AIzaCachedKey1234567890123456789012345",
		fetched:     time.Now(),
	}
	xsrfMu.Unlock()

	tok, err := gqPageTokens(cookie, 0, "")
	if err != nil {
		t.Fatalf("gqPageTokens error: %v", err)
	}
	if tok.serverToken != "srv-cached-123" || tok.apiKey != "AIzaCachedKey1234567890123456789012345" {
		t.Fatalf("unexpected cached tokens: %+v", tok)
	}

	invalidateXSRF(cookie)
	gqTokMu.Lock()
	_, stillCached := gqTokMap[key]
	gqTokMu.Unlock()
	if stillCached {
		t.Fatal("invalidateXSRF did not evict gqTokMap")
	}
}

// GraphQL 路径的网络层失败（出口连不上）必须记到出口上，否则死出口永远不熔断。
func TestGraphQLNetworkFailureCountsAgainstExit(t *testing.T) {
	ids := withDeadProxies(t, false, 1)
	acct := addTestAccount(t, "gqDeadExit")
	a := accountByID(acct)
	bindAccountProxy(acct, ids[0])
	key := xsrfKey(a.Cookie, a.AuthUser)
	xsrfMu.Lock()
	xsrfCache[key] = xsrfEntry{token: "t", serverToken: "st", apiKey: "AIzaTest", fetched: time.Now()}
	xsrfMu.Unlock()
	tierMu.Lock()
	tierCache[key] = tierEntry{tier: 0, fetched: time.Now(), ttl: time.Hour}
	tierMu.Unlock()
	rtMu.Lock()
	oldGQ, oldHedge := rtVal.GraphQLAPI, rtVal.GraphQLHedgeSec
	rtVal.GraphQLAPI = true
	rtVal.GraphQLHedgeSec = 0
	rtMu.Unlock()
	t.Cleanup(func() {
		rtMu.Lock()
		rtVal.GraphQLAPI, rtVal.GraphQLHedgeSec = oldGQ, oldHedge
		rtMu.Unlock()
		invalidateXSRF(a.Cookie)
		tierMu.Lock()
		delete(tierCache, key)
		tierMu.Unlock()
	})

	conv := &convState{cookie: a.Cookie, sapisid: extractSAPISID(a.Cookie), isLogin: true,
		accountID: acct, authuser: a.AuthUser, proxyID: ids[0]}
	if _, err := streamGenerateConv("hi", Models["gemini-4-helium"], conv, nil, nil); err == nil {
		t.Fatal("出口连不上，GraphQL 请求不该成功")
	}
	if n := proxyFailCount(ids[0]); n != 1 {
		t.Fatalf("GraphQL 出口连不上应记出口失败 1 次，实际 %d", n)
	}
}
