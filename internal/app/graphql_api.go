package app

// GraphQL WebChannel 传输层（executeGraphqlStream）。
//
// 新版 Gemini 网页客户端使用 WebChannel + GraphQL subscription：
//   端点：https://geminiweb-pa.clients6.google.com/v1/executeGraphqlStream
//   流程：握手（POST count=0，带 $httpHeaders）拿 SID + gsessionid
//        → GET 长轮询下行（带 AID 断线续连）
//        → POST ofs=0 sessionRequest.initialRequest（建会话）
//        → 收到 initialResponse 后 POST ofs=1 start（graphqlSubscriptionChatTransportSubscription）
//        → 下行事件 payloadJson.data.generate：phase ROUTED → STREAMING → COMPLETED（或 {"complete":{}}）
//
// 下行帧被重组为老格式 wrb.fr 行（正文 inner[4][0][1]、思考 inner[4][0][37][0][0]、
// 模型名 inner[4][0][45] = [hex,null,null,name]、会话信息 inner[1] / inner[26]、
// 失败标记 inner[31]），因此 strict_model、流式 diff、工具解析、多轮续接、
// hasContentFrame 等下游逻辑全部原样复用。

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/google/uuid"
)

const (
	gqEndpoint          = "https://geminiweb-pa.clients6.google.com/v1/executeGraphqlStream"
	gqDefaultPersistedQ = "2/WlDwdNFhy/DgMRKj1eT1RjHBBNKQqOyl7NHSLhXlbuU="
	gqConvTTL           = 60 * time.Minute
	gqInitAckTimeout    = 2 * time.Second
)

func gqPersistedQueryID() string {
	if v := strings.TrimSpace(os.Getenv("GEMINI_GRAPHQL_PQID")); v != "" {
		return v
	}
	return gqDefaultPersistedQ
}

type gqTokens struct {
	serverToken string
	apiKey      string
	fetched     time.Time
}

var (
	gqTokMu      sync.Mutex
	gqTokMap     = map[string]*gqTokens{}
	gqConvMu     sync.Mutex
	gqKnownConvs = map[string]time.Time{}
)

var gqLogSeq atomic.Int64

func invalidateGraphQLTokens(cookie string) {
	if cookie == "" {
		return
	}
	gqTokMu.Lock()
	for n := 0; n <= maxAuthUser; n++ {
		delete(gqTokMap, xsrfKey(cookie, n))
	}
	gqTokMu.Unlock()
}

func gqPageTokens(cookie string, authuser int, proxyURL string) (*gqTokens, error) {
	key := xsrfKey(cookie, authuser)
	gqTokMu.Lock()
	if t, ok := gqTokMap[key]; ok && time.Since(t.fetched) < xsrfTTL {
		gqTokMu.Unlock()
		return t, nil
	}
	gqTokMu.Unlock()

	// 优先复用 XSRF 缓存里同一份 /app 抓到的 serverToken/apiKey，避免二次抓页。
	xsrfMu.Lock()
	if e, ok := xsrfCache[key]; ok && e.serverToken != "" && e.apiKey != "" && time.Since(e.fetched) < xsrfTTL {
		t := &gqTokens{serverToken: e.serverToken, apiKey: e.apiKey, fetched: e.fetched}
		xsrfMu.Unlock()
		gqTokMu.Lock()
		gqTokMap[key] = t
		gqTokMu.Unlock()
		return t, nil
	}
	gen := xsrfGen
	xsrfMu.Unlock()

	e, err := doXSRFFlight("xsrf:"+key, func() (xsrfEntry, error) {
		return fetchPageTokensFn(cookie, authuser, proxyURL)
	})
	if err != nil {
		return nil, err
	}
	if e.token != "" {
		xsrfMu.Lock()
		if xsrfGen == gen {
			xsrfCache[key] = e
		}
		xsrfMu.Unlock()
	}
	if e.serverToken == "" || e.apiKey == "" {
		return nil, errors.New("graphql: /app 缺 serverToken(PI9WOb)/apiKey(d2zJAe)")
	}
	t := &gqTokens{serverToken: e.serverToken, apiKey: e.apiKey, fetched: time.Now()}
	gqTokMu.Lock()
	gqTokMap[key] = t
	gqTokMu.Unlock()
	return t, nil
}

// gqIsKnownConv 判断 conv.cid 是否为本进程经 GraphQL 建立的会话（避免拿老协议 cid 去续）。
func gqIsKnownConv(id string) bool {
	if id == "" {
		return false
	}
	gqConvMu.Lock()
	defer gqConvMu.Unlock()
	t, ok := gqKnownConvs[id]
	if !ok {
		return false
	}
	if time.Since(t) > gqConvTTL {
		delete(gqKnownConvs, id)
		return false
	}
	return true
}

func gqRememberConv(id string) {
	if id == "" {
		return
	}
	now := time.Now()
	gqConvMu.Lock()
	if len(gqKnownConvs) > 256 {
		for k, ts := range gqKnownConvs {
			if now.Sub(ts) > gqConvTTL {
				delete(gqKnownConvs, k)
			}
		}
	}
	gqKnownConvs[id] = now
	gqConvMu.Unlock()
}

func gqSAPISIDHash(sapisid string) string {
	ts := time.Now().Unix()
	h := sha1.Sum([]byte(fmt.Sprintf("%d %s https://gemini.google.com", ts, sapisid)))
	hs := hex.EncodeToString(h[:])
	return fmt.Sprintf("SAPISIDHASH %d_%s SAPISID1PHASH %d_%s_u SAPISID3PHASH %d_%s_u", ts, hs, ts, hs, ts, hs)
}

func gqZX() string {
	const chars = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 12)
	for i := range b {
		b[i] = chars[rand.Intn(len(chars))]
	}
	return string(b)
}

func gqHTTPHeaders(tok *gqTokens, cookie, sapisid string, authuser int) string {
	var b strings.Builder
	add := func(k, v string) { b.WriteString(k + ":" + v + "\r\n") }
	if cookie != "" && sapisid != "" {
		add("Authorization", gqSAPISIDHash(sapisid))
		add("X-Goog-AuthUser", strconv.Itoa(authuser))
	}
	add("X-Goog-Api-Key", tok.apiKey)
	if tok.serverToken != "" {
		add("X-Server-Token", tok.serverToken)
	}
	return b.String()
}

// gqSend 与 wcSend 遵循同一套出口策略：
//   - 配了代理：走 getStdlibStreamClient（校验代理 URL、fail-closed、无固定 Client.Timeout、错误自动驱逐连接池）。
//   - 直连：走 getTLSClient（保留真实 Chrome/Firefox TLS 指纹，超时/EOF 自动驱逐僵死连接）。
// 所有连接层错误经 wcRedactErr 剥离查询串，防止 $httpHeaders 里的凭证泄漏。
func gqSend(ctx context.Context, method, u, body, cookie, proxyURL string) (*wcResp, error) {
	headers := map[string]string{
		"Accept":          "*/*",
		"Accept-Language": "en-US,en;q=0.9",
		"Origin":          "https://gemini.google.com",
		"Referer":         "https://gemini.google.com/",
	}
	if method == "POST" {
		headers["Content-Type"] = "application/x-www-form-urlencoded"
	}
	if cookie != "" {
		headers["Cookie"] = cookie
	}
	var rd io.Reader
	if method == "POST" {
		rd = strings.NewReader(body)
	}
	if proxyURL != "" {
		req, err := http.NewRequestWithContext(ctx, method, u, rd)
		if err != nil {
			return nil, err
		}
		applyChromeHeaders(req)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := getStdlibStreamClient(proxyURL).Do(req)
		if err != nil {
			return nil, wcRedactErr(err)
		}
		return &wcResp{resp.StatusCode, resp.Header.Values("Set-Cookie"),
			resp.Header.Get("X-HTTP-Session-Id"), resp.Body}, nil
	}
	req, err := fhttp.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return nil, err
	}
	applyBrowserFHeaders(req)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := getTLSClient().Do(req)
	if err != nil {
		return nil, wcRedactErr(err)
	}
	return &wcResp{resp.StatusCode, resp.Header.Values("Set-Cookie"),
		resp.Header.Get("X-HTTP-Session-Id"), resp.Body}, nil
}

// gqTurnParams 是一次 GraphQL 生成所需的全部参数。
type gqTurnParams struct {
	HexID       string
	Mode        int
	ThinkLevel  string // THINKING_LEVEL_STANDARD / THINKING_LEVEL_EXTENDED / THINKING_LEVEL_MEDIUM
	Smart       bool
	Cookie      string
	SAPISID     string
	AuthUser    int
	ProxyURL    string
	Prompt      string
	AccountID   int64
	Attachments []gqAttachment
	// 多轮续接（可选）
	ConvID  string
	FpVer   string
	TurnIdx int // 从 1 开始（首轮 1）
}

type gqFrameInfo struct {
	text   string // 累积正文
	reason string // 思考链（如有）
	model  string // modelAttributionName
	phase  string
	errMsg string
	convID string
	reqID  string
	fpVer  string
	failed bool
}

func gqDebugDescribePayload(pjStr string) string {
	var pj map[string]interface{}
	if json.Unmarshal([]byte(pjStr), &pj) != nil {
		return "bad-json"
	}
	data, _ := pj["data"].(map[string]interface{})
	gen, _ := data["generate"].(map[string]interface{})
	if gen == nil {
		keys := []string{}
		for k := range pj {
			keys = append(keys, k)
		}
		for k := range data {
			keys = append(keys, "data."+k)
		}
		b, _ := json.Marshal(pj)
		return fmt.Sprintf("non-generate keys=%v raw=%s", keys, truncate(string(b), 300))
	}
	phase, _ := gen["phase"].(string)
	out := fmt.Sprintf("phase=%s", phase)
	if turn, ok := gen["turn"].(map[string]interface{}); ok {
		if resp, ok := turn["response"].(map[string]interface{}); ok {
			rk := []string{}
			for k := range resp {
				rk = append(rk, k)
			}
			out += fmt.Sprintf(" respKeys=%v", rk)
			if mrs, ok := resp["modelResponses"].([]interface{}); ok && len(mrs) > 0 {
				if m0, ok := mrs[0].(map[string]interface{}); ok {
					mk := []string{}
					for k, v := range m0 {
						vb, _ := json.Marshal(v)
						mk = append(mk, fmt.Sprintf("%s(len=%d)", k, len(vb)))
					}
					out += fmt.Sprintf(" m0Keys=%v", mk)
				}
			}
		}
	}
	return out
}

func gqParseGeneratePayload(pjStr string) (gqFrameInfo, bool) {
	var out gqFrameInfo
	var pj map[string]interface{}
	if json.Unmarshal([]byte(pjStr), &pj) != nil {
		return out, false
	}
	data, _ := pj["data"].(map[string]interface{})
	if data == nil {
		return out, false
	}
	gen, _ := data["generate"].(map[string]interface{})
	if gen == nil {
		return out, false
	}
	out.phase, _ = gen["phase"].(string)
	out.convID, _ = gen["conversationId"].(string)
	out.reqID, _ = gen["requestId"].(string)
	if cci, ok := gen["conversationContinuationIdentifiers"].(map[string]interface{}); ok {
		out.fpVer, _ = cci["fpHistoryVersion"].(string)
	}
	if em, ok := gen["error"].(map[string]interface{}); ok && em != nil {
		if b, err := json.Marshal(em); err == nil {
			out.errMsg = string(b)
		}
	}
	turn, _ := gen["turn"].(map[string]interface{})
	if turn != nil {
		resp, _ := turn["response"].(map[string]interface{})
		if resp != nil {
			if rf, ok := resp["responseFailed"].(bool); ok && rf {
				out.failed = true
			}
			if mn, ok := resp["modelAttributionName"].(string); ok {
				out.model = mn
			}
			if mrs, ok := resp["modelResponses"].([]interface{}); ok {
				for _, m := range mrs {
					m0, ok := m.(map[string]interface{})
					if !ok {
						continue
					}
					if tr, ok := m0["textResponse"].(map[string]interface{}); ok {
						if tx, ok := tr["text"].(string); ok && tx != "" {
							if len(tx) >= len(out.text) {
								out.text = tx
							}
						}
					}
					if th, ok := m0["thoughts"].(map[string]interface{}); ok {
						if steps, ok := th["thoughtSteps"].([]interface{}); ok {
							if r := gqExtractThoughts(steps); len(r) > len(out.reason) {
								out.reason = r
							}
						}
					}
				}
			}
		}
	}
	return out, true
}

// gqExtractThoughts 从 thoughts.thoughtSteps（字符串、嵌套数组或对象步骤）提取可读思考链。
func gqExtractThoughts(steps []interface{}) string {
	var parts []string
	seen := map[string]bool{}
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			return
		}
		seen[s] = true
		parts = append(parts, s)
	}
	for _, step := range steps {
		gqCollectThoughtValue(step, 0, add)
	}
	return strings.Join(parts, "\n\n")
}

func gqCollectThoughtValue(v interface{}, depth int, add func(string)) {
	if depth > 6 || v == nil {
		return
	}
	switch x := v.(type) {
	case string:
		if strings.TrimSpace(x) != "" {
			add(x)
		}
	case []interface{}:
		for _, e := range x {
			gqCollectThoughtValue(e, depth+1, add)
		}
	case map[string]interface{}:
		// 按确定顺序读取常见正文键（兼容 title + text/thought/content/summary 结构）。
		matched := false
		for _, k := range []string{"title", "header", "text", "thought", "summary", "content", "body", "markdown", "thoughtText"} {
			if val, ok := x[k]; ok && val != nil {
				matched = true
				gqCollectThoughtValue(val, depth+1, add)
			}
		}
		if matched {
			return
		}
		// 未知嵌套字段兜底：跳过明显是元数据的键。
		for k, val := range x {
			switch strings.ToLower(k) {
			case "id", "stepid", "type", "status", "phase", "__typename", "index", "timestamp":
				continue
			}
			if _, isStr := val.(string); isStr {
				if len(val.(string)) <= 20 {
					continue
				}
			}
			gqCollectThoughtValue(val, depth+1, add)
		}
	}
}

// gqFailurePhrases 是上游「出错话术」文本特征（GraphQL 里 responseFailed 不一定置位，
// 且可能在 STREAMING 阶段就开始逐段吐出）。
var gqFailurePhrases = []string{
	"I seem to be encountering an error",
	"Something went wrong and I can't respond",
	"Sorry, something went wrong",
	"An error occurred while generating",
	"I encountered an error",
}

func gqIsFailureText(text string) bool {
	t := strings.ToLower(strings.TrimSpace(text))
	if t == "" {
		return false
	}
	for _, p := range gqFailurePhrases {
		if strings.HasPrefix(t, strings.ToLower(p)) {
			return true
		}
	}
	return false
}

// gqMightBeFailurePrefix 判断尚未向客户端吐过正文时，短文本是否只是某条已知出错话术的开头。
// 命中时暂缓发送直到下一帧澄清，防止「I seem to be...」流式泄漏给客户端后再触发失败标记。
func gqMightBeFailurePrefix(text string) bool {
	t := strings.ToLower(strings.TrimSpace(text))
	if t == "" {
		return false
	}
	for _, p := range gqFailurePhrases {
		pl := strings.ToLower(p)
		if len(t) < len(pl) && strings.HasPrefix(pl, t) {
			return true
		}
	}
	return false
}

// gqWrapLegacyLine 把 GraphQL 一帧正文/思考/模型名包成老 wrb.fr 行，供现有解析器原样复用。
func gqWrapLegacyLine(text, reason, model, hexID, convID, reqID, fpVer string, fail bool) string {
	p0 := make([]interface{}, 46)
	p0[1] = []interface{}{text}
	if reason != "" {
		p0[37] = []interface{}{[]interface{}{reason}}
	}
	// 供 upstreamModelRe（"hex",null,null,"name"）匹配：inner[4][0][45]
	if model != "" {
		hx := hexID
		if len(hx) != 16 {
			hx = "0000000000000000"
		}
		p0[45] = []interface{}{hx, nil, nil, model}
	}
	inner := make([]interface{}, 50)
	// parseConvIDs 从 inner[1] 取 [cid, rid]、inner[26] 取 tok26；用 tok26 槽位携带 fpHistoryVersion。
	inner[1] = []interface{}{convID, reqID}
	inner[26] = fpVer
	inner[4] = []interface{}{p0}
	if fail {
		inner[31] = true
	}
	ib, _ := json.Marshal(inner)
	line, _ := json.Marshal([]interface{}{[]interface{}{"wrb.fr", nil, string(ib)}})
	return string(line)
}

var gqCaps = []interface{}{
	"AST",
	"SIMPLIFIED_CONVERSATION_TURN_CONTRACT",
	"MULTI_MODE_PICKER",
	"IN_CHAT_PROMO_INLINE",
	"IN_CHAT_PROMO_OVERLAY",
	"IN_CHAT_PROMO_MODAL",
	"REMY_CONFIRMATION_BOOKING_CARD",
}

type gqAttachment struct {
	Name string `json:"name"`
	Blob gqBlob `json:"blob"`
}

type gqBlob struct {
	FileType string `json:"fileType"`
	MimeType string `json:"mimeType"`
	BlobID   string `json:"blobId"`
	CacheKey string `json:"cacheKey"`
}

func gqRequestTemplate(p gqTurnParams, text, turnID string, forInitial bool) map[string]interface{} {
	query := map[string]interface{}{"text": text, "isZeroStatePrompt": false}
	if !forInitial && len(p.Attachments) > 0 {
		query["attachments"] = p.Attachments
	}
	m := map[string]interface{}{
		"interfaceLocale":            map[string]interface{}{"languageCode": "en"},
		"enableTokenStreaming":       true,
		"disableQuiz":                false,
		"clientCapabilities":         gqCaps,
		"requestedModeId":            p.HexID,
		"requestedModeCategory":      p.cat(),
		"requestedThinkingLevel":     p.thinkLevel(),
		"smartModelSelectionEnabled": p.Smart,
		"memoryOptions":              map[string]interface{}{"retrievalMode": "RETRIEVAL_MODE_ENABLED"},
		"clientTheme":                "CLIENT_THEME_LIGHT",
		"uiProperties":               map[string]interface{}{"darkModeEnabled": false},
		"query":                      query,
		"identifiers":                map[string]interface{}{},
		"clientTurnId":               turnID,
	}
	if !forInitial {
		m["isPersonalContextDisabled"] = false
	}
	if p.ConvID != "" {
		m["conversationContinuationIdentifiers"] = map[string]interface{}{
			"conversationId":   p.ConvID,
			"fpHistoryVersion": p.FpVer,
		}
	}
	return m
}

func (p gqTurnParams) cat() string {
	switch p.Mode {
	case 1, 6:
		return "MODE_CATEGORY_FAST"
	case 3, 8:
		return "MODE_CATEGORY_PRO"
	default:
		return "MODE_CATEGORY_PRO"
	}
}

func (p gqTurnParams) thinkLevel() string {
	if p.ThinkLevel != "" {
		return p.ThinkLevel
	}
	return "THINKING_LEVEL_STANDARD"
}

// gqThinkLevel 把老协议的思考线值（1 普通 / 2 扩展 / 4 中档）映射到 GraphQL 枚举。
func gqThinkLevel(tw int) string {
	switch tw {
	case thinkingExtended:
		return "THINKING_LEVEL_EXTENDED"
	case thinkingMedium:
		return "THINKING_LEVEL_MEDIUM"
	default:
		return "THINKING_LEVEL_STANDARD"
	}
}

// --- 近期挂起账号短时避让（30s~180s，不锁死账号）---

var gqStallMu sync.Mutex

type gqStallRec struct {
	until time.Time
	n     int
}

var gqStallMap = map[string]gqStallRec{}

func gqStallKey(acctID int64, hex string) string { return fmt.Sprintf("%d|%s", acctID, hex) }

func gqMarkStall(acctID int64, hex string) {
	if acctID <= 0 {
		return
	}
	now := time.Now()
	gqStallMu.Lock()
	defer gqStallMu.Unlock()
	for k, v := range gqStallMap {
		if v.until.Before(now) {
			delete(gqStallMap, k)
		}
	}
	k := gqStallKey(acctID, hex)
	r := gqStallMap[k]
	r.n++
	sec := 30 * r.n
	if sec > 180 {
		sec = 180
	}
	r.until = now.Add(time.Duration(sec) * time.Second)
	gqStallMap[k] = r
}

func gqClearStall(acctID int64, hex string) {
	if acctID <= 0 {
		return
	}
	gqStallMu.Lock()
	delete(gqStallMap, gqStallKey(acctID, hex))
	gqStallMu.Unlock()
}

func gqClearAccountStalls(acctID int64) {
	if acctID <= 0 {
		return
	}
	prefix := strconv.FormatInt(acctID, 10) + "|"
	gqStallMu.Lock()
	for k := range gqStallMap {
		if strings.HasPrefix(k, prefix) {
			delete(gqStallMap, k)
		}
	}
	gqStallMu.Unlock()
}

func clearGraphQLState() int {
	gqStallMu.Lock()
	n := len(gqStallMap)
	gqStallMap = map[string]gqStallRec{}
	gqStallMu.Unlock()
	return n
}

// gqSkipStalled 叠加近期 GraphQL 挂起的号到排除集，同时保证池里至少剩一个未排除的启用号。
func gqSkipStalled(exclude map[int64]bool, hex string) map[int64]bool {
	gqStallMu.Lock()
	now := time.Now()
	var cands []int64
	for k, r := range gqStallMap {
		if r.until.Before(now) {
			delete(gqStallMap, k)
			continue
		}
		parts := strings.SplitN(k, "|", 2)
		if len(parts) != 2 || parts[1] != hex {
			continue
		}
		id, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil || id <= 0 || exclude[id] {
			continue
		}
		cands = append(cands, id)
	}
	gqStallMu.Unlock()
	if len(cands) == 0 {
		return exclude
	}
	enabledIDs := map[int64]bool{}
	for _, a := range accountList() {
		if a.Status == "enabled" {
			enabledIDs[a.ID] = true
		}
	}
	remaining := 0
	for id := range enabledIDs {
		if !exclude[id] {
			remaining++
		}
	}
	if remaining <= 1 {
		return exclude
	}
	out := make(map[int64]bool, len(exclude)+len(cands))
	for k, v := range exclude {
		out[k] = v
	}
	for _, id := range cands {
		if !enabledIDs[id] || out[id] {
			continue
		}
		if remaining-1 >= 1 {
			out[id] = true
			remaining--
		}
	}
	return out
}

func gqSkipStalledIfOn(exclude map[int64]bool, hex string) map[int64]bool {
	if !rtCfg().GraphQLAPI {
		return exclude
	}
	return gqSkipStalled(exclude, hex)
}

// gqFirstTextTimeout 返回首字看门狗超时；<= 0 表示关闭。
func gqFirstTextTimeout() time.Duration {
	sec := rtCfg().GraphQLFirstTextSec
	if sec <= 0 {
		return 0
	}
	return time.Duration(sec) * time.Second
}

// gqErrBlamesExit 判断 GraphQL 传输失败该不该记到出口头上（recordProxyResult）。
//
// 只认网络层错误：EOF、连接被重置/拒绝、拨号或 TLS 失败、代理连不上（都是 *url.Error）。
// 不认：首字超时/总超时（模型或上游慢）、对冲输家被取消、出错话术、以及逻辑/状态错误。
func gqErrBlamesExit(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errIdleTimeout) || errors.Is(err, errUpstreamTimeout) ||
		errors.Is(err, errUpstreamFailureReply) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		if errors.Is(ue.Err, context.Canceled) || errors.Is(ue.Err, context.DeadlineExceeded) {
			return false
		}
		return true
	}
	return false
}

// gqShouldHedgeEarlyFailure 判断首请求在 hedgeDelay 之前结束时，是否值得立即启动对冲重试。
// 确定性账号/模型/鉴权/配额类错误不应对同账号立刻对冲，应交由外层换号或返回。
func gqShouldHedgeEarlyFailure(status int, err error) bool {
	if err != nil {
		var mde *ModelDowngradedError
		if errors.As(err, &mde) {
			return false
		}
		if errors.Is(err, errUpstreamFailureReply) || errors.Is(err, context.Canceled) {
			return false
		}
		return true
	}
	switch status {
	case 200, 400, 401, 403, 429:
		return false
	}
	return true
}

// doGraphQLRequest 支持可选首字竞速对冲（graphql_hedge_sec > 0）：
// 首请求超过 hedge_sec 未产出任何内容时并发起第二条全新会话，先出内容者胜出并立即取消另一条。
func doGraphQLRequest(p gqTurnParams, onLine func(string) error) (int, []byte, int64, []string, error) {
	hedgeSec := rtCfg().GraphQLHedgeSec
	if hedgeSec <= 0 {
		return doGraphQLAttempt(context.Background(), p, onLine)
	}
	hedgeDelay := time.Duration(hedgeSec) * time.Second

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	type gqRes struct {
		st   int
		raw  []byte
		ttfb int64
		sc   []string
		err  error
	}

	var mu sync.Mutex
	winnerID := int32(0)

	runOne := func(id int32, ctx context.Context, otherCancel context.CancelFunc) <-chan gqRes {
		ch := make(chan gqRes, 1)
		go func() {
			var cb func(string) error
			if onLine != nil {
				cb = func(line string) error {
					mu.Lock()
					w := winnerID
					if w == 0 && line != "" {
						winnerID = id
						w = id
						otherCancel()
					}
					mu.Unlock()
					if w != id {
						return errors.New("hedge superseded")
					}
					return onLine(line)
				}
			}
			st, raw, ttfb, sc, err := doGraphQLAttempt(ctx, p, cb)
			if err == nil && st == 200 && len(raw) > 0 {
				mu.Lock()
				if winnerID == 0 {
					winnerID = id
					otherCancel()
				}
				mu.Unlock()
			}
			ch <- gqRes{st, raw, ttfb, sc, err}
		}()
		return ch
	}

	ch1 := runOne(1, ctx1, cancel2)
	var ch2 <-chan gqRes
	secondStarted := false
	timer := time.NewTimer(hedgeDelay)
	defer timer.Stop()
	tCh := timer.C

	var lastRes gqRes
	for ch1 != nil || ch2 != nil {
		select {
		case r := <-ch1:
			ch1 = nil
			lastRes = r
			mu.Lock()
			w := winnerID
			mu.Unlock()
			if w == 1 || (w == 0 && ch2 == nil && secondStarted) {
				return r.st, r.raw, r.ttfb, r.sc, r.err
			}
			if w == 0 && ch2 == nil && !secondStarted {
				if !gqShouldHedgeEarlyFailure(r.st, r.err) {
					return r.st, r.raw, r.ttfb, r.sc, r.err
				}
				secondStarted = true
				tCh = nil
				ch2 = runOne(2, ctx2, cancel1)
			}
		case r := <-ch2:
			ch2 = nil
			lastRes = r
			mu.Lock()
			w := winnerID
			mu.Unlock()
			if w == 2 || (w == 0 && ch1 == nil) {
				return r.st, r.raw, r.ttfb, r.sc, r.err
			}
		case <-tCh:
			tCh = nil
			mu.Lock()
			w := winnerID
			mu.Unlock()
			if w == 0 && !secondStarted {
				secondStarted = true
				logf("[hedge] GraphQL 首字 %dms 未出，启动第二条并发对冲会话（authuser=%d）", hedgeSec*1000, p.AuthUser)
				ch2 = runOne(2, ctx2, cancel1)
			}
		}
	}
	return lastRes.st, lastRes.raw, lastRes.ttfb, lastRes.sc, lastRes.err
}

func doGraphQLAttempt(ctx context.Context, p gqTurnParams, onLine func(string) error) (int, []byte, int64, []string, error) {
	startAt := time.Now()
	tok, err := gqPageTokens(p.Cookie, p.AuthUser, p.ProxyURL)
	if err != nil {
		return 0, nil, 0, nil, err
	}
	timeout := time.Duration(rtCfg().RequestTimeout) * time.Second
	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	sapisid := p.SAPISID
	if sapisid == "" && p.Cookie != "" {
		sapisid = extractSAPISID(p.Cookie)
	}
	headers := gqHTTPHeaders(tok, p.Cookie, sapisid, p.AuthUser)

	var setCookie []string
	var scMu sync.Mutex
	keepSC := func(sc []string) {
		if len(sc) == 0 {
			return
		}
		scMu.Lock()
		setCookie = append(setCookie, sc...)
		scMu.Unlock()
	}
	snapshotCookies := func() []string {
		scMu.Lock()
		defer scMu.Unlock()
		if len(setCookie) == 0 {
			return nil
		}
		out := make([]string, len(setCookie))
		copy(out, setCookie)
		return out
	}

	gqLogID := gqLogSeq.Add(1)

	// 1) 握手
	rid := int64(10000 + rand.Intn(80000))
	hsURL := fmt.Sprintf("%s?VER=8&$httpHeaders=%s&RID=%d&CVER=22&X-HTTP-Session-Id=gsessionid&zx=%s&t=1",
		gqEndpoint, url.QueryEscape(headers), rid, gqZX())
	rid++
	hs, err := gqSend(ctx, "POST", hsURL, "headers="+url.QueryEscape(headers)+"&count=0", p.Cookie, p.ProxyURL)
	if err != nil {
		return 0, nil, 0, nil, err
	}
	keepSC(hs.setCookie)
	hsBody, _ := io.ReadAll(io.LimitReader(hs.body, 1<<20))
	hs.body.Close()
	if hs.status != 200 {
		if hs.status == 400 || hs.status == 401 || hs.status == 403 {
			invalidateXSRF(p.Cookie)
		}
		return hs.status, hsBody, 0, snapshotCookies(), nil
	}
	var sid string
	_ = wcReadFrames(bytes.NewReader(hsBody), func(it wcItem) bool {
		var arr []interface{}
		if json.Unmarshal(it.Payload, &arr) == nil && len(arr) >= 2 && arr[0] == "c" {
			sid, _ = arr[1].(string)
			return false
		}
		return true
	})
	gsid := hs.sessionID
	logf("[graphql #%d] acct=%d hex=%s think=%s 握手 %dms sid=%v gsid=%v",
		gqLogID, p.AuthUser, p.HexID, p.thinkLevel(), time.Since(startAt).Milliseconds(), sid != "", gsid != "")
	if sid == "" || gsid == "" {
		return 502, []byte("graphql handshake missing session: " + truncate(string(hsBody), 200)), 0, snapshotCookies(), nil
	}
	sess := "gsessionid=" + url.QueryEscape(gsid) + "&SID=" + url.QueryEscape(sid)

	// 2) 下行长轮询 goroutine（服务端关流就带 AID 重连，直到 ctx 结束或收到结束标记）
	var lastID atomic.Int64
	events := make(chan wcItem, 256)
	getReady := make(chan struct{})
	getErr := make(chan error, 1)
	var readyOnce sync.Once
	go func() {
		defer close(events)
		for ctx.Err() == nil {
			gURL := fmt.Sprintf("%s?%s&VER=8&$httpHeaders=%s&RID=rpc&AID=%d&CI=0&TYPE=xmlhttp&zx=%s&t=1",
				gqEndpoint, sess, url.QueryEscape(headers), lastID.Load(), gqZX())
			g, err := gqSend(ctx, "GET", gURL, "", p.Cookie, p.ProxyURL)
			if err != nil {
				if ctx.Err() == nil {
					select {
					case getErr <- err:
					default:
					}
				}
				return
			}
			keepSC(g.setCookie)
			if g.status != 200 {
				b, _ := io.ReadAll(io.LimitReader(g.body, 4096))
				g.body.Close()
				if ctx.Err() == nil {
					select {
					case getErr <- fmt.Errorf("graphql 下行 HTTP %d: %s", g.status, truncate(string(b), 200)):
					default:
					}
				}
				return
			}
			readyOnce.Do(func() { close(getReady) })
			rerr := wcReadFrames(bufio.NewReaderSize(g.body, 64<<10), func(it wcItem) bool {
				if it.ID > lastID.Load() {
					lastID.Store(it.ID)
				}
				select {
				case events <- it:
				case <-ctx.Done():
					return false
				}
				return true
			})
			g.body.Close()
			if ctx.Err() != nil {
				return
			}
			if rerr != nil {
				select {
				case getErr <- rerr:
				default:
				}
				return
			}
		}
	}()

	// 3) 上行
	post := func(ofs int, data interface{}) error {
		j, err := json.Marshal(data)
		if err != nil {
			return err
		}
		n := atomic.AddInt64(&rid, 1) - 1
		pURL := fmt.Sprintf("%s?VER=8&%s&RID=%d&AID=%d&zx=%s&t=1", gqEndpoint, sess, n, lastID.Load(), gqZX())
		body := fmt.Sprintf("count=1&ofs=%d&req0___data__=%s", ofs, url.QueryEscape(string(j)))
		resp, err := gqSend(ctx, "POST", pURL, body, p.Cookie, p.ProxyURL)
		if err != nil {
			return err
		}
		keepSC(resp.setCookie)
		b, _ := io.ReadAll(io.LimitReader(resp.body, 4096))
		resp.body.Close()
		if resp.status != 200 {
			return fmt.Errorf("graphql ofs=%d HTTP %d: %s", ofs, resp.status, truncate(string(b), 160))
		}
		return nil
	}

	select {
	case <-getReady:
	case e := <-getErr:
		return 0, nil, 0, snapshotCookies(), e
	case <-ctx.Done():
		return 0, nil, 0, snapshotCookies(), fmt.Errorf("graphql 下行没建立: %w", ctx.Err())
	}

	turnIdx := p.TurnIdx
	if turnIdx <= 0 {
		turnIdx = 1
	}
	docID := uuid.NewString()
	attemptID := uuid.NewString()
	turnID := fmt.Sprintf("client:chat:[\"document-%s\",\"attempt\",\"%s\",\"%d\"]", docID, attemptID, turnIdx)

	initTemplate := gqRequestTemplate(p, "", turnID, true)
	initReq := map[string]interface{}{
		"sessionRequest": map[string]interface{}{
			"initialRequest": map[string]interface{}{
				"clientSessionTimeUsec": "0",
				"clientMetadata": map[string]interface{}{
					"locale": "en", "requestSource": 1, "modeId": p.HexID, "turnId": turnID,
				},
				"sessionStart": map[string]interface{}{
					"bard": map[string]interface{}{
						"requestTemplate": initTemplate,
						"interactionMode": "BARD_INTERACTION_MODE_CLASSIC",
					},
				},
			},
		},
	}
	if err := post(0, initReq); err != nil {
		logf("[graphql #%d] ofs=0 err %v", gqLogID, err)
		return 0, nil, 0, snapshotCookies(), err
	}

	// 等 initialRequest 的服务端确认（initialResponse）再发正文，避免续接轮时序竞争。
	initTimer := time.NewTimer(gqInitAckTimeout)
waitAck:
	for {
		select {
		case it, ok := <-events:
			if !ok {
				initTimer.Stop()
				select {
				case e := <-getErr:
					return 0, nil, 0, snapshotCookies(), e
				default:
				}
				return 0, nil, 0, snapshotCookies(), errors.New("graphql 下行在 initialRequest 后关闭")
			}
			ps := string(it.Payload)
			if strings.Contains(ps, "initialResponse") {
				logf("[graphql #%d] 收到 initialResponse（+%dms）", gqLogID, time.Since(startAt).Milliseconds())
				break waitAck
			}
			if strings.Contains(ps, `"__sm__"`) {
				if e := wcParseStatus(it.Payload); e != nil {
					initTimer.Stop()
					st := e.httpStatus()
					if st == 400 || st == 401 || st == 403 {
						invalidateXSRF(p.Cookie)
					}
					return st, []byte(e.Error()), 0, snapshotCookies(), nil
				}
			}
		case <-initTimer.C:
			logf("[graphql #%d] 等 initialResponse 超时兜底发正文", gqLogID)
			break waitAck
		case <-ctx.Done():
			initTimer.Stop()
			return 0, nil, 0, snapshotCookies(), fmt.Errorf("graphql 等待会话确认超时: %w", ctx.Err())
		}
	}
	initTimer.Stop()

	tmpl := gqRequestTemplate(p, p.Prompt, turnID, false)
	vars := map[string]interface{}{
		"input": map[string]interface{}{
			"request":      tmpl,
			"clientTurnId": turnID,
		},
		"isAgentDirectMessage":       false,
		"includeClientMutatingOps":   false,
		"includeTurnDebugInfo":       false,
		"includeDebugResponseProtos": false,
	}
	vj, _ := json.Marshal(vars)
	startReq := map[string]interface{}{
		"start": map[string]interface{}{
			"subscriptionId":   "1",
			"persistedQueryId": gqPersistedQueryID(),
			"operationName":    "graphqlSubscriptionChatTransportSubscription",
			"variablesJson":    string(vj),
		},
	}
	if err := post(1, startReq); err != nil {
		logf("[graphql #%d] ofs=1 err %v", gqLogID, err)
		return 0, nil, 0, snapshotCookies(), err
	}
	logf("[graphql #%d] ofs=1 start 已发（prompt %d 字节），开始收帧", gqLogID, len(p.Prompt))

	// 4) 收下行帧并转成老 wrb.fr 行
	var raw strings.Builder
	var ttfb int64 = -1
	lastText := ""
	lastReason := ""
	lastModel := ""
	graphConvID := ""
	graphFP := ""
	graphReqID := ""
	lastDbgPhase := ""
	debugFrames := os.Getenv("GQ_DEBUG_FRAMES") != ""

	firstLimit := gqFirstTextTimeout()
	var tFirst *time.Timer
	var tFirstCh <-chan time.Time
	if firstLimit > 0 {
		tFirst = time.NewTimer(firstLimit)
		tFirstCh = tFirst.C
		defer tFirst.Stop()
	}

	for {
		select {
		case it, ok := <-events:
			if !ok {
				if lastText != "" {
					return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
				}
				select {
				case e := <-getErr:
					if e != nil {
						return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), e
					}
				default:
				}
				if ctx.Err() != nil {
					if errors.Is(ctx.Err(), context.Canceled) {
						return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), ctx.Err()
					}
					return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(),
						fmt.Errorf("graphql 超时（%s）: %w", timeout, errUpstreamTimeout)
				}
				return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
			}
			ps := strings.TrimSpace(string(it.Payload))
			if strings.HasPrefix(ps, "{") || ps == `["noop"]` || ps == `["close"]` {
				if strings.HasPrefix(ps, "{") {
					if e := wcParseStatus(it.Payload); e != nil {
						st := e.httpStatus()
						if st == 400 || st == 401 || st == 403 {
							invalidateXSRF(p.Cookie)
						}
						return st, []byte(e.Error()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
					}
				}
				continue
			}
			var items []map[string]json.RawMessage
			if json.Unmarshal(it.Payload, &items) != nil {
				continue
			}
			for _, m := range items {
				if _, ok := m["subscriptionId"]; !ok {
					continue
				}
				if _, ok := m["complete"]; ok {
					if lastText != "" {
						gqClearStall(p.AccountID, p.HexID)
					}
					return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
				}
				evRaw, hasEv := m["event"]
				if !hasEv {
					continue
				}
				var evObj map[string]json.RawMessage
				if json.Unmarshal(evRaw, &evObj) != nil {
					continue
				}
				pjRaw, ok := evObj["payloadJson"]
				if !ok {
					continue
				}
				var pjStr string
				if json.Unmarshal(pjRaw, &pjStr) != nil {
					continue
				}
				fi, ok := gqParseGeneratePayload(pjStr)
				if !ok {
					if debugFrames {
						logf("[graphql #%d DBG] unparsed: %s", gqLogID, truncate(pjStr, 300))
					}
					continue
				}
				if debugFrames && (fi.text == "" || fi.phase != lastDbgPhase) {
					logf("[graphql #%d DBG] +%dms phase=%s tlen=%d rlen=%d model=%s | %s",
						gqLogID, time.Since(startAt).Milliseconds(), fi.phase, len(fi.text), len(fi.reason), fi.model, gqDebugDescribePayload(pjStr))
					lastDbgPhase = fi.phase
				}
				if fi.convID != "" {
					graphConvID = fi.convID
					gqRememberConv(fi.convID)
				}
				if fi.fpVer != "" {
					graphFP = fi.fpVer
				}
				if graphReqID == "" && fi.reqID != "" {
					graphReqID = fi.reqID
				}
				if fi.model != "" {
					lastModel = fi.model
				}
				if fi.errMsg != "" {
					return 502, []byte("graphql generate error: " + truncate(fi.errMsg, 200)), ttfbOr(ttfb, startAt), snapshotCookies(), nil
				}
				isFail := fi.failed || gqIsFailureText(fi.text)
				emitModel := lastModel
				if isFail {
					logf("[graphql #%d] 上游失败话术/responseFailed（phase=%s text=%q），拦截并标记失败供重试",
						gqLogID, fi.phase, truncate(fi.text, 80))
					line := gqWrapLegacyLine(fi.text, "", emitModel, p.HexID, graphConvID, graphReqID, graphFP, true)
					raw.WriteString(line)
					raw.WriteByte('\n')
					if onLine != nil {
						if err := onLine(line); err != nil {
							return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), err
						}
					}
					return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
				}
				// 先推思考链再推正文，确保客户端收到顺序为 reasoning_content → content。
				if fi.reason != "" && fi.reason != lastReason {
					lastReason = fi.reason
					if ttfb < 0 {
						ttfb = time.Since(startAt).Milliseconds()
					}
					line := gqWrapLegacyLine("", fi.reason, emitModel, p.HexID, graphConvID, graphReqID, graphFP, false)
					raw.WriteString(line)
					raw.WriteByte('\n')
					if onLine != nil {
						if err := onLine(line); err != nil {
							return 200, []byte(raw.String()), ttfb, snapshotCookies(), err
						}
					}
				}
				// 尚未吐过正文时若当前片段是已知出错话术的短前缀（如 "I seem to be"），
				// 等下一帧或 COMPLETED 确认后再决定转发还是拦截，避免泄漏半句报错给客户端。
				holdFailurePrefix := lastText == "" && fi.phase != "COMPLETED" && gqMightBeFailurePrefix(fi.text)
				if fi.text != "" && fi.text != lastText && !holdFailurePrefix {
					lastText = fi.text
					if ttfb < 0 {
						ttfb = time.Since(startAt).Milliseconds()
					}
					line := gqWrapLegacyLine(fi.text, "", emitModel, p.HexID, graphConvID, graphReqID, graphFP, false)
					raw.WriteString(line)
					raw.WriteByte('\n')
					if onLine != nil {
						if err := onLine(line); err != nil {
							return 200, []byte(raw.String()), ttfb, snapshotCookies(), err
						}
					}
				}
				if fi.phase == "COMPLETED" {
					if lastText != "" {
						gqClearStall(p.AccountID, p.HexID)
					}
					logf("[graphql #%d] 完成（model=%s）：首字 %dms，总 %dms，正文 %d 字节，思考 %d 字节，authuser=%d",
						gqLogID, emitModel, ttfbOr(ttfb, startAt), time.Since(startAt).Milliseconds(), len(lastText), len(lastReason), p.AuthUser)
					return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
				}
			}
		case e := <-getErr:
			if lastText != "" {
				return 200, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), nil
			}
			return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), e
		case <-tFirstCh:
			tFirstCh = nil
			// 已吐过正文或思考链就不掐；只在完全没产出时判定上游卡住。
			if lastText == "" && lastReason == "" {
				gqMarkStall(p.AccountID, p.HexID)
				logf("[graphql #%d] 首字超时（%s 无正文/思考），判瞬时失败重试（acct 短时避让）", gqLogID, firstLimit)
				return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(),
					fmt.Errorf("%w: graphql 首字超过 %s 未产出，按瞬时抖动重试", errIdleTimeout, firstLimit)
			}
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(), ctx.Err()
			}
			return 0, []byte(raw.String()), ttfbOr(ttfb, startAt), snapshotCookies(),
				fmt.Errorf("graphql 超时（%s）: %w", timeout, errUpstreamTimeout)
		}
	}
}
