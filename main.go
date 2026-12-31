// keyrelay — self-hosted 1:1 API-key relay for coding agents.
//
// 一客户 = 一条 upstream 真钥匙 + 一把 virtual key（假钥匙）。
// 真钥匙永不离开本进程；客户端断连即取消上游请求；SSE 逐块透传不缓冲。
// 记账：每条请求一行 JSONL（token/模型/四类token数/费用/状态/延迟/来源IP），
// 当日花费实时累计，超 daily_budget_usd 返回 429。
//
// go 1.23+，零第三方依赖。
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const version = "0.1.0"

// ---------- 配置 ----------

type UpstreamCfg struct {
	Name      string `json:"name"`
	BaseURL   string `json:"base_url"` // e.g. https://api.anthropic.com
	APIKeyEnv string `json:"api_key_env"`
	// AuthStyle: "api_key"（默认，发 X-Api-Key）| "bearer"（订阅号 OAuth token，发 Authorization: Bearer）
	AuthStyle string `json:"auth_style"`
	// Proxy：该上游的出口绑定（换脸插座），如 socks5://127.0.0.1:1080
	// ——订阅 token 必须指到"该账号住宅线"的隧道，空=网关自己出
	Proxy string `json:"proxy"`
}

type KeyCfg struct {
	Token          string   `json:"token"`
	Upstream       string   `json:"upstream"`
	Customer       string   `json:"customer"`
	AllowCIDRs     []string `json:"allow_cidrs"`      // 空 = 不限制来源
	DailyBudgetUSD float64  `json:"daily_budget_usd"` // 0 = 不限
}

type TLSCfg struct {
	CertFile string `json:"cert"`
	KeyFile  string `json:"key"`
}

type Prices struct {
	Input         float64 `json:"input"`          // USD / 1M tokens
	Output        float64 `json:"output"`         //
	CacheRead     float64 `json:"cache_read"`     //
	CacheCreation float64 `json:"cache_creation"` //
}

type Config struct {
	Addr       string        `json:"addr"` // 生产建议只绑 127.0.0.1 或 100.64.x（tailnet）
	LedgerDir  string        `json:"ledger_dir"`
	TrustProxy bool          `json:"trust_proxy"` // 仅当置于自家 nginx 之后
	AdminToken string        `json:"admin_token"`
	TLS        TLSCfg        `json:"tls"`
	Prices     Prices        `json:"prices_usd_per_mtok"`
	Upstreams  []UpstreamCfg `json:"upstreams"`
	Keys       []KeyCfg      `json:"keys"`
}

func loadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	cfg := &Config{}
	if err := json.Unmarshal(raw, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:8443"
	}
	if cfg.LedgerDir == "" {
		cfg.LedgerDir = "./ledger"
	}
	return cfg, nil
}

// ---------- 运行时结构 ----------

type upstream struct {
	name      string
	base      string // 去尾斜杠
	apiKey    string
	authStyle string // api_key | bearer
	client    *http.Client
}

type relayKey struct {
	cfg   KeyCfg
	up    *upstream
	cidrs []*net.IPNet
}

type relay struct {
	cfg  *Config
	keys map[string]*relayKey
	led  *Ledger
	log  *slog.Logger
}

// ---------- 用量与记账 ----------

type usage struct {
	Input         int `json:"input"`
	Output        int `json:"output"`
	CacheRead     int `json:"cache_read"`
	CacheCreation int `json:"cache_creation"`
}

type usageJSON struct {
	InputTokens              int `json:"input_tokens"`          // Anthropic
	OutputTokens             int `json:"output_tokens"`         //
	CacheReadInputTokens     int `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	PromptTokens             int `json:"prompt_tokens"`         // OpenAI格式（DeepSeek等）
	CompletionTokens         int `json:"completion_tokens"`     //
}

func (u *usage) absorb(x *usageJSON) {
	if x == nil {
		return
	}
	// SSE 里的 usage 是累计值，取最大即可保持幂等
	if x.InputTokens > u.Input {
		u.Input = x.InputTokens
	}
	if x.PromptTokens > u.Input {
		u.Input = x.PromptTokens
	}
	if x.OutputTokens > u.Output {
		u.Output = x.OutputTokens
	}
	if x.CompletionTokens > u.Output {
		u.Output = x.CompletionTokens
	}
	if x.CacheReadInputTokens > u.CacheRead {
		u.CacheRead = x.CacheReadInputTokens
	}
	if x.CacheCreationInputTokens > u.CacheCreation {
		u.CacheCreation = x.CacheCreationInputTokens
	}
}

// feedLine 从一行 SSE 里抠 usage（message_start / message_delta 两类事件）
func (u *usage) feedLine(line []byte) {
	t := bytes.TrimSpace(line)
	if !bytes.HasPrefix(t, []byte("data:")) {
		return
	}
	payload := bytes.TrimSpace(t[len("data:"):])
	if len(payload) == 0 || payload[0] != '{' {
		return
	}
	var ev struct {
		Type    string     `json:"type"`
		Usage   *usageJSON `json:"usage"`
		Message *struct {
			Usage *usageJSON `json:"usage"`
		} `json:"message"`
	}
	if json.Unmarshal(payload, &ev) != nil {
		return
	}
	switch ev.Type {
	case "message_start":
		if ev.Message != nil {
			u.absorb(ev.Message.Usage)
		}
	case "message_delta":
		u.absorb(ev.Usage)
	default:
		// OpenAI格式流：最后一个data块携带usage（客户端需带stream_options.include_usage）
		u.absorb(ev.Usage)
	}
}

// feedBody 非流式响应整体解析
func (u *usage) feedBody(body []byte) {
	var v struct {
		Usage *usageJSON `json:"usage"`
	}
	if json.Unmarshal(body, &v) == nil {
		u.absorb(v.Usage)
	}
}

type keyStats struct {
	Customer string
	Reqs     int
	Usd      float64
	In, Out  int
	CR, CC   int
	LastIP   string
	LastTs   string
}

// Ledger：JSONL 明细 + 当日内存汇总（重启/跨日自动从当日文件恢复）
type Ledger struct {
	mu     sync.Mutex
	dir    string
	prices Prices
	day    string
	file   *os.File
	stats  map[string]*keyStats
}

func newLedger(dir string, p Prices) (*Ledger, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	l := &Ledger{dir: dir, prices: p, stats: map[string]*keyStats{}}
	return l, l.ensureDay()
}

func (l *Ledger) ensureDay() error {
	day := time.Now().Format("2006-01-02")
	if l.day == day && l.file != nil {
		return nil
	}
	if l.file != nil {
		l.file.Close()
	}
	l.file = nil
	l.stats = map[string]*keyStats{}
	path := filepath.Join(l.dir, "keyrelay-"+day+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return err
	}
	l.file, l.day = f, day
	// 恢复当日已有账目
	if old, err := os.ReadFile(path); err == nil && len(old) > 0 {
		for _, line := range bytes.Split(old, []byte("\n")) {
			var rec ledgerRec
			if json.Unmarshal(line, &rec) == nil && rec.Key != "" {
				l.apply(&rec)
			}
		}
	}
	return nil
}

type ledgerRec struct {
	TS      string  `json:"ts"`
	Key     string  `json:"key"`
	Customer string `json:"customer"`
	IP      string  `json:"ip"`
	Model   string  `json:"model"`
	Status  int     `json:"status"`
	DurMS   int64   `json:"dur_ms"`
	Usd     float64 `json:"usd"`
	Error   string  `json:"error,omitempty"`
	usage
}

func (l *Ledger) cost(u *usage) float64 {
	p := l.prices
	return (float64(u.Input)*p.Input + float64(u.Output)*p.Output +
		float64(u.CacheRead)*p.CacheRead + float64(u.CacheCreation)*p.CacheCreation) / 1e6
}

func (l *Ledger) apply(rec *ledgerRec) {
	st, ok := l.stats[rec.Key]
	if !ok {
		st = &keyStats{Customer: rec.Customer}
		l.stats[rec.Key] = st
	}
	st.Reqs++
	st.Usd += rec.Usd
	st.In += rec.Input
	st.Out += rec.Output
	st.CR += rec.CacheRead
	st.CC += rec.CacheCreation
	st.LastIP, st.LastTs = rec.IP, rec.TS
}

func (l *Ledger) record(k *relayKey, ip, model string, status int, dur time.Duration, u *usage, streamErr error) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.ensureDay(); err != nil {
		l.statsErr(err)
	}
	rec := ledgerRec{
		TS: time.Now().Format(time.RFC3339), Key: k.cfg.Token, Customer: k.cfg.Customer,
		IP: ip, Model: model, Status: status, DurMS: dur.Milliseconds(), Usd: l.cost(u), usage: *u,
	}
	if streamErr != nil {
		rec.Error = streamErr.Error()
	}
	l.apply(&rec)
	if line, err := json.Marshal(&rec); err == nil {
		l.file.Write(append(line, '\n'))
	}
	return rec.Usd
}

func (l *Ledger) statsErr(err error) { fmt.Fprintf(os.Stderr, "ledger: %v\n", err) }

func (l *Ledger) spendToday(token string) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.ensureDay()
	if st, ok := l.stats[token]; ok {
		return st.Usd
	}
	return 0
}

func (l *Ledger) snapshot() map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.ensureDay()
	out := make(map[string]any, len(l.stats))
	for tok, st := range l.stats {
		masked := tok
		if len(masked) > 12 {
			masked = masked[:12] + "…"
		}
		out[masked] = map[string]any{
			"customer": st.Customer, "reqs": st.Reqs, "usd": st.Usd,
			"input": st.In, "output": st.Out, "cache_read": st.CR, "cache_creation": st.CC,
			"last_ip": st.LastIP, "last_ts": st.LastTs,
		}
	}
	return map[string]any{"day": l.day, "keys": out}
}

// ---------- HTTP ----------

func apiErr(w http.ResponseWriter, status int, etype, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	fmt.Fprintf(w, `{"type":"error","error":{"type":%q,"message":%q}}`, etype, msg)
}

func clientIP(r *http.Request, trustProxy bool) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if trustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			if i := strings.IndexByte(xff, ','); i > 0 {
				return strings.TrimSpace(xff[:i])
			}
			return strings.TrimSpace(xff)
		}
	}
	return host
}

func ipAllowed(ipStr string, cidrs []*net.IPNet) bool {
	if len(cidrs) == 0 {
		return true
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	for _, c := range cidrs {
		if c.Contains(ip) {
			return true
		}
	}
	return false
}

var hopByHopReq = map[string]bool{
	"x-api-key": true, "authorization": true, "host": true, "connection": true,
	"keep-alive": true, "transfer-encoding": true, "upgrade": true,
	"proxy-connection": true, "te": true, "trailer": true,
	"content-length": true, "accept-encoding": true,
}
var hopByHopResp = map[string]bool{
	"connection": true, "keep-alive": true, "transfer-encoding": true,
	"content-length": true, "content-encoding": true, "upgrade": true,
}

func (rly *relay) pump(w http.ResponseWriter, resp *http.Response, u *usage) error {
	fl, canFlush := w.(http.Flusher)
	if strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		br := bufio.NewReaderSize(resp.Body, 64<<10)
		for {
			line, err := br.ReadBytes('\n')
			if len(line) > 0 {
				if _, werr := w.Write(line); werr != nil {
					return werr // 客户端走了：defer 取消上游，token 不再涨
				}
				if canFlush {
					fl.Flush() // ★ 逐块推流，否则 Claude Code 表现为"卡住"
				}
				u.feedLine(line)
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			}
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	u.feedBody(body)
	_, err = w.Write(body)
	return err
}

func (rly *relay) handleRelay(w http.ResponseWriter, req *http.Request) {
	start := time.Now()
	if !strings.HasPrefix(req.URL.Path, "/v1/") {
		apiErr(w, http.StatusNotFound, "not_found_error", "keyrelay relays /v1/* only")
		return
	}
	body, err := io.ReadAll(io.LimitReader(req.Body, 32<<20))
	if err != nil {
		apiErr(w, http.StatusBadRequest, "invalid_request_error", "cannot read request body")
		return
	}
	token := req.Header.Get("X-Api-Key")
	if token == "" {
		if a := req.Header.Get("Authorization"); strings.HasPrefix(a, "Bearer ") {
			token = strings.TrimPrefix(a, "Bearer ")
		}
	}
	k, ok := rly.keys[token]
	if !ok {
		apiErr(w, http.StatusUnauthorized, "authentication_error", "invalid relay key")
		return
	}
	ip := clientIP(req, rly.cfg.TrustProxy)
	if !ipAllowed(ip, k.cidrs) {
		rly.log.Warn("ip denied", "key", k.cfg.Customer, "ip", ip)
		apiErr(w, http.StatusForbidden, "permission_error", "source address not allowed for this key")
		return
	}
	if k.cfg.DailyBudgetUSD > 0 && rly.led.spendToday(k.cfg.Token) >= k.cfg.DailyBudgetUSD {
		apiErr(w, http.StatusTooManyRequests, "rate_limit_error", "daily budget exhausted")
		return
	}
	var meta struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal(body, &meta) // 记账字段，解析失败不拦请求

	target := strings.TrimRight(k.up.base, "/") + req.URL.Path
	if req.URL.RawQuery != "" {
		target += "?" + req.URL.RawQuery
	}
	upReq, err := http.NewRequestWithContext(req.Context(), req.Method, target, bytes.NewReader(body))
	if err != nil {
		apiErr(w, http.StatusInternalServerError, "api_error", "bad upstream url")
		return
	}
	for name, vals := range req.Header {
		if hopByHopReq[strings.ToLower(name)] {
			continue
		}
		for _, v := range vals {
			upReq.Header.Add(name, v)
		}
	}
	upReq.Header.Del("Authorization")
	if k.up.authStyle == "bearer" {
		upReq.Header.Set("Authorization", "Bearer "+k.up.apiKey) // 订阅号 OAuth token
	} else {
		upReq.Header.Set("X-Api-Key", k.up.apiKey) // ★ 全场唯一一次改写
	}
	upReq.ContentLength = int64(len(body))

	resp, err := k.up.client.Do(upReq)
	if err != nil {
		rly.log.Error("upstream", "err", err, "key", k.cfg.Customer)
		apiErr(w, http.StatusBadGateway, "api_error", "upstream unreachable")
		rly.led.record(k, ip, meta.Model, http.StatusBadGateway, time.Since(start), &usage{}, err)
		return
	}
	defer resp.Body.Close()

	h := w.Header()
	for name, vals := range resp.Header {
		if hopByHopResp[strings.ToLower(name)] {
			continue
		}
		for _, v := range vals {
			h.Add(name, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	var u usage
	perr := rly.pump(w, resp, &u)
	usd := rly.led.record(k, ip, meta.Model, resp.StatusCode, time.Since(start), &u, perr)
	rly.log.Info("relay",
		"key", k.cfg.Customer, "ip", ip, "model", meta.Model, "status", resp.StatusCode,
		"ms", time.Since(start).Milliseconds(), "usd", fmt.Sprintf("%.4f", usd),
		"tok", fmt.Sprintf("in=%d out=%d cr=%d cc=%d", u.Input, u.Output, u.CacheRead, u.CacheCreation))
}

func (rly *relay) handleAdmin(w http.ResponseWriter, req *http.Request) {
	if rly.cfg.AdminToken == "" {
		apiErr(w, http.StatusNotFound, "not_found_error", "admin disabled")
		return
	}
	tok := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
	if tok != rly.cfg.AdminToken && req.Header.Get("X-Keyrelay-Admin") != rly.cfg.AdminToken {
		apiErr(w, http.StatusUnauthorized, "authentication_error", "bad admin token")
		return
	}
	raw, _ := json.Marshal(rly.led.snapshot())
	w.Header().Set("Content-Type", "application/json")
	w.Write(raw)
}

// ---------- 装配 ----------

func newUpstreamClient(proxyURL string) (*http.Client, error) {
	tr := &http.Transport{
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: 5 * time.Minute, // 无全局超时：长流式靠客户端 ctx 取消
	}
	if proxyURL != "" {
		u, err := url.Parse(proxyURL) // socks5:// / http://
		if err != nil {
			return nil, fmt.Errorf("bad proxy %q: %w", proxyURL, err)
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{
		// 安全加固：跟随重定向时，钥匙绝不跨界
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return http.ErrUseLastResponse
			}
			if req.URL.Host != via[0].URL.Host {
				req.Header.Del("X-Api-Key")
				req.Header.Del("Authorization")
			}
			return nil
		},
		Transport: tr,
	}, nil
}

func build(rly *relay, cfg *Config) error {
	ups := map[string]*upstream{}
	for _, uc := range cfg.Upstreams {
		key := os.Getenv(uc.APIKeyEnv)
		if key == "" {
			return fmt.Errorf("upstream %q: env %s is empty", uc.Name, uc.APIKeyEnv)
		}
		style := uc.AuthStyle
		if style == "" {
			style = "api_key"
		}
		if style != "api_key" && style != "bearer" {
			return fmt.Errorf("upstream %q: auth_style must be api_key|bearer, got %q", uc.Name, style)
		}
		cli, err := newUpstreamClient(uc.Proxy)
		if err != nil {
			return fmt.Errorf("upstream %q: %w", uc.Name, err)
		}
		ups[uc.Name] = &upstream{name: uc.Name, base: strings.TrimRight(uc.BaseURL, "/"), apiKey: key, authStyle: style, client: cli}
	}
	for _, kc := range cfg.Keys {
		up, ok := ups[kc.Upstream]
		if !ok {
			return fmt.Errorf("key %q: unknown upstream %q", kc.Customer, kc.Upstream)
		}
		if strings.Contains(kc.Token, "CHANGE_ME") {
			return fmt.Errorf("key %q: token still CHANGE_ME", kc.Customer)
		}
		rk := &relayKey{cfg: kc, up: up}
		for _, c := range kc.AllowCIDRs {
			_, n, err := net.ParseCIDR(c)
			if err != nil {
				return fmt.Errorf("key %q: bad cidr %q: %w", kc.Customer, c, err)
			}
			rk.cidrs = append(rk.cidrs, n)
		}
		rly.keys[kc.Token] = rk
	}
	return nil
}

func main() {
	cfgPath := flag.String("config", "keyrelay.json", "path to config file")
	showVer := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVer {
		fmt.Println("keyrelay", version)
		return
	}

	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "keyrelay:", err)
		os.Exit(1)
	}
	led, err := newLedger(cfg.LedgerDir, cfg.Prices)
	if err != nil {
		fmt.Fprintln(os.Stderr, "keyrelay:", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	rly := &relay{cfg: cfg, keys: map[string]*relayKey{}, led: led, log: logger}
	if err := build(rly, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "keyrelay:", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/", rly.handleRelay)
	mux.HandleFunc("/admin/usage", rly.handleAdmin)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"ok":true,"version":"` + version + `"}`))
	})
	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// 不设 ReadTimeout/WriteTimeout：流式响应可能持续数分钟
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		logger.Info("keyrelay listening", "addr", cfg.Addr, "keys", len(rly.keys), "tls", cfg.TLS.CertFile != "")
		var err error
		if cfg.TLS.CertFile != "" {
			err = srv.ListenAndServeTLS(cfg.TLS.CertFile, cfg.TLS.KeyFile)
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("serve", "err", err)
			os.Exit(1)
		}
	}()
	<-ctx.Done()
	logger.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(sctx)
}
