# keyrelay

[![Go Version](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go)](https://go.dev) [![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE) [![Deps](https://img.shields.io/badge/dependencies-none-blue)](#特性v01)

Self-hosted API key relay：一客户 = 一条原厂 key + 一把 virtual key，原厂 key 永不离开本服务器。
单二进制、零第三方依赖（Go stdlib only）、MIT。

```
客户的 Claude Code ──sk-relay-xxx──> keyrelay ──原厂key──> api.anthropic.com
                                       │ 查映射表（假KEY只认对应真KEY）
                                       │ 来源IP白名单（allow_cidrs）
                                       │ 当日预算（daily_budget_usd，超了429）
                                       │ 每条请求一行 JSONL 账本
```

## 特性（v0.1）

- **1:1 静态映射**：`keys[]` 假KEY → `upstreams[]` 真KEY（真KEY只存在于环境变量）
- **/v1/\* 全透传**：messages / count_tokens / models 及未来新增路径，协议零改写
- **SSE 流式逐块推**（bufio + 每行 Flush），客户端断连 → ctx 取消上游（不替客户白烧 token）
- **头透传纪律**：`anthropic-beta`、`anthropic-version` 等原样转发，仅改写 `X-Api-Key`
- **计量**：从 `message_start`/`message_delta`/非流式 body 抠 4 类 token（input/output/cache_read/cache_creation），按单价表折算美元
- **预算与白名单**：每 key 独立日预算、CIDR 来源锁
- **账本**：`ledger/keyrelay-YYYY-MM-DD.jsonl` 明细；重启/跨日自动恢复当日汇总
- **后台查询**：`GET /admin/usage`（Bearer admin_token）→ 每 key 今日 reqs/usd/tokens/last_ip
- 错误体格式对齐 Anthropic（`{"type":"error",...}`），客户端无感知

## 快速开始

```bash
# 1. 编译（go ≥1.23）
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o keyrelay .

# 2. 配置：复制样例，改三处——token 换成随机串、env 变量名对上、预算按客户定
cp keyrelay.json.example keyrelay.json

# 3. 真钥匙进环境变量（永不进文件/git）
export KR_ALICE_REAL_KEY='sk-ant-api03-...'

# 4. 跑
./keyrelay -config keyrelay.json

# 5. 冒烟
curl -s localhost:8443/healthz
curl -s localhost:8443/v1/messages -H "x-api-key: sk-relay-alice-CHANGE_ME" \
  -H "content-type: application/json" \
  -d '{"model":"claude-sonnet-4","max_tokens":32,"messages":[{"role":"user","content":"say hi"}]}'
# 期望：流式或整块回复，且 stdout 多一行 relay 日志、ledger/*.jsonl 多一条账
```

客户侧（两行，写进《客户使用手册》）：

```bash
export ANTHROPIC_BASE_URL=https://<你的网关域名>   # tailnet 直连则 http://100.64.0.x:8443
export ANTHROPIC_API_KEY=sk-relay-<客户>-<随机串>
claude
```

## 部署（岗亭，照 headscale 同款姿势）

```bash
sudo docker build --platform linux/amd64 -t dwcgames/keyrelay:0.1.0 .
mkdir -p /home/afd/keyrelay/ledger && cd /home/afd/keyrelay
# 放 docker-compose.yml + keyrelay.json + .env（KR_*_REAL_KEY=...）
sudo docker compose up -d
# TLS：shaizi-nginx 加 server 块（deploy/nginx-keyrelay.conf），certbot 同域套路
```

**监听铁律**：只绑 `127.0.0.1`（交给 nginx）或 tailnet `100.64.0.x`。公网 8443 一个口子都不开——
admin 面再小也别赌。官方网关文档同样点名 CGNAT 100.64/10 属可信私有段。

## 配置速查

| 字段 | 说明 |
|---|---|
| `addr` | 监听地址；生产用 `127.0.0.1:8443` 或 `100.64.0.1:8443` |
| `trust_proxy` | 仅当置于自家 nginx 之后设 true（采信 XFF 首段） |
| `admin_token` | 查询后台用；留空 = /admin/usage 直接 404 |
| `prices_usd_per_mtok` | 四类 token 单价（表里是 Sonnet 示例价，换模型改这里） |
| `upstreams[].api_key_env` | 真KEY/token 的环境变量名——配置文件里永远不出现真值 |
| `upstreams[].auth_style` | `api_key`（默认，Console 充值 key）/ `bearer`（订阅号 `claude setup-token` 长效 token） |
| `upstreams[].proxy` | 出口绑定（换脸插座）：`socks5://…` / `http://…`，订阅 token 必填——指向该账号住宅线的隧道；空=网关自己出 |
| `keys[].allow_cidrs` | 该假KEY允许的**来源**网段（客户租机的 tailnet IP） |
| `keys[].daily_budget_usd` | 日预算，跨日自动归零；0=不限 |

## 设计边界（刻意不做的）

- ❌ 多KEY轮询/负载均衡/失败降级 —— 1:1 场景不需要，每多一器官多一片攻击面（参考 LiteLLM 2026 三起 CVE 全在附加功能上）
- ❌ 跨协议翻译（OpenAI ⇄ Anthropic）—— 深坑，需要时直接换 LiteLLM
- ❌ MCP/护栏/SSO —— 不建；配置 schema 已对齐 LiteLLM virtual_keys 方言，迁移无成本

## 路线图

```
v0.1 ✅ 透传+鉴权+白名单+预算+JSONL账本+admin查询
v0.2      按天/按客户聚合CLI（keyrelay stats）、prometheus /metrics、syslog
v0.3      多协议插座（protocol 字段 + openai /v1/chat/completions 透传）
v1.0      跑通 ≥3 个真实客户 + 一轮全链路演练后转正
```

## 项目结构

```
keyrelay/
├── main.go                    全部核心（鉴权/换钥/SSE透传/记账/预算/admin）
├── go.mod                     零依赖
├── keyrelay.json.example      配置样例
├── Dockerfile                 多阶段构建（静态二进制 + alpine + CA）
├── docker-compose.yml         岗亭部署（只绑 127.0.0.1 / tailnet）
├── deploy/nginx-keyrelay.conf shaizi-nginx TLS 反代段（SSE 保命三行）
└── README.md / LICENSE
```

## 订阅号（token）模式部署要点

```
1. token 生产：老板的 Pro/Max 账号 → 在该客户的澳洲租机(经由tailnet)上
   claude login && claude setup-token → 长效token拷回岗亭 .env → 清租机登录态
   （登录与生成都发生在住宅线上，账号画像与出口天然一致）
2. 出口绑定：岗亭到每台 mini 拉一条动态 socks 隧道（systemd 常驻）：
   ssh -N -D 127.0.0.1:11080 admin@100.64.x.x   # 每mini一口，AKA免装软件
   keyrelay 里该账号的 upstream 指 proxy=socks5://127.0.0.1:11080
3. 铁律：一账号=一客户=一条住宅线，绝不混用；token 约一年期，到期重跑 setup-token
4. 限速即护身：daily_budget_usd + 监控 429 —— 订阅号被风控的头号诱因是 24/7 机器节奏
```

## 已知取舍

- 请求体先读满再转发（≤32MB），为记账拿 `model` 字段——多一跳内存拷贝，这个量级无所谓
- 预算恢复粒度=当日文件，删账本文件=重置当日花费（账本即状态，别乱 rm）
- 未做上游健康检查（1:1 无池可检）
