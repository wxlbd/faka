# FateAI ↔ Dujiao-Next 上游桥接服务

这是一个用 Go 编写的**零侵入上游协议桥接服务**，对外完整实现 [Dujiao-Next](https://github.com/dujiao-next/dujiao-next) 原生站点对接 OpenAPI（`/api/v1/upstream/*` + HMAC-SHA256 签名 + 异步回调），对内对接 FateAI Reseller API v1.1（`https://fate86.com/api/v1`）。

无需修改 Dujiao-Next 官方源码，只需在 Dujiao-Next 后台「**对接管理 → 连接管理**」添加本服务，即可实现**买家在你的发卡站下单付款后，自动向 FateAI 采购发卡 / 成品号直发 / 提交 Claude KYC 自动核销并回传结果**。

---

## 核心特性

1. **完整兼容 Dujiao-Next 上游 OpenAPI 协议**
   - `POST /api/v1/upstream/ping`：实时拉取 FateAI 钱包余额（整数分自动换算元）、定价等级与连通状态。
   - `GET /api/v1/upstream/categories` / `GET /api/v1/upstream/products` / `GET /api/v1/upstream/products/:id`：自动将 FateAI 商品映射为稳定 ID 的 Dujiao-Next 商品与 SKU，支持库存/价格同步与下架感知。
   - `POST /api/v1/upstream/orders`：买家付款后触发，带 `downstream_order_no` 幂等保护，采购前拉取 FateAI 现价并支持 `409 price_changed` 策略保护。
   - `GET /api/v1/upstream/orders/:id` & 主动签名回调 `POST /api/v1/upstream/callback`（指数退避重试）。
   - `POST /api/v1/upstream/orders/:id/cancel`：已向 FateAI 扣款成单的订单返回 `409 cancel_not_allowed`，防止本地误退款导致资金损失。

2. **同时支持三种售卖/交付形态**
   - **成品号（`account_voucher`）**：付款后自动采购并即时交付邮箱/密码/地区/使用说明。
   - **KYC 卡密直发（`kyc_card` + `direct`）**：付款后即时发放卡密，并在交付内容中附带自助核销链接。
   - **KYC 自动核销（`kyc_card` + `auto_redeem`）**：自动向 Dujiao-Next 下发符合 `manual_form_schema` 规范的下单表单：
     - **美区卡密（`PER-`/`POR-`）**：要求买家填写 `account`（Claude 账号）与 `link`（验证长链接）。
     - **韩区卡密（`KRP-`/`KRO-`）**：`account` 选填，`link` 填 KCB 认证链接，并提供 FateAI 支持的 **23 个出口 IP 地区（`country`）** 下拉选择。
     - 付款后自动买卡密 → 调用 `POST /redeem/submit` → 后台按 `GET /redeem?updatedSince=` 增量轮询（带 `(cardCode, updatedAt)` 去重、满页游标自动升至 `limit=200` 与单卡回退）→ 核销完成后自动签名回调 Dujiao-Next 交付。

3. **嵌入式买家自助核销与失败重试门户（`/redeem`）**
   - 买家凭交付链接中的专属 Token（`/redeem?token=...`）或「发卡站订单号 + 卡密」访问。
   - 纯发卡密买家可自助提交核销并查看实时进度；自动核销失败且 `retryable=true` 时，买家可免费更换新验证链接、生成新幂等键重新提交。

4. **严格遵循 FateAI 安全与防封规范**
   - 仅从服务端环境变量 `FATEAI_API_KEY` 读取密钥，禁止发送 `Origin` 请求头。
   - 按 `GET /account` 返回的 `api.rateLimitPerMin` 动态令牌桶限流；遇到 `429` 按 `Retry-After` 全局退避。
   - 识别 Cloudflare HTML 挑战/拦截页后**立即停止重试**并记录时间与 `CF-Ray`。
   - 结构化日志与管理员接口严格脱敏，**绝不输出 API Key、卡密明文、成品号密码或验证长链接**，验证长链接提交成功后即刻从数据库清除。

---

## 快速部署

### 1. 准备环境变量

```bash
cp .env.example .env
```

编辑 `.env`，至少填写以下必填项：

```env
FATEAI_API_KEY=你的_FateAI_API_Key
BRIDGE_API_KEY=自定义给Dujiao-Next用的Key（如 dj_fateai_key_001）
BRIDGE_API_SECRET=自定义32位以上随机Secret
PUBLIC_BASE_URL=https://kyc.你的域名.com   # 可选，用于生成买家自助核销/重试入口链接
ADMIN_TOKEN=自定义管理员Token             # 可选，用于访问 /api/admin/* 运维接口
```

### 2. Docker Compose 启动（推荐）

```bash
docker compose up -d --build
```

验证服务健康状态：

```bash
curl -s http://127.0.0.1:8090/healthz
```

### 3. 二进制直接运行（Go 1.26+）

```bash
CGO_ENABLED=0 go build -o bin/fateai-bridge ./cmd/server
export FATEAI_API_KEY="fk_live_..."
export BRIDGE_API_KEY="dj_fateai_key_001"
export BRIDGE_API_SECRET="your_strong_secret"
./bin/fateai-bridge
```

---

## 在 Dujiao-Next 后台对接步骤

1. **新增站点连接**
   进入 Dujiao-Next 管理后台：`对接管理 → 连接管理 → 新增`：
   - **连接名称**：`FateAI 上游`
   - **站点地址**：填写本桥接服务根地址（如 `http://fateai-dujiao-bridge:8090` 或 `https://kyc.yourdomain.com`，**不要**带 `/api/v1/upstream` 后缀，Dujiao-Next 会自动拼接）
   - **协议类型**：`dujiao-next`（默认值）
   - **API Key**：与 `.env` 中 `BRIDGE_API_KEY` 一致
   - **API Secret**：与 `.env` 中 `BRIDGE_API_SECRET` 一致
   - **回调地址**：填你的 Dujiao-Next 站点回调地址，例如 `https://你的发卡站域名/api/v1/upstream/callback`（若在同一 Docker 网络内，也可填内网地址如 `http://dujiao-next:8080/api/v1/upstream/callback`，确保 `BRIDGE_ALLOW_PRIVATE_CALLBACK=true`）
   - 点击 **测试连接**：应能看到连通成功及你的 FateAI 钱包余额（元）。

2. **拉取并导入商品**
   进入 `对接管理 → 商品映射`：
   - 选择刚才创建的连接，点击「同步/导入商品」。
   - 你会看到三个上游分类：
     - `FateAI 成品号`（自动直发）
     - `FateAI KYC 卡密（直发）`（自动直发卡密 + 自助核销链接）
     - `FateAI KYC 自动核销（代提交）`（自动携带下单表单 `account` / `link` / 韩区 `country`）
   - 按需导入商品并设置你的加价比例与本地售价，上架即可。
   - **建议**：将 Dujiao-Next 连接配置中的「自动同步价格」保持合理策略，并在本桥接服务中保持 `ORDER_PRICE_CHANGE_POLICY=confirm_if_not_higher`（上游降价自动放行，上游涨价拦截防亏损）。

3. **买家下单全链路**
   - 买家在你的 Dujiao-Next 站点选择商品（若是自动核销商品则填写账号、验证长链接，韩区可选出口地区）并完成支付。
   - Dujiao-Next 异步向本桥接服务发送 `POST /api/v1/upstream/orders`。
   - 桥接服务先拉取 FateAI 现价 → 幂等调用 FateAI `POST /orders` 扣款采购：
     - **成品号 / 卡密直发**：立即签名回调 Dujiao-Next 交付内容。
     - **KYC 自动核销**：自动调用 FateAI `POST /redeem/submit` → 后台增量轮询 `GET /redeem?updatedSince=` → 核销出结果后签名回调 Dujiao-Next 交付，若失败且可重试则在交付内容中附带卡密与免费自助重试链接。

---

## 管理员运维接口（需配置 `ADMIN_TOKEN`）

所有接口需携带请求头：`Authorization: Bearer <ADMIN_TOKEN>`（响应中的卡密与密码默认脱敏）。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/admin/status` | 查询 FateAI 账户余额、限流额度、服务状态、轮询游标与活跃核销数 |
| `GET` | `/api/admin/products` | 查看已映射的 Dujiao-Next 商品/SKU ID 与 FateAI 商品对应关系 |
| `POST` | `/api/admin/catalog/sync` | 强制从 FateAI 刷新商品目录 |
| `GET` | `/api/admin/orders?status=&limit=50&offset=0` | 分页查看桥接订单列表与回调状态 |
| `GET` | `/api/admin/orders/{id}` | 查看单个订单明细（卡密/密码已脱敏）及买家门户链接 |
| `POST` | `/api/admin/orders/{id}/callback` | 手动重发 Dujiao-Next 签名回调 |
| `POST` | `/api/admin/items/{id}/redeem` | 管理员为指定卡密提交/重试核销（Body: `{"account":"","link":"","country":""}`） |
| `POST` | `/api/admin/items/{id}/refresh` | 强制立即向 FateAI 刷新单卡核销状态 |

---

## 开发与测试

```bash
go test -race -v ./...
```
