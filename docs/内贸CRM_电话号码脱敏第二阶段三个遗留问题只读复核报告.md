# 内贸CRM 电话号码脱敏第二阶段三个遗留问题只读复核报告

- **复核日期**：2026-12-18
- **工作区路径**：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`
- **Git 分支 / HEAD**：`master` / `66ea3181b6d6f0eb210b35a2002524e4c59e3c71`
- **任务性质**：严格只读静态审计与源码复核（未修改任何业务代码、测试脚本、报告、数据库或 Redis；未执行写入/测试脚本/Git 写操作）
- **敏感信息声明**：本报告不含任何真实客户手机号、数据库密码、Redis 密码或 Session Token；文中示例号码均采用测试脚本虚构号码 `13812345689` / `138****5689`。

---

## 1. 执行摘要及最终结论

本次对第二阶段补充修复后的三个遗留问题进行了逐行源码追踪、全项目只读检索及测试覆盖审计，最终结论如下：

| 专项问题 | 核心复核结论 | 新发现风险等级 | 是否构成真实越权/数据污染 |
|---|---|---|---|
| **问题一**：`HistoryOrder::add()` POST 来源订单权限校验条件绕过 | **存在条件跳过**：当 `from_order_id > 0`（或 `order_id > 0`）且提交非空、不含 `*` 的 `client_phone` 时，`HistoryOrder.php:134` 条件为假，**跳过 `loadOrderOwnerRow()`、`canAccessSourceOrder()` 及 `$usedProtectedFromOrder` 校验**。但因该分支**不读取来源订单任何字段**，且 `crm_client_history_order` **无 `from_order_id`/`order_id` 列**，**当前不构成受保护号码泄露或非法关联写库**；同时存在 `from_order_id` 与存在性检查顺序差异及防御深度不足。 | **P2**（不构成 P0/P1） | **否**（无读号泄露、无持久化非法关联） |
| **问题二**：`HistoryOrder::add()` GET/POST 参数及前端入口一致性 | **代码参数形式不一致，但未证实业务故障**：GET 仅读 `order_id`（`HistoryOrder.php:204`），POST 优先读 `from_order_id`、缺省回退 `order_id`（`HistoryOrder.php:129-132`），且同时传入不同值时不报错。全项目真实前端入口共 **3 处**（`history_order/index.html` 无参、`order/add.html` 传 `?order_id=`、`order/edit.html` 传 `?order_id=`），目前均经隐藏域 `from_order_id` 闭环正常。但**报告 3 关于 GET 读 `from_order_id` 并“直接拒绝”的陈述以及 `B02` 验收用例与源码不符**。 | **P2**（另发现 1 处停用负责人前端下拉边界 P2） | **否**（现有 3 入口闭环正常） |
| **问题三**：原 62 项测试 `C01-conflict-owner` 失败与 900s TTL 合理性 | **确认为旧断言失效，非代码缺陷**：`runtime/phone_privacy_phase2_test.php:233` 硬编码旧上限 `$ttl <= 360`，而当前 `PhonePrivacyService::CONFLICT_OWNER_TTL = 900`（`PhonePrivacyService.php:25`）且采用原子 `SET NX EX 900`（第 772 行）。在 `conflict_worker.php` 状态门禁约束下，`900s` 在理论上严格覆盖单次 `pending(<=300) + processing(<=300) + done/result(300)` 生命周期；但 `A32`/`A33` 仅测了 `owner` 键自身，**尚未在真实 Worker 环境下实测跨阶段 TTL 演进**。 | **P2**（测试脚本与边界覆盖缺口） | **否**（业务代码无缺陷） |

**总体风险统计（本次新发现）**：**P0 = 0 项，P1 = 0 项，P2 = 5 项**（此前报告 3 已列明的 2 项既有 P1——56 项真实登录态 BLOCKED 验收未执行、第二阶段实施前全表无截断哈希缺失——仍然有效，继续作为正式上线前置阻塞项）。

**行动建议**：建议先进行一次极小范围的最小修复（仅调整 `HistoryOrder.php` 约 15–25 行、可选调整 `history_order/add.html` 停用负责人展示、并新增独立新版回归测试脚本，不改原 62 项脚本与其余 19 个业务文件），随后统一开展真实账号本地人工验收；如优先安排验收，当前工作区本身亦已具备本地真实账号人工验收条件（无新 P0/P1 阻断）。

---

## 2. 项目路径、Git 状态和只读纪律

### 2.1 工作区与项目身份核实

| 核查项 | 实际结果 | 证据来源 |
|---|---|---|
| 工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | `git rev-parse --show-toplevel` |
| Git 分支 | `master` | `git branch --show-current` |
| Git HEAD | `66ea3181b6d6f0eb210b35a2002524e4c59e3c71` | `git rev-parse HEAD` |
| 是否豫工机械内贸版 CRM | **是**（非外贸版） | `config/database.php:19` 库名 `crmneimao`；`config/cache.php:45` 前缀 `crm_in_`；`application/admin/model/Liberum.php:13` 注释“列表展示字段按内贸版补齐” |

### 2.2 本次复核前既有未提交工作区状态（均源自原第二阶段实施与补充审计，未做任何改动）

- 1 个未跟踪新增业务文件：`application/admin/service/PhonePrivacyService.php`
- 19 个已修改业务文件：`Client.php`、`Clues.php`、`Common.php`、`DataStatistics.php`、`HistoryOrder.php`、`Index.php`、`Liberum.php`、`Operator.php`、`Order.php`、`Ship.php`、`CheckOrderService.php`、`ClientFollowService.php`、`ShippingApplyService.php`、`client/edit.html`、`history_order/add.html`、`history_order/edit.html`、`order/add.html`、`order/edit.html`、`ship/create_ship.html`
- 3 份原有未跟踪 Markdown 报告
- `runtime/`（被 `.gitignore` 忽略）中原有 9 个 `phone_privacy*` 测试/基准文件均原样保留

### 2.3 只读纪律执行情况

本次严格遵守全部 16 条限制：未修改任何业务代码、测试脚本、结果 JSON、配置或原报告；未执行任何数据库或 Redis 写入；未发起 HTTP 请求或运行测试脚本；未执行任何 Git 写操作；未启停服务；仅新增本复核报告 1 个文件。

---

## 3. 已阅读的报告与源码清单

### 3.1 原有 3 份报告（均已完整读取）

1. `内贸CRM_客户及订单电话号码脱敏与查看权限专项分析报告.md`
2. `内贸CRM_客户及订单电话号码脱敏与查看权限实施报告.md`
3. `内贸CRM_客户及订单电话号码脱敏第二阶段补充安全审计与修复报告.md`

### 3.2 关键源码与测试文件（已只读核查）

- `application/admin/controller/HistoryOrder.php`（全文 1010 行）
- `application/admin/model/HistoryOrder.php`（全文 38 行）
- `application/admin/service/HistoryOrderService.php`（全文 42 行）
- `application/admin/service/PhonePrivacyService.php`（全文 1222 行）
- `application/admin/service/OrderService.php`（`canManageAllOrders()` 第 20–40 行）
- `application/admin/controller/Client.php`（`conflict()` 与 `getConflictResult()` 第 7782–8003 行）
- `application/admin/controller/Order.php`（`checkHistoryOrderMissing()` 第 2190–2234 行、`del()` 第 3690–3735 行）
- `application/admin/view/history_order/add.html`（全文 382 行）
- `application/admin/view/history_order/edit.html`（全文 384 行）
- `application/admin/view/history_order/detail.html`（全文 150 行）
- `application/admin/view/history_order/index.html`（第 235–302 行）
- `application/admin/view/order/add.html`（第 320–400、1024、3745–3784 行）
- `application/admin/view/order/edit.html`（第 330–410、1084、3935–3974 行）
- `application/admin/view/client/conflict.html`（全文 491 行）
- `conflict_worker.php`（全文 836 行）
- `runtime/phone_privacy_phase2_test.php`（全文 344 行）及 `runtime/phone_privacy_phase2_test_result.json`
- `runtime/phone_privacy_phase2_audit_test.php`（全文 602 行）及 `runtime/phone_privacy_phase2_audit_test_result.json`
- `config/database.php`、`config/cache.php`、`application/admin/model/Liberum.php`

### 3.3 已发现的“报告 3 陈述与当前源码冲突点”

| 序号 | 报告 3 原文位置与陈述 | 实际源码证据（以源码为准） | 影响说明 |
|---|---|---|---|
| 1 | 报告 3 第 154、161 行：声称 `HistoryOrder::add()` GET 与 POST 均接收 `from_order_id`/`order_id` 且“无权访问时 GET 与 POST 均直接拒绝” | `HistoryOrder.php:204` GET **只读取 `order_id/d`**（不读 `from_order_id`）；且第 218–220 行无权或不存在时**并非直接拒绝，而是静默置 `$fromOrderId = 0`** 渲染空白新增页。 | 会误导对 GET 行为的判断 |
| 2 | 报告 3 第 398 行 `B02`：要求人工构造 `HistoryOrder/add?from_order_id=<他人订单ID>` 验证 GET 拦截 | 因 GET 忽略 `from_order_id`，按原 `B02` URL 访问 GET 根本不会进入来源订单查询分支。 | 会导致人工验收 `B02` 漏测真实 `?order_id=` 路径 |

---

## 4. 问题一：`HistoryOrder::add()` POST 来源订单权限边界

### 4.1 关键逻辑逐行核对

1. **参数读取位置**：
   - `HistoryOrder.php:112-123`：`Request::only([...], 'post')` 仅提取 10 个业务字段（**不含 `from_order_id` 与 `order_id`**）。
   - `HistoryOrder.php:129-132`：
     ```php
     $fromOrderId = (int)Request::param('from_order_id/d', 0);
     if ($fromOrderId <= 0) {
         $fromOrderId = (int)Request::param('order_id/d', 0);
     }
     ```
2. **分支触发条件**（`HistoryOrder.php:134`）：
   ```php
   if ($fromOrderId > 0 && (PhonePrivacyService::containsMaskedPhone($data['client_phone']) || $data['client_phone'] === ''))
   ```
   - `containsMaskedPhone()`（`PhonePrivacyService.php:212-227`）仅判断非空字符串中是否包含 `*`。
   - **`client_phone` 为空或含 `*`** 且 `$fromOrderId > 0` → 进入第 135–146 行：查 `loadOrderOwnerRow($fromOrderId)` → 判不存在/空联系（第 136 行）→ 调 `canAccessSourceOrder()`（第 139 行）→ 用 `$fromOrder['contact']` 覆盖 `$data['client_phone']`（第 142 行）→ 若 `!canViewFullOrderPhone($fromOrder)` 则置 `$usedProtectedFromOrder = $fromOrder`（第 143–144 行）。
   - **`client_phone` 为纯 11 位数字（不含 `*`）** 且 `$fromOrderId > 0` → **跳过整个 `if` 块**！不调用 `loadOrderOwnerRow()`，不调用 `canAccessSourceOrder()`，`$usedProtectedFromOrder` 保持 `null`。
   - **`client_phone` 为异常非空值且不含 `*`**（如 `abc`、`12345`、`138-1234-5689`）→ 跳过第 134 行，随后被第 147 行 `validateHistoryOrderClientPhone()`（第 778 行 `/^\d{11}$/`）拒绝返回 `code=-200`。
3. **是否写入来源订单 ID / 读取或污染数据？**
   - **不写入来源订单 ID**：`crm_client_history_order` 表模型 `application/admin/model/HistoryOrder.php:16-37`（`$field` 白名单共 20 列，且 `config/database.php:47` `fields_strict = true`）及 `Request::only()`（`HistoryOrder.php:112-123`）均**没有 `from_order_id` 或 `order_id` 列**。
   - **不读取来源订单信息**：跳过第 134 行时，`loadOrderOwnerRow()` 未执行，不会读取、复制或重绑来源订单的 `contact` 或 `pr_user_id`。
   - **后续客户归属门禁**：第 147 行始终调用 `validateHistoryOrderClientPhone($data['client_phone'])`（第 775–848 行），校验该 11 位手机号对应 `crm_contacts` / `crm_leads` 存在，且非超管时必须为该客户的负责人（`pr_user === session('username')`）或协同人（`joint_person` 含当前 `aid`），否则拒绝（第 845 行）。
   - **无其他等效鉴权**：除第 139 行 `canAccessSourceOrder()` 外，POST 内不存在对 `from_order_id`/`order_id` 的其他来源订单校验。
4. **来源订单异常状态处理**：
   - 正式订单删除采用硬删除（`Order.php:3730-3732`），已删除订单与不存在订单均使 `loadOrderOwnerRow()` 返回 `null`。
   - 在进入第 134 行分支时：订单不存在或 `contact` 为空→第 137 行拒绝；不可访问→第 140 行拒绝；受保护来源订单 `pr_user_id <= 0`→第 163 行拒绝；受保护来源订单 `pr_user_id` 在 `admin` 表不存在→第 170 行拒绝（若该负责人仅被停用 `is_open = 0`，第 168 行传 `$requireOpen = false` 允许继续绑定至该原负责人，防止被操作人夺权）。
   - **次要发现（错误提示顺序差异）**：第 136 行先校验 `empty($fromOrder) || contact === ''`，第 139 行才校验 `canAccessSourceOrder()`，无权限用户传入不同 `order_id` + 空手机号时可通过错误文案差异（`来源订单不存在或无有效联系方式` vs `无权限关联该来源订单`）探测订单是否存在及是否有联系方式（P2 信息探测细节，不泄露号码）。
5. **是否应对所有 `$fromOrderId > 0` 统一校验？是否存在合法例外？**
   - **应当统一校验来源订单存在性与 `canAccessSourceOrder()`**。
   - **需注意的唯一合法例外**：当用户对来源订单**拥有完整号码权限**（如本人从 `order/add.html` 未同步完 `contact` 的草稿打开补录弹窗，`from_order_id = draft_id`，`canEditPhone = 1`），且用户手工提交了完整 11 位手机号时，来源订单的 `contact` 可能暂为空。因此统一校验时应：
     1. 对所有 `$fromOrderId > 0` **无条件**执行 `loadOrderOwnerRow()` 与 `canAccessSourceOrder()`；
     2. 仅当需要从来源订单还原号码（`client_phone` 为空或含 `*`）时，才要求 `$fromOrder['contact'] !== ''`；
     3. 当 `!canViewFullOrderPhone($fromOrder)` 时，即便请求提交了完整手机号，也不得放行绕过来源订单保护（应直接拒绝篡改或强制绑定来源订单原负责人）。

### 4.2 八组输入组合（A–H）静态路径分析矩阵

| 组合 | 输入场景 | 实际入口与命中条件 | 是否调用 `canAccessSourceOrder()` | 是否可能读取受保护号码 | 是否可能写入非法关联或改变归属 | 代码依据（文件/方法/行号） | 安全结论 |
|---|---|---|---|---|---|---|---|
| **A** | 不带来源订单 ID + 新输入完整手机号 | `from_order_id=0, order_id=0`；第 134 行不成立，直接走第 147 行 `validateHistoryOrderClientPhone()` 与第 174–183 行普通新增 | 否（无来源订单） | 否 | 否（无来源订单列；负责人经 `resolveValidResponsibleAdmin(..., true)` 核验） | `HistoryOrder.php::add()` 129–134, 147–154, 174–183, 775–848 | **PASS** |
| **B** | 带本人来源订单 ID + 空手机号 | `$fromOrderId > 0` 且 `$data['client_phone'] === ''` → 命中第 134 行；`canAccessSourceOrder()` 通过；`canViewFullOrderPhone()` 为真（`$usedProtectedFromOrder = null`） | **是**（第 139 行） | 否（本人有权查看本人订单号码） | 否（后续仍过第 147 行客户归属校验；若订单负责人≠客户负责人且非协同人则被第 845 行拒绝） | `HistoryOrder.php::add()` 129–147, 893–904；`PhonePrivacyService.php::canViewFullOrderPhone()` 163–180 | **PASS** |
| **C** | 带他人无权访问来源订单 ID + 空手机号 | `$fromOrderId > 0` 且 `$data['client_phone'] === ''` → 命中第 134 行；订单存在且有号时在第 139 行被拦截返回 `code=-200` | **是**（第 139 行） | 否（第 140 行提前返回，未执行第 142 行读号） | 否（未写库；仅存在第 136 vs 139 行顺序导致的轻微存在性文案差异） | `HistoryOrder.php::add()` 134–141, 881–926 | **PASS**（附 P2 顺序细节） |
| **D** | 带他人无权访问来源订单 ID + 完整手机号 | `$fromOrderId > 0`，但 `client_phone` 非空且不含 `*` → **第 134 行条件为假，跳过校验**；落入第 147 行客户校验（他人客户被第 845 行拒；若填自己客户号码则保存成功） | **否（被跳过）** | 否（未调用 `loadOrderOwnerRow()`） | **无持久化关联**（表无 `from_order_id` 列）；但服务端静默忽略了非法 `from_order_id` | `HistoryOrder.php::add()` 129–134, 147–154, 775–848；`model/HistoryOrder.php` 16–37 | **RISK**（P2 条件跳过校验，非泄露/非污染） |
| **E** | 带有权访问但无全号权限来源订单 ID + 星号手机号 | `$fromOrderId > 0` 且 `containsMaskedPhone()` 为真 → 命中第 134 行；第 139 行通过；第 142 行内部还原真号；第 143–144 行置 `$usedProtectedFromOrder = $fromOrder`；第 165–166 行阻断改 `pr_user_id`；第 172–173 行强制锁定原订单负责人 | **是**（第 139 行） | 否（仅 PHP 内部写库，不回显；新记录 `pr_user_id` 仍属原负责人，后续列表/详情/编辑继续脱敏） | 否（篡改 `pr_user_id` 在第 165–166 行被拒；`edit()` 亦禁止非负责人改归属） | `HistoryOrder.php::add()` 134–146, 159–173；`HistoryOrder.php::edit()` 282–299；`PhonePrivacyService.php` 182–205 | **PASS** |
| **F** | 带有权访问但无全号权限来源订单 ID + 自填完整手机号 | `$fromOrderId > 0`，`client_phone` 非空且无 `*` → **第 134 行跳过**，`$usedProtectedFromOrder` 为 `null`，落入第 174–183 行 `else` 分支；若操作人是该客户 `joint_person` 且已外部掌握该 11 位号，可设置 `pr_user_id = 自己` 保存 | **否（被跳过）** | 否（未从来源订单读取号码，操作人必须自行提供完整 11 位号码） | 不写来源订单关联，但**跳过了受保护来源订单的负责人锁定分支**（注：同一协同人传 `from_order_id=0` 亦可达成相同效果，属普通新增既有口径，但携带受保护 `from_order_id` 时绕过了保护语义） | `HistoryOrder.php::add()` 129–134, 147, 174–183, 819–840 | **RISK**（P2 条件绕过保护分支） |
| **G** | 来源订单 ID 不存在 + 完整手机号 | `$fromOrderId = 99999999`，`client_phone` 非空且无 `*` → **第 134 行跳过**，不校验来源订单是否存在；若手机号属本人/协同客户则保存成功 | **否（被跳过）** | 否 | 否（表无来源订单列，未写脏引用，但接受了非法参数） | `HistoryOrder.php::add()` 129–134, 147–198 | **RISK**（P2 参数校验缺失） |
| **H** | 同时提交 `from_order_id` 与 `order_id` 且两者不同 | POST 第 129–132 行优先采用 `from_order_id`（`>0` 时完全忽略 `order_id`）；仅 `from_order_id <= 0` 时回退 `order_id`。搭配空/星号号时仅校验胜出 ID，搭配完整号时两者均跳过。且与 GET（仅读 `order_id`）优先级相反 | 视胜出 ID 与 `client_phone` 形态而定（空/星号则校验胜出 ID，完整号则跳过） | 否（未通过 `canAccessSourceOrder()` 的 ID 不会被读取） | 否（两参数均不落库），但存在参数冲突静默忽略与 GET/POST 优先级相反问题 | `HistoryOrder.php::add()` 129–134, 204 | **RISK**（P2 参数冲突与不一致） |

### 4.3 问题一风险定级结论

- **已确认事实**：POST 第 134 行将 `canAccessSourceOrder()` 绑定在 `containsMaskedPhone || === ''` 条件下，导致携带非空无星号 `client_phone` 时跳过来源订单校验；但 `crm_client_history_order` 无来源订单关联字段，且跳过分支不读 `crm_client_order`。
- **可能风险**：fail-closed 参数语义不一致；若未来业务在历史订单表新增 `from_order_id` 外键或审计关联，将立刻演化为 IDOR/非法关联漏洞；第 136/139 行顺序存在轻微订单存在性探测差异。
- **是否真实可达**：是（手工构造 POST 即可触发跳过分支）。
- **当前证据是否充分**：充分（源码级 100% 确证）。
- **风险等级**：**P2**（`P2-1`）。
- **是否需要修改**：建议纳入最小修复。

---

## 5. 问题二：GET/POST 参数及真实前端入口一致性

### 5.1 GET 与 POST 参数处理差异核对

- **GET**（`HistoryOrder.php:204`）：**仅读取 `order_id/d`**（`$fromOrderId = (int)Request::param('order_id/d', 0);`），完全不读取 `from_order_id`。
- **POST**（`HistoryOrder.php:129-132`）：**同时支持 `from_order_id/d`（优先）与 `order_id/d`（回退）**。
- **参数冲突行为**：若请求同时提供不同的 `from_order_id` 与 `order_id`，GET 取 `order_id`，POST 取 `from_order_id`，且均不报错。

### 5.2 全项目只读检索与完整调用链表

全仓检索 `HistoryOrder/add`、`historyOrder/add`、`history_order/add`、`from_order_id`、`fromOrderId`、`order_id`、`openHistoryOrder`、`openAddHistoryOrderLayer`、`历史订单`、`新增历史订单`、`转历史订单`、`补录历史订单`（覆盖 `application/`、`public/`、`route/`），确认**真实在用前端调用入口共 3 处（5 个触发点）**：

| 序号 | 真实前端入口及触发位置（文件:行号） | GET 参数 | 后端 GET 读取与模板赋值（`HistoryOrder.php`） | 模板回填（`history_order/add.html`） | POST 参数（`add.html:328-361`） | 后端 POST 读取与保存（`HistoryOrder.php`） | 闭环状态 |
|---|---|---|---|---|---|---|---|
| **1** | **历史订单列表-新增按钮**<br>`application/admin/view/history_order/index.html:135, 246-253` | 无参数：`{:url('HistoryOrder/add')}` | 第 204 行 `$fromOrderId = 0`，`$prefillPhone = ''`，`$canEditPhone = 1` | 第 47 行 `client_phone` 空可编辑；第 48 行 `hidden from_order_id=0`；第 242–244 行默认选中当前员工 | `from_order_id: 0`，`client_phone: 手填11位`，`pr_user_id/pr_user` | 第 129–132 行 `$fromOrderId = 0` → 走第 147–197 行普通新增保存 | **正常** |
| **2** | **新增正式订单-补录历史订单**<br>`application/admin/view/order/add.html:339-354`（按钮 `:1024`、提交拦截确认 `:3766`） | `?order_id=` + `(window.__draftId \|\| __DRAFT_ID__ \|\| '')`（`:349`） | 未生草稿时 `order_id=''` → `$fromOrderId=0`；已有草稿时第 204 行读 `order_id`，本人草稿 `$canEditPhone=1` 并回填草稿 `contact` | 有草稿时第 48 行 `hidden from_order_id=<draft_id>`、第 47 行回填 `prefillPhone`；无草稿时为空手填 | `from_order_id: <draft_id 或 0>`、`client_phone`、`pr_user_id/pr_user` | 第 129 行读 `from_order_id`（有草稿且带星号/空号则还原草稿真号；否则普通校验保存） | **正常**（注：未生草稿前不自动带入手机号，属第二阶段防 URL 传真号的既定取舍） |
| **3** | **编辑正式订单-补录历史订单**<br>`application/admin/view/order/edit.html:349-364`（按钮 `:1084`、提交拦截确认 `:3949`） | `?order_id=` + `$('input[name="id"]').val()`（`:359`） | 第 204 行读 `order_id` → 第 209–210 行校验 `canAccessSourceOrder` → 有全号权限回填真号(`canEditPhone=1`)；无全号权限回填脱敏号(`canEditPhone=0`)并赋值 `lockedPrUserId/Name` | 第 48 行 `hidden from_order_id=<order_id>`；无全号权限时第 160–162 行置 `client_phone` readonly 并跳 `phone11` 校验，第 237–241 行选中并禁用 `#pr_user_select`、同步写入隐藏域 `#pr_user_id`/`#pr_user` | `from_order_id: <order_id>`、`client_phone: 脱敏号或真号`、`pr_user_id/pr_user` | 第 129 行命中 `from_order_id` → 无全号权限时第 134–146 行还原真号并设 `$usedProtectedFromOrder` → 第 159–173 行锁定原订单负责人并保存 | **正常**（停用负责人边界见 5.3） |

**非调用入口/无关命中区分**：
- `Order/checkHistoryOrderMissing`（`order/add.html:366`、`order/edit.html:376`、`Order.php:2194`）使用 `order_id` 为返单缺失检查接口，非历史订单新增入口。
- `history_order/index.html:237`（`edit?id=`）、`client/details.html:872`（`detail?id=`）均非新增入口。
- `POST` 第 131 行对 `order_id` 的回退属于防御性兼容代码，当前前端 `add.html` 提交的是 `from_order_id`，不再通过 POST 传 `order_id`。
- 全仓未检出 `openHistoryOrder`、`historyOrder/add`、`history_order/add`、废弃入口或无法确认的动态拼接调用。

### 5.3 负责人下拉禁用后的隐藏字段、服务端回填与前端边界

1. **隐藏字段与服务端兜底健全**：
   - `history_order/add.html:97-98` 存在独立隐藏域 `<input type="hidden" name="pr_user_id">` 与 `<input type="hidden" name="pr_user">`；第 237–241 行在禁用 `#pr_user_select` 之前通过 `syncPrUserFields()` 写入两隐藏域；第 336–337 行提交时直接读取 `data.field.pr_user_id`/`pr_user`，不依赖 disabled `<select>`。
   - 服务端 `HistoryOrder.php:159-173` 在 `$usedProtectedFromOrder !== null` 时，即使前端未提交 `pr_user_id`，也会直接用 `$usedProtectedFromOrder['pr_user_id']` 查库补齐 `pr_user_id` 与 `pr_user`。
2. **附带发现的停用负责人前端边界（`P2-3`）**：
   - `HistoryOrder::getResponsibleUsers()`（`HistoryOrder.php:101`）仅查询 `is_open = 1` 的启用员工。
   - 若来源订单原负责人已停用（`is_open = 0`），`add.html:238` 的 `$select.val(String(lockedPrUserId))` 无法匹配任何 `<option>`，禁用态 `<select id="pr_user_select" lay-verify="required">`（第 94 行）视觉停留在“请选择负责人”且其 `value` 为空，可能触发第 311 行 `lay-verify="required"` 前端误拦截（实际 Layui 对 disabled select 的校验行为需浏览器实测确认，静态标记为 P2 边界）。

### 5.4 问题二风险定级结论

- **已确认事实**：GET 仅读 `order_id`、POST 优先读 `from_order_id` 回退 `order_id`，存在代码形式不一致与参数冲突未拒绝问题；现有 3 个真实前端入口均闭环正常，**未证实业务故障**。
- **风险等级**：**P2**（`P2-2` 参数一致性与报告表述偏差；`P2-3` 停用负责人前端禁用下拉边界）。
- **修复影响评估**：让 GET 兼容读取 `from_order_id` 与 `order_id`（冲突时报错），不会影响无参普通新增及现有 `order/add.html`、`order/edit.html` 入口。

---

## 6. 问题三：`C01-conflict-owner` 失败与 900 秒 TTL

### 6.1 `C01-conflict-owner` 失败精确归因

- **断言源码位置**：`runtime/phone_privacy_phase2_test.php:233`：
  ```php
  $ttl = $redis->ttl(PhonePrivacyService::CONFLICT_OWNER_KEY_PREFIX . $testTaskId);
  $redis->del(PhonePrivacyService::CONFLICT_OWNER_KEY_PREFIX . $testTaskId);
  $redisOk = $bind && $self && !$other && !$adminRead && !$missing && $ttl > 0 && $ttl <= 360;
  ```
- **硬编码核实**：**确为硬编码 `$ttl <= 360`**（对应第二阶段初版 360s TTL）。
- **当前源码实现核实**：
  - `PhonePrivacyService.php:25`：`const CONFLICT_OWNER_TTL = 900;`
  - `PhonePrivacyService.php:772`：`return (bool)$redis->set($key, (string)$adminId, ['nx', 'ex' => self::CONFLICT_OWNER_TTL]);`（标准 Redis `SET NX EX 900`）。
  - `Client.php:7860-7870`：在 Lua 入队前绑定归属，绑定返回 `false` 时记日志并返回 `code=500`，拒绝入队。
- **是否另有隐藏失败原因**：核查 `runtime/phone_privacy_phase2_test_result.json:308-312`：
  - `detail` 为 `'bind/self/other/admin/missing/ttl checked'`，而非 `catch` 分支的 `'redis test exception'`（第 237 行），说明 Redis 连接与命令执行正常。
  - 其余 6 个子条件（`$bind`、`$self`、`!$other`、`!$adminRead`、`!$missing`、`$ttl > 0`）均已在相同函数逻辑与同实例 Redis 的 `A32`/`A33` 中验证成立（`owner TTL=900s`），唯独 `900 <= 360` 为 `false`。
  - **结论**：`C01-conflict-owner` 失败**仅由旧脚本硬编码 TTL 上限过时导致**；原 62 项测试当前状态必须如实表述为 **61 PASS / 1 FAIL**，严禁写成 62 PASS，也不得为迁就旧断言把 900s 改回 360s 或直接篡改原脚本。

### 6.2 Redis 各键 TTL 设置/刷新逻辑与 900s 生命周期边界分析

| Redis 键 | 写入/刷新时机与源码位置 | TTL | 刷新条件与门禁 | 理论最晚到期时刻（以提交时刻 $T_0$ 计） |
|---|---|---|---|---|
| `waimao_conflict_owner:{taskId}` | `Client.php:7860` → `PhonePrivacyService.php:772`（入队前） | **900s** | `SET NX EX 900`，**永不刷新** | $T_0 + 900$ |
| `waimao_conflict_status:{taskId}` | ① 入队 `pending`：`Client.php:7819, 7880`<br>② 领取 `processing`：`conflict_worker.php:312, 320`<br>③ 完成 `done`：`conflict_worker.php:776`<br>④ 失败 `failed`：`conflict_worker.php:43` | **300s**（每阶段重置） | ② 仅 `pending`/`processing` 可领取；<br>③ 仅 `processing`/`pending` 可写 `done`；<br>④ 仅 `pending`/`processing` 可写 `failed` | 单次正常领取处理：<br>$T_1 < T_0 + 300$，$T_2 < T_1 + 300 < T_0 + 600$，<br>`done`/`failed` 最晚 $T_2 + 300 < T_0 + 900$ |
| `waimao_conflict_result:{taskId}` | `conflict_worker.php:775`（与 `status=done` 同 Lua 原子写入） | **300s** | 仅 `status` 为 `processing`/`pending` 时才写入；`getConflictResult()` 只读不删不续期（`Client.php:7974, 7984`） | $T_2 + 300 < T_0 + 900$ |
| `waimao_conflict_error:{taskId}` | `conflict_worker.php:44`（与 `status=failed` 同 Lua 原子写入） | **300s** | 同 `failed` 门禁 | $T_2 + 300 < T_0 + 900$ |

**生命周期结论与边界区分**：
1. **旧断言失效**：`runtime/phone_privacy_phase2_test.php:233` 的 `$ttl <= 360`。
2. **实际代码缺陷**：**无**。得益于 `conflict_worker.php` 两处 Lua 门禁（状态一旦过期即禁止领取或写 `done`，且 DB 断线重试 `dbQueryMaxRounds=2`/`mapMaxRounds=2` 均不刷新 `status` TTL、不重新 `RPUSH`），在单次正常消费下**结果键到期时刻严格小于 $T_0 + 900$**，900 秒在理论上充分覆盖 `pending + processing + done/result` 完整生命周期，同时远大于前端 30 秒轮询超时（`client/conflict.html:287` `POLL_TIMEOUT_MS = 30000`）。
3. **尚未验证的生命周期边界（NOT VERIFIED）**：
   - 真实队列积压等待时间、大表 LIKE 慢查询耗时下，Worker 实际消费与结果读取的端到端 TTL 观测尚未执行。
   - **极低概率外部异常边界**：`markProcessingLua`（`conflict_worker.php:317`）兼容 `st == 'processing'`；正常业务中 `taskId` 为 32 位加密随机串且入队 Lua 拒绝重复状态，不会二次入队，但若外部故障恢复人工把同一 `taskId` 再次 `RPUSH` 进队列并在 `processing` 过期前二次领取，理论上可能将 `status` 二次续期从而超过 900s。
   - `bindConflictTaskOwner` 成功后若 Lua 入队失败/异常，会留下 900s 自动过期的孤儿 `owner` 键（无安全风险，仅占极小内存）。

### 6.3 `A32`、`A33` 覆盖范围核查

- `A32`（`runtime/phone_privacy_phase2_audit_test.php:336-352`）：真测了 `bindConflictTaskOwner()` 的 `NX` 原子写入与非法对象失败返回，但对 `Client::conflict()` 的“入队前绑定”仅用 `strpos($clientSrc, ...)` 做源码位置比较，**未调用 `Client::conflict()` 或执行 Lua 入队**。
- `A33`（`runtime/phone_privacy_phase2_audit_test.php:354-363`）：真测了 `owner` 键初始 TTL（`850–900s`）与 `assertConflictTaskOwner()` 的本人/他人/admin/缺失任务判断，但**未测试入队、Worker 消费、状态刷新、结果读取的跨阶段时间关系**。
- **建议**：保留原始 `runtime/phone_privacy_phase2_test.php` 不变，在后续可写阶段新建适配 900s TTL 的新版回归脚本并补充真实 Redis/Worker 生命周期及失败场景测试。

---

## 7. 现有测试覆盖与证据等级审计

> 审计原则：禁止将既有报告中的 PASS 统计直接当作独立实测证据；本节严格基于测试脚本源码与结果 JSON 逐项评估证据等级。

### 7.1 四组测试集总体证据等级

| 测试集 | 文件/出处 | 记录结果 | 证据等级 | 针对三大遗留问题的核心盲区 |
|---|---|---|---|---|
| **原 62 项公共服务测试** | `runtime/phone_privacy_phase2_test.php` | 61 PASS / 1 FAIL（`C01-conflict-owner`） | CLI 公共服务单测 + 基础环境只读核对 | **对问题一、问题二覆盖为 0**；`C01` 因旧 TTL 断言失效；`D01`–`D06` 哈希受 MySQL 1024B 截断；`S01`/`X01` 未调用业务控制器 |
| **新增 41 项安全自动化测试** | `runtime/phone_privacy_phase2_audit_test.php` | 41 PASS / 0 FAIL（静态核对既有结果，本次未重跑） | 混合证据：脱敏/发货/冲突 DB 重判为真实 Service 单测；**控制器安全断言大量依赖 `strpos` 字符串匹配与私有方法单点反射** | **未调用 `HistoryOrder::add()` / `edit()`、`Client::conflict()` / `getConflictResult()` 完整控制流**；漏测组合 D/F/G/H、GET 参数不对称及 Worker 跨阶段 TTL |
| **原 48 项真实登录态测试** | 第二阶段实施报告 | 48 BLOCKED | 无实测证据（BLOCKED） | 全部需真实员工账号密码在浏览器/HTTP 下验收 |
| **新增 8 项真实登录态测试** | 第三份补充审计报告 `B01`–`B08` | 8 BLOCKED | 无实测证据（BLOCKED） | 其中 **`B02` URL 参数写法（`?from_order_id=`）与源码 GET 逻辑（只读 `order_id`）不一致**，验收前需修正 |

### 7.2 与三大遗留问题直接相关的关键测试逐项审查

| 测试编号 | 断言源码位置 | 是否模拟身份 | 是否真调目标业务函数 | 是否用源码字符串匹配替代行为测试 | 缺失的关键反向用例 | 是否需真实浏览器/HTTP/Redis Worker 验证 |
|---|---|---|---|---|---|---|
| `C01-conflict-owner` | `phone_privacy_phase2_test.php:233` | 是（`useIdentityForTest`） | 是（`bindConflictTaskOwner` / `assertConflictTaskOwner`） | 否 | 未测 `NX` 重复绑定、未测 `conflict()`/`getConflictResult()`、未测 Worker 消费；硬编码旧上限 `<= 360` | 跨阶段 TTL 需真实 Redis + Worker |
| `A24` | `phone_privacy_phase2_audit_test.php:189-193` | 否 | 是（反射调 `resolveValidResponsibleAdmin`） | 否 | 未测 `requireOpen=false`（停用来源负责人）与 `admin_id<=0` | 控制器保存链路需 HTTP 验证 |
| `A25` | `phone_privacy_phase2_audit_test.php:206-209` | 是（`useIdentityForTest`） | **仅部分**（调 Service 权限函数，**未调 `HistoryOrder::edit()`**） | **是**（`strpos` 查 `->lock(true)` 与拒绝文案） | 未实测 `edit()` POST 锁内拒绝修改 `pr_user_id`/`pr_user` | 是（对应 `B01`/`B03`） |
| `A26` | `phone_privacy_phase2_audit_test.php:237-238` | 是（`useIdentityForTest`） | **仅部分**（反射调 `canAccessSourceOrder`，**未调 `HistoryOrder::add()`**） | **是**（`strpos` 查拒绝文案） | **完全遗漏组合 D/F/G/H、GET `from_order_id` 不读、`at_user`/`canManageAllOrders`/逗号 `joint_person` 分支** | 是（对应修正后的 `B02`） |
| `A30` | `phone_privacy_phase2_audit_test.php:320-324` | 否（真实 `Session::set`） | **仅部分**（调 `currentIdentity()`，**未调 `Client::conflict()`**） | **是**（`strpos` 查源码文案与调用） | 未测 `Client::conflict()` 非法会话实际返回 `code=403` | 是（HTTP 验证） |
| `A31` | `phone_privacy_phase2_audit_test.php:330-333` | 否 | **否**（测试脚本内自生成随机串） | **是**（`strpos` 查 `bin2hex(random_bytes(16))`） | 未测 `Client::conflict()` 实际响应 `task_id` 与 Worker 正则联调 | 是（对应 `B06`） |
| `A32` | `phone_privacy_phase2_audit_test.php:348-351` | 否 | **仅部分**（真调 `bindConflictTaskOwner()`，**未调 `Client::conflict()` 与 Lua 入队**） | **是**（`strpos` 比较 `$posBind < $posEval`） | 未测绑定失败时真实阻断入队并返回 `500`、未测 `setex` 与异常分支 | 是（HTTP + Redis） |
| `A33` | `phone_privacy_phase2_audit_test.php:362` | 是（`useIdentityForTest`） | **仅部分**（真调 `assertConflictTaskOwner()`，**未调 `getConflictResult()` 及 Worker**） | 否 | 未测李营(395)读他人任务、未测无效身份、未测 `owner` 过期读 `done` 结果、未测 `pending→processing→done` TTL 对比 | 是（对应 `B06` + Worker 实测） |

---

## 8. 风险清单（P0 / P1 / P2）

### 8.1 新发现 P0 风险（0 项）

无。三大遗留问题均未证实存在受保护号码越权泄露、号码污染或严重数据损坏。

### 8.2 新发现 P1 风险（0 项）

无新发现 P1 代码缺陷。  
（注：报告 3 既有 2 项 P1 验收/证据边界——56 项真实登录态 BLOCKED 验收未执行、原第二阶段实施前全表无截断哈希缺失——仍然存在，继续作为正式上线阻塞项。）

### 8.3 新发现 P2 风险（5 项）

| 编号 | 风险描述 | 已确认事实 | 可能风险 | 是否真实可达 | 证据充分性 | 是否建议修改 |
|---|---|---|---|---|---|---|
| **P2-1** | `HistoryOrder::add()` POST 条件跳过来源订单校验（含存在性/权限校验顺序差异） | `HistoryOrder.php:134` 仅在 `containsMaskedPhone \|\| === ''` 时执行 `loadOrderOwnerRow()` 与 `canAccessSourceOrder()`；且第 136 行先判空联系、第 139 行后判权限 | 跳过 fail-closed 参数校验；组合 D/F/G 不拦截；未来若新增来源订单持久化列会演变为 IDOR；空号探测可区分订单是否存在 | 是 | 充分（源码确证） | 建议最小修复 |
| **P2-2** | `HistoryOrder::add()` GET/POST 参数名与冲突处理不一致（及报告 3 / `B02` 口径偏差） | GET 仅读 `order_id`（`:204`），POST 优先 `from_order_id` 回退 `order_id`（`:129-132`），两者不同时不拒绝；报告 3 `B02` 误用 `?from_order_id=` | 外部或测试按 `from_order_id` 调 GET 时不回填不锁人；参数冲突静默择一；人工验收 `B02` 失真 | 是（手工/测试 URL） | 充分（源码确证） | 建议最小修复并修正 `B02` |
| **P2-3** | `history_order/add.html` 受保护来源订单负责人已停用时禁用下拉无匹配项 | `getResponsibleUsers()` 仅查 `is_open=1`（`HistoryOrder.php:101`），`add.html:238` 选中停用 ID 失败，而 `#pr_user_select` 带 `lay-verify="required"`（`:94`） | 历史来源订单原负责人已停用时，受保护补录表单可能展示“请选择负责人”或在前端被 `required` 误拦截 | 潜在可达（需浏览器确认 Layui 校验行为） | 部分（源码确证，浏览器未实测） | 建议最小修复 |
| **P2-4** | `C01-conflict-owner` 旧断言失效且缺乏 Worker 跨阶段 TTL 实测 | `phone_privacy_phase2_test.php:233` 硬编码 `$ttl <= 360`，导致原 62 项测试呈 `61 PASS / 1 FAIL`；`A32`/`A33` 未跑真实 Worker 生命周期 | 持续误报回归失败，且队列积压/失败/超时场景下 TTL 边界缺乏实测数据 | 是 | 充分（源码+结果 JSON） | 建议新增独立新版测试脚本（不改原脚本） |
| **P2-5** | 增量 41 项测试中控制器路径过度依赖 `strpos` 字符串匹配与单点反射 | `A25`/`A26`/`A30`–`A32` 未实际执行控制器方法，漏测组合 D/F/G/H 与冲突入队拒绝流程 | 造成“全绿 PASS”假象，未能拦截条件门控类逻辑缺口 | 是 | 充分（源码确证） | 建议在独立新测试脚本中补足反向集成用例 |

---

## 9. 最小必要修复建议（仅方案，不实施）

> 遵循只读纪律，本节仅提供最小修复方案，**本次未做任何代码改动**。

### 9.1 `application/admin/controller/HistoryOrder.php`（解决 P2-1、P2-2）

1. **抽取统一来源订单参数解析辅助方法**（供 GET 与 POST 共用）：
   - 同时读取 `$pFrom = (int)Request::param('from_order_id/d', 0);` 与 `$pOrder = (int)Request::param('order_id/d', 0);`。
   - 若 `$pFrom > 0 && $pOrder > 0 && $pFrom !== $pOrder`：POST 返回 `json(['code' => -200, 'msg' => '来源订单参数冲突'])`，GET 明确提示参数错误或拒绝关联。
   - 否则取非零者作为 `$fromOrderId`。
2. **POST 对所有 `$fromOrderId > 0` 统一执行存在性与权限校验**：
   - 只要 `$fromOrderId > 0`，无论 `client_phone` 为空、星号还是 11 位数字，一律先调用 `loadOrderOwnerRow($fromOrderId)` 并立即校验 `!empty($fromOrder) && $this->canAccessSourceOrder($fromOrder, ...)`（**统一返回模糊提示如“来源订单不存在或无权限关联”**，消除第 136 vs 139 行存在性探测差异）。
   - 随后区分：
     - 若 `!PhonePrivacyService::canViewFullOrderPhone($fromOrder)`（受保护来源订单）：无论请求提交空号、星号还是自填号码，均强制校验来源订单 `contact` 非空、以来源订单真实 `contact` 为准（或拒绝与来源订单号码不一致的篡改提交），并强制设置 `$usedProtectedFromOrder = $fromOrder` 锁定来源订单原负责人。
     - 若 `canViewFullOrderPhone($fromOrder)` 为真（本人/admin/李营）：当 `client_phone` 为空或含 `*` 时要求来源订单 `contact` 非空并还原真号；若用户已输入有效 11 位纯数字（如未同步完号码的本人草稿），允许沿用输入并走既有 `validateHistoryOrderClientPhone()`。
3. **影响范围评估**：仅影响 `HistoryOrder::add()` 约 15–25 行；完全兼容 `history_order/index.html` 无参新增、`order/add.html` 与 `order/edit.html` 既有 `?order_id=` 入口，不改动其他 19 个业务文件及 19 项已确认业务规则。

### 9.2 `application/admin/view/history_order/add.html`（解决 P2-3，可选）

- 在 `loadPrUserOptions()` 第 237–241 行：当 `!canEditHistoryPhone && fromOrderId > 0 && parseInt(lockedPrUserId, 10) > 0` 时，若 `$select.find('option[value="' + lockedPrUserId + '"]').length === 0`，动态补插一条仅用于展示的 `<option>`（文案为 `lockedPrUserName`），并移除禁用态下拉框的 `lay-verify="required"`（隐藏域 `pr_user_id`/`pr_user` 已有值且服务端强校验）。

### 9.3 新增独立回归测试脚本（解决 P2-4、P2-5）

- **保留** `runtime/phone_privacy_phase2_test.php` 与 `runtime/phone_privacy_phase2_audit_test.php` 原样不变。
- 在授权进入可写阶段后，**新建**独立回归脚本（例如 `runtime/phone_privacy_phase2_v2_test.php`），补充下文第 10 节列出的 **14 项自动化/集成用例（`T01`–`T14`）**，真正调用控制器行为与真实 Redis/Worker 链路，替代 `strpos` 源码字符串断言。

---

## 10. 下一阶段补充测试与真实账号人工验收建议

### 10.1 建议在可写阶段新增的 14 项自动化/集成用例（`T01`–`T14`）

- **问题一（6 项）**：`T01` 组合 D（他人无权 `from_order_id` + 本人客户完整号被拒）；`T02` 组合 F（协同/无全号权限 `from_order_id` + 自填完整号 + `pr_user_id=自己` 被拒或锁定原负责人）；`T03` 组合 G（不存在 `from_order_id` + 完整号被拒）；`T04` 组合 C（存在有号/存在空号/不存在订单均返回一致拒绝文案）；`T05` 组合 B/E（真实调用 `HistoryOrder::add()` 控制流而非单测反射）；`T06` 停用来源负责人下受保护补录保存。
- **问题二（3 项）**：`T07` GET `?from_order_id=` 与 `?order_id=` 行为一致；`T08` 组合 H（GET/POST 同时传不同 `from_order_id` 与 `order_id` 被明确拒绝）；`T09` 无参新增与 `order/add.html` 未生草稿（`?order_id=`）回归。
- **问题三（5 项）**：`T10` 新版 `C01-v2`（适配 `CONFLICT_OWNER_TTL = 900`、NX、本人/他人/admin/李营/无效身份/缺失任务）；`T11` `Client::conflict()` 绑定失败时真实阻断入队且返回 `500`；`T12` 真实 `conflict_worker.php` 执行 `pending → processing → done` 观测 `owner` TTL 始终大于 `status`/`result` TTL；`T13` Worker 失败（`empty_keyword`/`db_query_exception`）与超时过期边界验证；`T14` `owner` 键缺失/过期后调用 `getConflictResult()` 严格返回 `404`。

### 10.2 真实账号本地人工验收调整建议（原有 56 项 BLOCKED）

- 继续执行原有 48 项 + 补充 8 项（`B01`–`B08`），并在执行时重点修正/加强：
  1. **修正 `B02`**：分别用 `?order_id=<他人订单ID>` 和 `?from_order_id=<他人订单ID>` 测试 GET，并在 POST 阶段追加验证组合 D、F、G、H。
  2. **加强 `B06`**：启动真实 `conflict_worker.php`，实测单次正常查询与模拟慢查询/失败任务下 `waimao_conflict_owner`、`status`、`result` 的实时 TTL 对比，以及换账号用同一 `task_id` 读取返回 `404`。
  3. **覆盖 3 个前端真实入口**：`history_order/index.html` 新增、`order/add.html`（无草稿/有草稿）补录、`order/edit.html`（本人/协同人/停用负责人订单）补录。

---

## 11. 未验证事项及限制

以下事项因本次严格只读限制及本地测试账号密码缺失，标记为 **BLOCKED** 或 **NOT VERIFIED**：

1. **BLOCKED（56 项）**：原 48 项 + 新增 8 项（`B01`–`B08`）真实员工登录态 HTTP/浏览器端到端验收。
2. **NOT VERIFIED**：真实启动 `conflict_worker.php` 下的队列等待时长、大表 LIKE 查询耗时及 `owner`/`status`/`result` 实时 TTL 演变观测。
3. **NOT VERIFIED**：Layui 在浏览器中对 disabled `<select id="pr_user_select" lay-verify="required">`（停用来源负责人场景）的实际前端校验行为。
4. **NOT VERIFIED**：本次未重新运行任何会写入 Redis 或覆写结果 JSON 的测试脚本（原 `61 PASS / 1 FAIL` 与 `41 PASS / 0 FAIL` 均取自磁盘既有结果文件并经脚本源码交叉核对）。

---

## 12. 最终 Git 状态和文件变更清单

- **Git 分支 / HEAD**：`master` / `66ea3181b6d6f0eb210b35a2002524e4c59e3c71`（未执行 commit / push / reset / checkout）
- **本次实际新增文件（仅 1 个）**：
  - `内贸CRM_电话号码脱敏第二阶段三个遗留问题只读复核报告.md`
- **本次修改业务文件数**：`0`（原第二阶段 1 新增 + 19 修改共 20 个业务文件完整保留、未被本次触碰）
- **本次修改原有报告/测试脚本/结果 JSON 数**：`0`
- **数据库与 Redis 写入次数**：`0`
