# 内贸CRM 客户及订单电话号码脱敏第二阶段补充安全审计与修复报告

- **审计时间**：2026-12-18
- **工作区路径**：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`
- **Git 分支 / 原始 HEAD**：`master` / `66ea3181b6d6f0eb210b35a2002524e4c59e3c71`
- **运行环境**：PHP 7.4.3 NTS（ThinkPHP 5.1.35）、MySQL 5.7.26（`crmneimao`）、Redis（`127.0.0.1:26739`）
- **前置报告（原样保留、未改动）**：
  1. `内贸CRM_客户及订单电话号码脱敏与查看权限专项分析报告.md`
  2. `内贸CRM_客户及订单电话号码脱敏与查看权限实施报告.md`

---

## 1. 当前工作区和 Git 状态

本次补充审计及最小修复严格遵守执行纪律：未执行 `git reset` / `checkout` / `restore` / `commit` / `push`，未修改数据库表结构，未修改任何真实电话号码，未修改 `conflict_worker.php`，未修改第一、二阶段原始报告。

当前 `git status -s` 状态（`HEAD = 66ea3181b6d6f0eb210b35a2002524e4c59e3c71`）：

- **业务新增文件（沿用第二阶段，未新增其他业务文件）**：1 个
  - `?? application/admin/service/PhonePrivacyService.php`
- **业务修改文件（沿用第二阶段清单，未扩大修改面）**：19 个
  - `M application/admin/controller/Client.php`
  - `M application/admin/controller/Clues.php`
  - `M application/admin/controller/Common.php`
  - `M application/admin/controller/DataStatistics.php`
  - `M application/admin/controller/HistoryOrder.php`
  - `M application/admin/controller/Index.php`
  - `M application/admin/controller/Liberum.php`
  - `M application/admin/controller/Operator.php`
  - `M application/admin/controller/Order.php`
  - `M application/admin/controller/Ship.php`
  - `M application/admin/service/CheckOrderService.php`
  - `M application/admin/service/ClientFollowService.php`
  - `M application/admin/service/ShippingApplyService.php`
  - `M application/admin/view/client/edit.html`
  - `M application/admin/view/history_order/add.html`
  - `M application/admin/view/history_order/edit.html`
  - `M application/admin/view/order/add.html`
  - `M application/admin/view/order/edit.html`
  - `M application/admin/view/ship/create_ship.html`
- **独立报告文件（未跟踪）**：3 个（原 2 份报告 + 本次新增补充报告）
- **运行时临时测试脚本与基准文件（位于被 `.gitignore` 忽略的 `runtime/` 目录）**：
  - `runtime/phone_privacy_phase2_audit_baseline.php`
  - `runtime/phone_privacy_audit_baseline_before.json`
  - `runtime/phone_privacy_audit_baseline_after.json`
  - `runtime/phone_privacy_phase2_audit_test.php`
  - `runtime/phone_privacy_phase2_audit_test_result.json`
- **`git diff --check`**：退出码 `0`（无空白符或冲突标记异常）。

---

## 2. 原第二阶段实施成果保留情况

原第二阶段全部 20 个业务文件（1 个新增 + 19 个修改）**完整保留**，未回滚或重写任何既有模块：

- 用户已确认的 19 项业务规则完整保留（`admin` 与 `李营(395)` 完整查看权限、按客户/订单/历史订单/发货负责人判定、公海不按旧负责人放行、不破坏模糊搜索/查重/冲突 Worker 匹配算法、不改合同附件及自由跟进正文等）。
- 仅针对本次补充安全审计**实际复现并源码确证**的缺陷，在原有 20 个业务文件范围内对 **7 个业务文件**执行了最小必要手术式修复（业务文件总数仍为 1 新增 + 19 修改）。
- 原第二阶段 `runtime/phone_privacy_phase2_test.php` 及原两份 Markdown 报告均保持原样未修改。

---

## 3. ChatGPT 补充审核发现的问题与源码核实结论

| 序号 | 级别 | 审核关注项 | 源码/运行核实结论 | 处置方式 |
|---|---|---|---|---|
| 1 | P0 | `PhonePrivacyService` 异常/多号码泄露 | **已复现确认（5/8 FAIL）**，且复现发现 `、` 中文顿号分隔和 `maskConflictResultList()` 未覆写 `phone` 别名、`maskShippingHeader()` 未覆写 `cphone` | 最小修复并补充回归 |
| 2 | P0 | `HistoryOrder` 负责人变更绕过 & 来源订单 IDOR | **已源码确认两项真实绕过**：创建人非负责人可在 `edit()` 改负责人为自己再看完整号；`add()` 传入任意 `from_order_id`/`order_id` 未校验来源订单权限且可改负责人窃取受保护号码 | 最小修复（服务端+模板） |
| 3 | P0 | 客户/订单/草稿保存事务归属判断顺序 | **已源码确认严重竞态**：`Client::edit()` 先 `update` 后 `lock(true)`，且并发归属变更可致 `crm_contacts` 被清空；`Order::autosaveDraft()` 事务内未加 `lock(true)` | 最小修复（先锁后判后写） |
| 4 | P1 | 冲突任务身份回退、归属绑定检查、任务 ID、TTL、过期负责人 | **已源码确认全部 5 点**：校验失败回退 `session('aid')`；未检查 `bindConflictTaskOwner()` 返回值；使用 `uniqid('', true)`；360s TTL 短于 900s 全生命周期；`maskConflictResultList()` 查不到客户时信任 Redis 旧负责人 | 最小修复（保持 Lua/Worker 不变） |
| 5 | P1 | 发货快照嵌套输出 & `resolveProtectedReceiverPhone` 回归 | **快照输出安全（未直出 `header_json`）**；但源码发现 **2 处真实缺陷**：`saveDraft()` 预调用传 `null` 破坏草稿自定义收货号；`executeSubmitApplyInTransaction()` 误传未定义 `$apply` 而非 `$existingApply` | 最小修复，不改数据库快照 |
| 6 | P1 | `useIdentityForTest()` 暴露 & `Session` 校验 & `Common.php` 缓存头 | **确认 2 处真实隐患**：`useIdentityForTest()` 无 CLI 隔离；`currentIdentity()` 允许空 `session('username')` 绕过用户名比对。`Common.php` 缓存头经审计不影响 Excel/附件下载 | 修复 `PhonePrivacyService.php`，保留 `Common.php` |
| 7 | P1 | 数据库号码完整性历史摘要证据 | **发现证据限制**：原 `phone_privacy_baseline.php` 使用 MySQL `GROUP_CONCAT`（本地 `group_concat_max_len=1024` 字节，导致联系人 23,812B 与订单 8,436B 被截断），且未落盘保存第二阶段前摘要 | 建立无截断 PHP 流式 SHA-256 前后基准并明示历史证据边界 |

---

## 4. 8 项异常号码测试修复前结果（实际复现）

测试入口：`PhonePrivacyService::maskPhoneListValue()`（CLI 直接运行修复前代码复现）。

| 用例 | 输入 | 修复前实际输出 | 修复前结果 | 根因说明 |
|---|---|---|---|---|
| 1 | `13812345689` | `138****5689` | PASS | 标准纯 11 位命中 |
| 2 | `138-1234-5689` | `138-1234-5689` | **FAIL** | `maskPhoneWithPosition()` 无法识别带横杠号码，原样返回 |
| 3 | `138 1234 5689` | `138 1234 5689` | **FAIL** | 带空格号码未归一化即原样返回 |
| 4 | `+86 138 1234 5689` | `+86 138 1234 5689` | **FAIL** | 带 `+86` 前缀与空格未识别，原样泄露 |
| 5 | `037112345678` | `037112345678` | **FAIL** | 12 位固话不满足 11 位规则，直接原样返回 |
| 6 | `13812345689 13912345678` | `138****5689 13912345678` | **FAIL** | 空格后的第二个完整号码被误判为“职位文字”后缀原样输出 |
| 7 | `13812345689-经理` | `138****5689-经理` | PASS | 标准 11 位 + 中文职位 |
| 8 | `12345678901` | `123****8901` | PASS | 11 位数字命中 |

---

## 5. 8 项异常号码测试修复后结果

修复后重新运行相同入口 `PhonePrivacyService::maskPhoneListValue()`（对应补充测试 `A01`–`A08`）：

| 编号 | 输入 | 修复后实际输出 | 修复后结果 | 说明 |
|---|---|---|---|---|
| A01 | `13812345689` | `138****5689` | **PASS** | 标准 11 位前 3+4 星+后 4 |
| A02 | `138-1234-5689` | `138****5689` | **PASS** | 横杠分隔手机号安全脱敏 |
| A03 | `138 1234 5689` | `138****5689` | **PASS** | 空格分隔手机号安全脱敏 |
| A04 | `+86 138 1234 5689` | `138****5689` | **PASS** | `+86` 前缀 + 空格安全脱敏 |
| A05 | `037112345678` | `***********` | **PASS** | 非标准 11 位固话使用固定安全掩码 `SAFE_MASK`，杜绝原文泄露 |
| A06 | `13812345689 13912345678` | `138****5689 139****5678` | **PASS** | 双号码均脱敏，不再把第二个号码误判为职位 |
| A07 | `13812345689-经理` | `138****5689-经理` | **PASS** | 保留正常职位说明文字 |
| A08 | `12345678901` | `123****8901` | **PASS** | 11 位数字安全脱敏 |

---

## 6. 新增多号码及异常格式测试（`A09`–`A23`）

在 `runtime/phone_privacy_phase2_audit_test.php` 中对实际业务组合函数 `maskPhoneListValue()`、`maskStructuredText()`、`maskClientList()`、`maskOrderList()` 执行了 15 项组合与副本完整性测试，全部 **PASS**：

- **A09**：`13812345689-13912345678` → `138****5689-139****5678`（横杠连接双号不误判职位）
- **A10 / A11**：首个已脱敏 + 第二个未脱敏（空格/横杠分隔）→ `138****5689 139****5678`、`138****5689-139****5678`（不破坏已脱敏段且安全脱敏第二段）
- **A12**：`+86 138 1234 5689, +86-139-1234-5678` → `138****5689, 139****5678`
- **A13**：标准手机与固话混合 `13812345689 / 0371-12345678; 021 87654321` → `138****5689 / ***********; ***********`
- **A14 / A15**：带横杠手机号+职位 `138-1234-5689-采购经理` → `138****5689-采购经理`；固话+括号职位 `0371-12345678（财务）` → `***********（财务）`
- **A16**：HTML `<br>` / `<br/>` 与中文分隔符 `、` / `，` / `；` 混合多号（测试过程中额外发现并修复了原正则缺少中文顿号 `、` 的边界问题）→ 全部安全脱敏
- **A17 / A18**：异常短号+职位 `1234567-总经理` → `***********-总经理`；无法识别异常串 `abc-1234567890` → `***********`（绝不返回原文）
- **A19**：幂等性 `138****5689-经理` → `138****5689-经理`
- **A20**：`null` 返回 `null`、`''` 返回 `''`、多层嵌套数组结构完整保留
- **A21 / A22**：结构化 JSON 日志与 `repeat_info` 文本仅脱敏已知电话字段与号码，金额 `123456.78`、订单号 `20260001`、普通文字说明原样保留，未做全局无差别替换
- **A23**：`maskClientList()` / `maskOrderList()` 返回脱敏副本，调用方原数组未被原地篡改

---

## 7. 历史订单负责人变更风险审计（P0-2）

### 7.1 审计发现（确认存在真实绕过）

审计 `application/admin/controller/HistoryOrder.php`（`edit()`、`detail()`、`add()`）及视图 `edit.html` 确认：

1. **原负责人修改权限缺陷**：`edit()` 仅校验原有编辑权限（包含 `create_user_id == aid` 的创建人），未校验是否有权修改 `pr_user_id`；视图下拉框未限制无完整号码权限的普通员工提交 `pr_user_id`。
2. **后端未核验真实员工身份**：原代码直接信任前端提交的 `pr_user_id` 与 `pr_user` 字符串，未查 `admin` 表校验账号是否存在及启用（`is_open = 1`）。
3. **两步绕过路径确证**：若普通员工为某历史订单的 `create_user_id` 但非 `pr_user_id`，原逻辑允许其 POST 提交 `pr_user_id = 自己ID`，保存成功后再请求 `detail()` / `edit()` / `index()` 即可获得完整 `client_phone`；甚至可在同一请求中同时改负责人和手机号。

### 7.2 最小修复方案

- 在 `HistoryOrder.php` 中新增 `resolveValidResponsibleAdmin($adminId, true)`，强制查 `admin` 表校验 `is_open = 1` 并以数据库真实 `username` 覆盖 `pr_user`，不信任前端姓名。
- 将 `edit()` POST 更新纳入 `Db::startTrans()` + `lock(true)` 事务锁：
  - 基于锁定的原始记录调用 `PhonePrivacyService::canEditHistoryOrderPhone($lockedEntry)`。
  - **无完整号码权限时**（即非当前 `pr_user_id` 且非 `admin`/`李营`）：若请求试图修改 `pr_user_id` 或 `pr_user`，服务端直接拒绝（`code=-200`，提示“无权限变更该历史订单负责人”）；同时强制保持原 `pr_user_id`、`pr_user`、`client_phone` 不变。
  - **有合法完整权限时**（如超管、李营或当前合法负责人按原有业务执行合法转移）：校验目标 `pr_user_id` 为真实启用员工并允许合法转移，转移后按已确认规则以新负责人判定号码权限。
- 在 `application/admin/view/history_order/edit.html` 中，当 `$canEditPhone != 1` 时禁用 `#pr_user_select` 下拉框，与服务端规则保持一致。

---

## 8. 历史订单来源订单关联安全审计（P0-2）

### 8.1 审计发现（确认存在真实 IDOR / 越权）

审计 `HistoryOrder::add()`（GET 与 POST）确认：

1. 接收 `from_order_id` / `order_id` 后直接调用 `PhonePrivacyService::loadOrderOwnerRow()` 读取正式订单真实 `contact` / `cphone`，**未校验当前员工是否拥有来源正式订单的访问权限**，任何员工均可传入任意订单 ID 读取并写入其真实手机号。
2. 即使拥有正式订单访问权限但无完整号码权限的角色（如协同人、跟单人、财务等），若在新增历史订单时将 `pr_user_id` 设为自己且留空/提交星号号码，即可借由新建历史订单将受保护号码归属至自己名下，从而扩大完整号码查看权限。

### 8.2 最小修复方案

- 扩展 `PhonePrivacyService::loadOrderOwnerRow()` 返回字段（补齐 `pr_user,at_user_id,at_user,joint_person,team_name`），不引入额外查询。
- 在 `HistoryOrder.php` 中新增 `canAccessSourceOrder($fromOrder, $currentAdmin)`，校验来源订单真实存在且当前员工为超管 / `OrderService::canManageAllOrders()` / `hasFullPhonePrivilege()` / 订单负责人 / `at_user_id` / `joint_person`（兼容 JSON 数组与对象数组格式）。无权访问时 GET 与 POST 均直接拒绝。
- 在 `add()` POST 中：当关联来源订单且 `!PhonePrivacyService::canViewFullOrderPhone($fromOrder)` 时，**禁止将目标历史订单的 `pr_user_id` 设为来源订单原负责人以外的任何人（包括当前操作人自己）**，服务端直接拒绝（`code=-200`）；同时强制 `pr_user_id`/`pr_user` 锁定为来源订单原负责人，确保新增历史订单不会扩大电话号码查看权限。
- 在 `application/admin/view/history_order/add.html` 中，来源订单号码受保护（`$canEditPhone != 1`）时默认回填并禁用 `#pr_user_select`。

---

## 9. 客户及订单保存事务权限判断顺序审计（P0-3）

### 9.1 `Client::edit()`（确认存在严重事务顺序与并发清空风险）

- **修复前缺陷**：`application/admin/controller/Client.php` 原约 3792–3825 行在 `Db::startTrans()` 内**先执行 `crm_leads` 主表 `update($data)`**，直到第 3808 行才 `lock(true)` 重读 `crm_leads`。更严重的是，若请求进入时用户无完整号码权限（`$protectClientPhones = true`，`$mainContacts = []`），但主表锁前发生并发负责人转移给该用户，`$protectClientPhones` 会反转为 `false`，进而执行 `DELETE FROM crm_contacts` + 空数组重插，导致客户所有主/辅电话被**永久清空**。
- **最小修复**：
  1. 进事务前明确 `unset($data['pr_user_id'], $data['pr_user'], $data['status'])`，绝不信任客户端负责人/状态字段。
  2. `Db::startTrans()` 内**第一时间** `SELECT ... FOR UPDATE`（`->lock(true)->find()`）锁定 `crm_leads` 原始记录，先基于修改前真实记录复核编辑权限与 `canEditClientPhone($lockedLead)`。
  3. 引入双重护栏：`$canReplaceContacts = !$protectClientPhonesBeforeTx && $canEditPhoneLocked && !empty($mainContacts);`，确保任何并发归属变化都不会触发空联系人数组删除重建。
  4. `updateClientContactTitlesPreservingPhones()` 查 `crm_contacts` 增加 `->lock(true)`，且严格绑定 `where('leads_id', $leadsId)`，禁止伪造联系人 ID 跨客户修改。

### 9.2 `Order::edit()` 与 `Order::autosaveDraft()`

- `Order::edit()`：已在事务内先 `lock(true)`，本次补充防御性 `unset($data['pr_user_id'])`，当记录不存在时抛错回滚，且当 `!$canEditOrderPhone || !canEditOrderPhone($lockedOrderForPhone) || containsMaskedPhone($data['contact'])` 任一成立时均强制还原原 `contact`/`cphone`，禁止星号号码落库。
- `Order::autosaveDraft()`：修复原事务内未加 `lock(true)` 的竞态，改为先 `->where('id', $draftId)->where('check_status', 0)->lock(true)->find()` 复核 `pr_user_id == $aid` 及 `canEditOrderPhone($lockedDraft)`，同时 `unset($data['pr_user_id'])` 并阻断星号号码覆盖。

### 9.3 `HistoryOrder::edit()` 与 `ShippingApplyService`

- `HistoryOrder::edit()` 已改造为事务内 `lock(true)` 后复核权限再写入。
- `ShippingApplyService` 已在持锁事务内统一还原 `receiver_phone`（详见第 13、14 节）。

---

## 10. 冲突任务归属绑定修复（P1-4）

审计 `application/admin/controller/Client.php::conflict()` 与 `PhonePrivacyService.php`：

1. **有效身份校验（6.1）**：移至 Redis 连接与任务生成之前执行 `PhonePrivacyService::currentIdentity()`；若 `empty($identity['valid']) || $ownerId <= 0`，直接返回 `code=403` JSON，**彻底删除回退 `(int)session('aid')` 的兜底代码**。
2. **安全随机任务 ID（6.3）**：检查前端 `conflict.html`、Redis 键前缀及 `conflict_worker.php`（校验正则 `/^[A-Za-z0-9_\-.]{1,128}$/`）后，将 `uniqid('', true)` 替换为 PHP 7.4 原生加密随机 `bin2hex(random_bytes(16))`（32 位十六进制，完全兼容 Worker 与前端）。
3. **入队前绑定归属并校验返回值（6.2）**：
   - 将 `PhonePrivacyService::bindConflictTaskOwner($redis, $taskId, $ownerId)` 调整到 Lua `EVAL` 入队**之前**，内部采用 Redis 原子 `$redis->set($key, (string)$adminId, ['nx', 'ex' => 900])` 并 `try/catch (\Throwable)` 安全返回布尔值。
   - 若 `$ownerBound === false`，记录错误日志并直接返回 `$failResp`（`code=500`），**绝不调用 Lua 入队，绝不向浏览器返回成功**。
   - 原有 Lua 原子入队脚本、`waimao_conflict_queue` 队列名、明确失败（`-1`/`0`）与不确定状态处理逻辑 **100% 保持原样未改**；不因绑定或入队异常去误删其他任务键。

---

## 11. 冲突任务 TTL 分析（P1-4）

对冲突任务完整生命周期及各 Redis 键起算时点核实如下：

| 阶段 | Redis 键 | 原 TTL | 起算时间 |
|---|---|---|---|
| 提交入队 | `waimao_conflict_status:{taskId}` = `pending` | 300 秒 | 任务提交时刻 $T_0$ |
| Worker 消费 | `waimao_conflict_status:{taskId}` = `processing` | 300 秒（刷新） | Worker 出队时刻 $T_1 \le T_0 + 300$ |
| Worker 写结果 | `waimao_conflict_status:{taskId}` = `done` + `waimao_conflict_result:{taskId}` | 300 秒（新建/刷新） | Worker 完成时刻 $T_2 \le T_1 + 300$ |
| 归属元数据（修复前） | `waimao_conflict_owner:{taskId}` | **360 秒** | 任务提交时刻 $T_0$ |
| 归属元数据（修复后） | `waimao_conflict_owner:{taskId}` | **900 秒** | 任务提交时刻 $T_0$ |

**分析结论**：状态键与结果键的 TTL 在 `pending → processing → done` 三阶段分段刷新，理论最大有效读取窗口为 $300 + 300 + 300 = 900$ 秒。原 360 秒归属 TTL 在队列排队或查询耗时超过 60 秒后，可能出现**结果键仍在有效期、但归属键已先过期**，导致合法提交人被 `getConflictResult()` 误拒。本次将 `PhonePrivacyService::CONFLICT_OWNER_TTL` 调整为 **900 秒**，既完整覆盖正常任务的可读取生命周期，又保持有限 TTL（非永久键），且不改动 `conflict_worker.php`。

---

## 12. 冲突结果当前负责人处理（P1-4）

审计并修复 `PhonePrivacyService::maskConflictResultList()`：

- **修复前缺陷**：当冲突结果行缺少 `id`、或客户已被删除/不存在于 `$ownerMap` 时，代码直接沿用 Redis 结果快照里的旧 `pr_user_id` 和 `status` 进行权限判定，存在**过期负责人越权看完整号**风险；且未覆盖 `phone` 别名字段。
- **修复后行为**：
  1. 每行初始化隔离的 `$judgeRow = ['pr_user_id' => 0, 'status' => '']`，**仅当 `crm_leads` 数据库实时查到对应客户记录时**，才使用 DB 中的当前 `pr_user_id` 和 `status` 进行判定，绝不信任 Redis 缓存中的旧负责人字段。
  2. 在 `canViewFullClientPhone()` 中明确将公海状态 `status === '3'` 判定为不可按个人负责人放行（即使公海记录残留旧 `pr_user_id`）。
  3. 脱敏字段补齐为 `['phone', 'main_phone', 'assist_phone', 'aux_phone', 'matched_contact']` 及 `repeat_info`，并 `unset($copy['vdigits'], $copy['contact_value'])`。
  4. `admin` 与 `李营(395)` 特殊权限仍按既定规则正常生效。
- 经 `A34` / `A35` 实测（事务回滚）：客户负责人转移、客户不存在、ID 为 0、公海保留旧负责人 4 种场景全部准确按最新 DB 状态脱敏，普通员工零泄露。

---

## 13. 发货嵌套输出及快照审计（P1-5）

### 13.1 全链路输出追踪（源码证据）

对 `Ship.php`、`ShippingApplyService.php`、`ShippingApplyRoundSnapshotService.php` 执行全量搜索与链路追踪：

1. **浏览器侧 4 个读取接口**：`getOrderDetailForApply`（新建发货订单详情）、`getDraftForEdit`（发货草稿）、`getRejectedApplyForEdit`（审核驳回编辑）、`getApplyDetailForView`（发货详情与审批回放），全部经过 `Ship::maskShippingOutput()`。
2. **轮次快照 `crm_shipping_apply_round_snapshot.header_json`**：全局搜索确认 `header_json` 仅用于服务端内部不可变快照一致性校验、幂等证据评估（`evaluateSubmitSnapshotEvidence`）与财务闸门比对，**从未在任何控制器接口中直接返回给浏览器**（`Ship.php` 中对 `header_json` 与 `crm_shipping_apply_round_snapshot` 的引用为 0）。因此**无须修改数据库内保存的原始发货快照**，也不新增多余快照改写。
3. **补齐细项**：审计测试 `A36` 发现 `PhonePrivacyService::maskShippingHeader()` 原字段列表包含 `customer_phone`、`receiver_phone`、`default_receiver_phone`、`contact`，漏了 `cphone`；已补充 `'cphone'`，实现所有层级订单/发货电话字段全覆盖。

### 13.2 非订单负责人新建发货收货号码业务影响记录（保持既有规则不放开）

继续严格执行用户已确认规则：发货 `customer_phone` 与 `receiver_phone` 均按关联正式订单 `pr_user_id` 判定。非订单负责人（如协同人/代申请角色）新建发货申请时无法填写不同于原订单联系人的新收货电话（服务端强制回落为原订单真实 `contact`）。该业务影响继续作为人工验收确认项记录，本次未擅自放开权限。

---

## 14. 发货提交及幂等机制回归（P1-5）

对 `ShippingApplyService::resolveProtectedReceiverPhone()` 全部 5 处调用点逐一审查，发现并修复了 **3 处真实缺陷**：

1. **`saveDraft()` 原第 694 行（严重）**：在加载 `$existingApply` 之前就先调用了一次 `resolveProtectedReceiverPhone($receiverPhone, $order, null)`，把 `$receiverPhone` 覆写成了 `$order['contact']`，导致第 724 行传入 `$existingApply` 时已经丢失原始意图，**会意外覆盖已有草稿中不同于订单电话的真实自定义收货电话**。本次已删除第 694 行过早调用，仅保留持锁加载 `$existingApply` 后的统一调用。
2. **`executeSubmitApplyInTransaction()` 原第 5954 行（严重）**：保存 `$mainData['receiver_phone']` 时误传 `isset($apply) ? $apply : null`，但该函数内锁定草稿的变量名为 **`$existingApply`**（`$apply` 未定义，恒为 `null`），同样会在草稿正式提交时把原有独立收货电话覆盖为 `$order['contact']`。本次已修正为 `$existingApply ?: null`。
3. **`validateSubmitPayloadForCommit()` / `validateSubmitPayload()`**：将已锁定的 `$order` 通过 `$strictContext['order']` 传入校验器，避免事务内重复无锁读表；并在查询 `$existingApplyForPhone` 时补充 `->where('order_id', $orderId)`，防止跨订单 `apply_id` 混用。
4. **幂等与哈希验证（`A38` / `A39` PASS）**：确认 `parseSubmitBusinessIntentForHash()` 与 `computeSubmitPayloadHash()` 对相同脱敏入参生成完全一致的确定性 `submit_payload_hash`；服务端写库和写 Round 1 快照时落盘的是还原后的真实号码（不含 `*`），重复提交幂等重放与快照哈希校验均保持正常。

---

## 15. 测试身份注入方法安全处理（P1-6）

对 `PhonePrivacyService::useIdentityForTest()` 实施双层隔离：

1. **入口硬阻断**：仅允许 `PHP_SAPI === 'cli' || PHP_SAPI === 'phpdbg'` 调用；任何 Web SAPI（FPM / Apache / CGI 等）下调用直接抛出 `\RuntimeException('PhonePrivacyService::useIdentityForTest() is only allowed in CLI test environment.')`。
2. **消费端双重校验**：`currentIdentity()` 仅在 `(PHP_SAPI === 'cli' || PHP_SAPI === 'phpdbg') && self::$testIdentity !== null` 时才读取 `$testIdentity`，绝不允许 Web 请求或任何请求参数注入测试身份。
3. 现有 CLI 测试脚本（`runtime/phone_privacy_phase2_test.php`、`runtime/phone_privacy_phase2_audit_test.php`）均可正常、安全运行。

---

## 16. Session 身份校验复核（P1-6）

审计 `PhonePrivacyService::currentIdentity()` 与 `normalizeIdentity()` 发现并修复了一处关键身份校验绕过：

- **修复前缺陷**：原第 104 行条件为 `if ($sessionUsername !== '' && $dbUsername !== '' && $sessionUsername !== $dbUsername)`，当 `Session::get('username')` 为空字符串 `''` 时会**跳过用户名一致性校验**，仅凭 `aid` 就授予完整电话号码权限。
- **修复后规则**：
  - `currentIdentity()` 改为 `if ($sessionUsername === '' || $dbUsername === '' || $sessionUsername !== $dbUsername)`，任一为空或不完全一致均判定 `valid = false`，默认不授予完整号码权限。
  - `normalizeIdentity()` 严格要求 `valid === true && admin_id > 0 && is_open === 1 && username !== ''`。
  - 缓存键包含 `session_id() . '|' . $sessionAid . '|' . $sessionUsername`，避免跨请求身份污染且不引入逐行查库。
- 经 `A30` / `A40` 实测验证：空 `username`、伪造错误 `username` 均被拒绝，真实一致 Session 正常放行。

---

## 17. `Common.php` 缓存响应头影响分析（P1-6）

审计 `application/admin/controller/Common.php` 中新增的全局 `PhonePrivacyService::applyPrivateNoStoreHeaders()`（输出 `Cache-Control: private, no-store, no-cache, must-revalidate`、`Pragma: no-cache`）：

- **合同附件 / 静态文件预览**：位于 `public/uploads/` 由 Web 服务器直接提供，不经过 `Common.php`，零影响。
- **Excel / CSV 导出接口**：经全局搜索 `header('Content-Disposition` / `PhpSpreadsheet` / `php://output` 确认，原有导出接口均在动作内部重新设置 `Content-Type`、`Content-Disposition` 或 `Cache-Control`（且如 `SupplyChain.php` 原先即使用 `Cache-Control: private, no-store`），`private, no-store` 不影响现代浏览器下载与附件预览，反而能防止敏感导出文件被共享代理或浏览器本地磁盘缓存。
- **结论**：无须缩小范围，保持 `Common.php` 原样不修改。

---

## 18. 数据库号码完整性基准及对比（P1-7）

### 18.1 历史证据限制说明（如实披露）

经核查原第二阶段脚本 `runtime/phone_privacy_baseline.php` 与 `runtime/phone_privacy_phase2_test.php` 确认：

1. 本地 MySQL `@@group_concat_max_len` 实际值为 **`1024` 字节**，原脚本使用 `MD5(GROUP_CONCAT(...))` 计算哈希时，对 `crm_contacts`（实际 23,812 字节）与 `crm_client_order`（实际 8,436 字节）发生了截断，仅覆盖前 1024 字节。
2. 磁盘上未留存第二阶段实施之前的原始哈希基准快照文件，因此**客观上无法用密码学摘要事后证明第二阶段历史改动前后全表每个字节均未变化**（仅能确认当前各表记录数一致且含 `*` 号数量为 `0`）。本报告绝不编造历史实施前摘要，特此明示该证据限制。

### 18.2 本次补充修复前后无截断 SHA-256 基准对比

本次新建 `runtime/phone_privacy_phase2_audit_baseline.php`，在 PHP 侧按 `id ASC` 全量流式读取各目标表全部相关字段计算 SHA-256（无 1024 字节截断，不输出任何真实号码），分别在**本次修复前**（`before.json`）与**全部修复及测试完成后**（`after.json`）采集比对：

| 表名 | 校验字段范围（按 `id ASC`） | 记录数 | 含 `*` 数 | 字节数 | 修复前 SHA-256 | 修复后 SHA-256 | 一致性 |
|---|---|---|---|---|---|---|---|
| `crm_contacts` | `id, leads_id, contact_type, contact_value, vdigits, is_delete` | 225 | 0 | 23812 | `f92ba4c25dad91bebf644ad084fe7049037f068192f04c59c8432c5472e0edd3` | `f92ba4c25dad91bebf644ad084fe7049037f068192f04c59c8432c5472e0edd3` | **100% 一致** |
| `crm_client_order` | `id, contact, cphone` | 198 | 0 | 8436 | `346b71e0e81815694ebd6ade06580f51dca44317ea2b89ebb49fcec5b129be54` | `346b71e0e81815694ebd6ade06580f51dca44317ea2b89ebb49fcec5b129be54` | **100% 一致** |
| `crm_client_history_order` | `id, client_phone` | 16 | 0 | 567 | `0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` | `0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` | **100% 一致** |
| `crm_shipping_apply` | `id, customer_phone, receiver_phone` | 11 | 0 | 739 | `7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` | `7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` | **100% 一致** |
| `crm_shipping_apply_round_snapshot` | `id, header_json` | 4 | 0 | 3655 | `61cbf3d7b8935e81e7dfb22bd0383375f4407285a9f346b28257914d6052537b` | `61cbf3d7b8935e81e7dfb22bd0383375f4407285a9f346b28257914d6052537b` | **100% 一致** |

**结论**：本次补充修复及全量测试（含数据库事务回滚模拟）对真实数据库电话数据 **0 修改、0 污染、0 星号写入**。

---

## 19. 本次实际修改文件清单

本次补充修复**新增业务文件 0 个**，在原第二阶段 20 个业务文件范围内**实际修改业务文件 7 个**（另有 1 份独立补充审计报告及 `runtime/` 临时测试脚本）：

1. `application/admin/service/PhonePrivacyService.php`
2. `application/admin/controller/HistoryOrder.php`
3. `application/admin/view/history_order/add.html`
4. `application/admin/view/history_order/edit.html`
5. `application/admin/controller/Client.php`
6. `application/admin/controller/Order.php`
7. `application/admin/service/ShippingApplyService.php`

---

## 20. 每个修改文件的必要性

| 文件路径 | 修改必要性说明 |
|---|---|
| `application/admin/service/PhonePrivacyService.php` | 修复 P0-1 异常/多号码脱敏泄露及 `、` 分隔符；补齐冲突 `phone` 与发货 `cphone` 脱敏；修复 P1-4 归属 TTL(900s)、原子 NX 绑定与 DB 实时负责人判定；修复 P1-6 CLI 测试隔离与空 Session 用户名绕过；扩展 `loadOrderOwnerRow()` 支持来源订单校验 |
| `application/admin/controller/HistoryOrder.php` | 修复 P0-2 `edit()` 非负责人改负责人绕过（事务锁 + 后端拒绝 + 真实员工核验）与 `add()` `from_order_id`/`order_id` 来源订单 IDOR 及受保护号码归属窃取 |
| `application/admin/view/history_order/add.html` | 当关联来源订单号码受保护（`$canEditPhone != 1`）时默认回填并禁用负责人下拉框，避免前端误操作 |
| `application/admin/view/history_order/edit.html` | 当无完整号码权限（`$canEditPhone != 1`）时禁用负责人下拉框，与服务端拒绝规则一致 |
| `application/admin/controller/Client.php` | 修复 P0-3 `edit()` 事务内先锁后判后写并防止并发转移清空 `crm_contacts`；联系人职位更新加 `lock(true)`；修复 P1-4 `conflict()` 有效身份前置校验（移除 `session('aid')` 回退）、`random_bytes(16)` 任务 ID 及入队前归属绑定失败阻断 |
| `application/admin/controller/Order.php` | 修复 P0-3 `edit()` 防御性 `unset($data['pr_user_id'])` 与星号号码阻断，`autosaveDraft()` 事务内补齐 `lock(true)` 归属与号码保护 |
| `application/admin/service/ShippingApplyService.php` | 修复 P1-5 `saveDraft()` 过早传 `null` 及 `executeSubmitApplyInTransaction()` 误传未定义 `$apply` 导致覆盖草稿自定义收货电话的 2 处真实缺陷；传递已锁定 `$order` 并限定 `order_id` 查询 |

---

## 21. 本次实际测试结果（与原 141 项测试清晰分离，绝不重复统计）

为避免与原第二阶段 141 项测试重叠导致总数失真，本次补充测试作为**独立增量测试集**统计：

- **增量自动化测试（`runtime/phone_privacy_phase2_audit_test.php`）**：共 **41 项**
  - **PASS**：41
  - **FAIL**：0
  - **BLOCKED**：0
  - **NOT VERIFIED**：0
  - **N/A**：0
- **增量真实登录 HTTP 端到端业务验证项（因无真实员工密码未执行，严禁模拟冒充）**：共 **8 项**
  - **BLOCKED**：8（详见第 23 节）
- **本次补充测试合计（49 项）**：**PASS 41 / FAIL 0 / BLOCKED 8 / NOT VERIFIED 0 / N/A 0**。

分项明细（41 项自动化全部 PASS）：

| 分组 | 编号范围 | 数量 | 结果 | 覆盖内容 |
|---|---|---|---|---|
| ChatGPT 8 项异常脱敏 | `A01`–`A08` | 8 | 8 PASS | 标准/横杠/空格/+86/固话/双号空格/号+职位/11位数字 |
| 多号码与异常格式组合 | `A09`–`A22` | 14 | 14 PASS | 横杠双号、已脱敏+未脱敏、多+86、手机+固话、HTML换行与`、，；`、短号+职位、异常串、幂等、NULL/空/多层数组、JSON日志、repeat_info |
| 输出副本完整性 | `A23` | 1 | 1 PASS | 列表脱敏不篡改原始输入数组 |
| 历史订单安全 | `A24`–`A26` | 3 | 3 PASS | 真实员工核验、非负责人改归属阻断、来源订单 IDOR 与协同人窃取阻断 |
| 客户/订单/草稿保存顺序 | `A27`–`A29` | 3 | 3 PASS | `Client::edit()` 锁顺序与并发转移不清空联系人、跨客户联系人防伪造、`Order::edit/autosaveDraft` 锁保护 |
| 冲突任务安全与 TTL | `A30`–`A35` | 6 | 6 PASS | 有效身份与空用户名拒绝、`random_bytes(16)` 任务 ID、NX 绑定失败阻断、900s TTL 与本人校验、负责人转移/删除/缺失/公海脱敏 |
| 发货输出/快照/保存/幂等 | `A36`–`A39` | 4 | 4 PASS | 嵌套输出（含 `cphone`）、快照不直出审查、草稿自定义收货号保留与防星号落库、`submit_payload_hash` 幂等确定性 |
| 测试注入隔离与 Session | `A40` | 1 | 1 PASS | `useIdentityForTest()` CLI 强制隔离与 Session 用户名严格比对 |
| 性能与 N+1 检查 | `A41` | 1 | 1 PASS | 50 客户+50 订单额外 SQL=0，20 冲突结果批量 SQL=1（无 N+1） |

附加检查：
- **PHP 语法检查（`php -l`）**：全部 14 个新增/修改 PHP 业务文件 + 测试脚本均 `No syntax errors detected`（**14/14 PASS**）。
- **Git 差异检查（`git diff --check`）**：退出码 `0`。
- **数据库完整性前后 SHA-256 对比**：5/5 表 **100% 一致**。

---

## 22. 原有测试重新执行结果

- 原第二阶段报告基数：**总计 141 项（PASS 85 / FAIL 0 / BLOCKED 48 / NOT VERIFIED 4 / N/A 4）**。
- 本次原样重新执行未修改的原 62 项公共服务自动化脚本（`runtime/phone_privacy_phase2_test.php`）：
  - **结果**：**61 PASS / 1 FAIL / 总计 62**。
  - **唯一 FAIL 项原因说明**：`C01-conflict-owner`（脚本第 233 行硬编码断言 `$ttl <= 360`）。由于本次 P1-4 专项修复将 `PhonePrivacyService::CONFLICT_OWNER_TTL` 从 360 秒合理提升至 **900 秒**以覆盖 `pending(300)+processing(300)+done(300)` 完整生命周期，旧测试脚本的旧上限断言触发失败。遵循执行纪律，本次既不回退安全 TTL 迁就旧测试，也不篡改原第二阶段脚本掩盖差异；新的 900s TTL 与归属校验已在增量测试 `A32`/`A33` 中通过验证。

---

## 23. 未完成的真实登录业务测试（BLOCKED）

因环境缺少真实员工登录密码，严格遵守“不重置员工密码、不新增绕过鉴权接口、不将 CLI 模拟虚报为真实 HTTP 测试”的纪律：

- **沿用原第二阶段真实登录态 BLOCKED 项**：48 项（仍为 BLOCKED）。
- **本次补充审计新增真实登录 HTTP/浏览器验收项（8 项，当前均为 BLOCKED，待人工登录验证）**：
  1. `B01`：真实浏览器登录历史订单创建人（非负责人），验证 `edit.html` 负责人下拉禁用，且手工构造 POST 修改 `pr_user_id=自己` 被服务端拒绝。
  2. `B02`：真实浏览器登录普通员工与协同人，构造 `HistoryOrder/add?from_order_id=<他人订单ID>` 与 POST 提交，验证无关员工被拒、协同人无法将负责人改为自己窃取完整号码。
  3. `B03`：真实浏览器登录原负责人与超管，验证历史订单合法负责人转移后新旧负责人完整号码权限切换正常。
  4. `B04`：真实浏览器双会话并发编辑同一客户并同时转移负责人，验证不清空 `crm_contacts` 且无权限侧无法修改号码。
  5. `B05`：真实浏览器对 `Order/edit`、`Order/autosaveDraft` 提交脱敏星号号码，验证数据库仍保留原真实号码。
  6. `B06`：真实启动 `conflict_worker.php` 与浏览器登录发起查重，验证 32 位 hex `task_id` 正常入队/消费/返回结果，且转移客户后旧负责人结果即时脱敏。
  7. `B07`：真实浏览器以非订单负责人编辑含自定义收货电话的发货草稿并正式提交、重复点击验证幂等重放，确认不覆盖原自定义收货号、不写入 `*`、不破坏快照哈希。
  8. `B08`：真实浏览器验证 Excel 导出、PDF/图片合同附件预览在全局 `Cache-Control: private, no-store` 响应头下功能完全正常。

---

## 24. 剩余 P0 / P1 / P2 风险

- **尚未解决的 P0 风险**：**0 项**（本次复现与审计确认的 3 类 P0 缺陷均已代码级修复并经 CLI 回归验证）。
- **尚未解决的 P1 风险（2 项，均属验收/证据边界，非代码缺陷）**：
  1. **真实登录态 HTTP/浏览器端到端回归尚未执行**（原 48 项 + 新增 8 项 BLOCKED），上线前必须使用真实角色账号完成人工验收。
  2. **第二阶段实施前全表无截断哈希缺失**：原第二阶段因 MySQL `group_concat_max_len=1024` 且未保存前态文件，无法密码学证明第二阶段前后的历史逐字节一致性（本次补充修复前后已 100% SHA-256 证明一致，且当前 5 表含 `*` 数为 0）。
- **尚未解决的 P2 风险（2 项，属既定业务边界记录）**：
  1. **非订单负责人新建发货无法填写不同于原订单联系人的新收货电话**：严格遵循“发货收货电话按关联订单负责人判定”的既有规则，人工验收时需业务方再次确认是否维持现状。
  2. **历史订单编辑页原有角色权限体系边界**：本次严格限制“仅拥有当前历史订单完整号码权限者（当前负责人 / `admin` / `李营`）可变更新负责人”；如业务上存在其他“主管/经理代改下属历史订单负责人但不应看完整号码”的特殊场景，需由业务方在人工验收时明确确认，不得擅自设计新权限体系。

---

## 25. 是否具备下一步人工验收条件

**具备本地人工验收条件。**

理由：
1. 本次确认的全部 P0、P1 代码安全缺陷已完成最小必要修复；
2. 14 个 PHP 业务文件语法检查 100% 通过，41 项补充安全自动化测试 100% 通过，无 N+1 查询，无查重/冲突算法改动；
3. 数据库 5 张核心表修复前后 SHA-256 100% 一致，含 `*` 数为 0。

---

## 26. 正式上线阻塞事项

**当前尚不具备直接正式上线条件**，存在以下上线前必须清零的阻塞项：

1. **必须完成真实登录态人工验收**：需使用超管（`admin`）、特殊权限账号（`李营/395`）、普通业务员（负责人/非负责人/协同人/历史订单创建人）、财务/主管等真实账号，在本地或预发环境逐项验证原 48 项 + 新增 8 项真实 HTTP/浏览器场景（含真实 `conflict_worker.php` 端到端联调与发货提交幂等重放）。
2. **业务规则确认**：确认“非订单负责人新建发货不可另填收货号”及“历史订单负责人变更仅限当前负责人/admin/李营”符合实际日常流转，无业务卡点。
3. **运维前置确认**：正式发布前需清理 `runtime/` 下临时测试脚本与 JSON 文件，并在用户明确授权后再执行 Git 提交、推送与灰度上线。
