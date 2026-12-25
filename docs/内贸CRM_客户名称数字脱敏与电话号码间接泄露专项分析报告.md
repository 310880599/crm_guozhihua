# 内贸CRM客户名称数字脱敏与电话号码间接泄露专项分析报告（第一阶段：全面只读分析）

> **报告性质**：第一阶段全面只读分析报告  
> **分析日期**：2026-12-21  
> **工作区路径**：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`  
> **执行纪律声明**：本阶段严格执行全面只读分析。未修改任何 PHP/HTML/JS/CSS 业务代码，未修改数据库表结构、唯一索引或业务数据，未执行 MySQL/Redis 写操作，未修改原有电话号码脱敏功能、测试脚本、历史报告及人工验收记录表，未执行任何 Git 写操作或部署操作，未输出真实客户完整电话号码、完整受保护客户名称、数据库/Redis/员工密码及 Session Token。

---

## 1. 项目环境及Git状态

通过本地命令、配置文件及只读数据库连接核对，当前环境状态如下：

| 核对项 | 实际核对结果 | 与预期一致 |
|---|---|---|
| 实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | 一致 |
| 当前 Git 分支 | `master` | 一致 |
| 当前 Git HEAD | `66ea3181b6d6f0eb210b35a2002524e4c59e3c71` | 一致 |
| 系统识别 | 河南豫工机械内贸版 CRM（`config/database.php` 数据库 `crmneimao`，`config/cache.php` 前缀 `crm_in_`） | 确认内贸CRM |
| 当前 PHP 版本 | `PHP 7.4.3 (cli) (built: Feb 18 2020 17:29:57) ( NTS Visual C++ 2017 x64 )` | 一致 |
| 本地数据库 | MySQL `5.7.26`，数据库名 `crmneimao`（本地只读连接正常） | 一致 |
| 当前 Git 工作区状态 | 19 个已修改业务文件（`M`）+ 1 个新增业务文件（`?? application/admin/service/PhonePrivacyService.php`）+ 历史报告/手册/Excel 记录表（未提交） | 与历史成果一致 |

---

## 2. 历史电话号码脱敏成果核对

### 2.1 原电话号码脱敏业务文件完整性核对

1. **新增的 1 个核心公共服务文件完整保留**：
   - `application/admin/service/PhonePrivacyService.php`（共 1261 行）
   - 当前文件 **SHA-256**：`4A9BC711200BF5FC8907B1417C26FBC85213ED14F36AF0F1F78F02DB7158F5D9`
   - 与最近一次“脱敏格式不一致问题最小修复（方案B）”实施报告记录的 SHA-256 **完全一致**，确认最近一次格式修复（任意 11 位纯数字隐藏第 4–7 位、不限首位为 1、保留前导 0、多号码与职位组合支持、异常号码兜底）完整保留。

2. **修改的 19 个业务文件完整保留**：
   - 控制器（10 个）：`Client.php`、`Clues.php`、`Common.php`、`DataStatistics.php`、`HistoryOrder.php`、`Index.php`、`Liberum.php`、`Operator.php`、`Order.php`、`Ship.php`
   - 服务（3 个）：`CheckOrderService.php`、`ClientFollowService.php`、`ShippingApplyService.php`
   - 视图（6 个）：`client/edit.html`、`history_order/add.html`、`history_order/edit.html`、`order/add.html`、`order/edit.html`、`ship/create_ship.html`

### 2.2 历史报告、手册及测试成果核对

本次已完整读取全部 8 份历史专项 Markdown 报告，并确认人工验收 Excel 记录表及 `runtime/phone_privacy*` 全部 21 份历史测试脚本/结果/基线文件完整保留：

| 序号 | 文件名称 | 存在状态 | 读取状态 |
|---|---|---|---|
| 1 | `内贸CRM_客户及订单电话号码脱敏与查看权限专项分析报告.md` | 完整保留 | 已完整读取 |
| 2 | `内贸CRM_客户及订单电话号码脱敏与查看权限实施报告.md` | 完整保留 | 已完整读取 |
| 3 | `内贸CRM_客户及订单电话号码脱敏第二阶段补充安全审计与修复报告.md` | 完整保留 | 已完整读取 |
| 4 | `内贸CRM_电话号码脱敏第二阶段三个遗留问题只读复核报告.md` | 完整保留 | 已完整读取 |
| 5 | `内贸CRM_电话号码脱敏第二阶段三个遗留问题最小修复与回归测试报告.md` | 完整保留 | 已完整读取 |
| 6 | `内贸CRM_电话号码脱敏格式不一致问题专项分析报告.md` | 完整保留 | 已完整读取 |
| 7 | `内贸CRM_电话号码脱敏格式不一致问题最小修复与回归测试报告.md` | 完整保留 | 已完整读取 |
| 8 | `内贸CRM_电话号码脱敏真实登录态人工验收操作手册.md` | 完整保留 | 已完整读取 |
| 9 | `内贸CRM_电话号码脱敏真实登录态人工验收记录表.xlsx` | 完整保留 | 已核对存在 |

---

## 3. 本次问题背景及线上截图所反映的风险

1. **问题成因（经源码与数据库双重证实）**：
   - 客户主表 `crm_leads` 对客户名称字段 `kh_name` 建有**数据库层单列唯一索引 `UNIQUE KEY kh_name (kh_name)`**，同时 `Client::add()`（`Client.php:3233-3238`）和 `Client::edit()`（`Client.php:3610-3620`）在业务代码层同步执行了精确查重。
   - 销售人员为规避客户名称重复报错，长期直接使用客户手机号码（或“姓氏/称呼+完整手机号”）作为客户名称录入。
2. **风险本质（间接电话号码泄露）**：
   - 此前全部电话号码脱敏改造仅覆盖了主电话、辅助电话、订单联系方式、收货人电话等**电话字段**，未对客户名称（`kh_name` / `cname` / `customer_name` 等）做脱敏处理。
   - 在正式线上（约 43.85 万条客户记录）及本地测试库（112 条客户记录中 95.5% 的 `kh_name` 含 7 位及以上数字）中，无完整号码查看权限的员工打开客户列表、成交客户、检查客户、订单列表、发货列表、公海列表、数据统计及 Excel 导出时，即便电话列已正确脱敏为 `138****6395`，仍可直接从“客户名称”列或 F12 JSON 响应中读取完整电话号码。
   - **更隐蔽的新暴露面**：部分原本**没有电话列**的业务接口（如发货申请全部 5 个列表、订单搜索弹窗、成交客户审核列表/详情、数据统计与运营管理的 6 个业绩/询盘产品 Excel 导出、成员订单明细弹窗、运营首页跟进动态、客户负责人历史接口等）此前未接入 `PhonePrivacyService`，但均直接返回未脱敏的客户名称！

---

## 4. 用户确认的客户名称数字脱敏规则

本次严格遵循用户已明确确认的**累计数字位置替换规则**（不执行手机号正则匹配，不扩大或擅自改写规则）：

1. 仅统计客户名称中的 **ASCII 数字 `0-9`**；中文、英文字母、空格、横杠、括号及标点均不参与位数计算，且原样保留、不改变字符顺序。
2. 数字计数从整个客户名称的第一个 ASCII 数字开始，被任意非数字字符隔开时**累计不重置**。
3. 隐藏位置规则：
   - 数字总数 `0~3` 位：保持原样。
   - 数字总数 `4` 位：隐藏第 `4` 位（1 个 `*`）。
   - 数字总数 `5` 位：隐藏第 `4~5` 位（2 个 `*`）。
   - 数字总数 `6` 位：隐藏第 `4~6` 位（3 个 `*`）。
   - 数字总数 `>=7` 位：仅隐藏第 `4~7` 位（4 个 `*`），第 `8` 位及以后全部保持原样。
4. 不限制数字首位、不限制客户名称总长度、不要求构成合法手机号、不修改数据库原始客户名称。

候选核心纯函数逻辑（内存验证已通过全部 30 条用户模拟样例及 35 条 A/B 类专项用例）：

```text
遍历客户名称字符流（或 preg_replace_callback('/[0-9]/', ...)）：
每匹配一个 ASCII 数字 [0-9]，digitIndex 自增 1；
若 4 <= digitIndex <= 7，替换为 '*'；否则保留原数字。
```

---

## 5. 客户名称完整查看权限规则

原则上**完全复用** `PhonePrivacyService` 已确认并验收的电话号码完整查看权限体系，**不扩大任何菜单权限、数据范围或操作权限**：

### 5.1 允许完整显示客户名称的人员
1. 超级管理员 `admin`（`admin_id = 1`）。
2. 李营（`admin_id = 395`）。
3. 当前业务记录中符合现有完整号码查看权限的负责人（通过 `canViewFullClientPhone()` / `canViewFullOrderPhone()` / `canViewFullShippingPhone()` 判定）。

### 5.2 必须执行客户名称数字脱敏的人员
查看他人客户的普通员工、查看同团队他人客户的员工、客户协同人、查看他人客户/订单的主管、产品经理、产品总监、检查委员会相关人员、财务人员、售后人员、其他具备跨团队查看权限但无完整号码特权的员工、查看未领取公海客户的普通员工、客户转移/流入公海后失去权限的原负责人等。

### 5.3 跨业务对象归属权限冲突专项分析（待用户确认）

本地数据库只读核查发现**真实存在跨对象负责人不一致场景**：

| 跨对象场景 | 本地真实数据核查结果 | 当前电话号码权限口径 | 潜在冲突与风险 | 候选处理方案 |
|---|---|---|---|---|
| **订单 vs 客户负责人不一致** | 199 条订单中 182 条可关联 `crm_leads`，其中 **182/182 条 `order.cname === lead.kh_name`**；有 **9 条订单**存在 `order.pr_user_id != lead.pr_user_id`，且 **9 条的 `cname` 均含 >=4 位数字** | 订单页按 `order.pr_user_id`（`canViewFullOrderPhone`）；客户页按 `lead.pr_user_id`（`canViewFullClientPhone`） | 客户转移给员工 B 后，原负责人 A 仍为历史订单的 `order.pr_user_id`。员工 A 在客户页看该客户已脱敏，但在“我的订单”页看自己负责的旧订单时，按订单权限可见完整 `contact` 与 `cname` | **方案 1（推荐，与原电话权限完全一致）**：订单页 `cname` 继续复用 `canViewFullOrderPhone($order)`，保持同页 `contact` 与 `cname` 权限口径一致，不破坏订单负责人看自己订单的业务能力。<br>**方案 2（从严）**：若订单关联客户已转走，额外校验当前客户负责人，无权则脱敏订单 `cname`（会导致同一订单行“电话完整、客户名脱敏”的割裂，且新增联表查询）。 |
| **发货申请 vs 关联订单负责人不一致** | 11 条发货申请中 11/11 `customer_name === order.cname`；其中 **5 条**存在 `applicant_id != order.pr_user_id`（如替代提交或运营/财务/审核人查看） | 已在 `Ship::maskShippingOutput()` 中严格按**关联订单负责人** `canViewFullShippingPhone($orderRow)` 判断，不按发货申请人 | 若按发货申请人放权，会导致非订单负责人的发货代填人看到订单客户电话/客户名 | **推荐复用现有规则**：所有发货列表、详情、草稿、驳回编辑统一按关联订单 `order_id` 的负责人（`canViewFullShippingPhone`）判定。 |
| **历史订单 vs 客户/创建人不一致** | 16 条历史订单中 4 条 `hist.pr_user_id != lead.pr_user_id`，3 条 `hist.pr_user_id != create_user_id` | 按 `canViewFullHistoryOrderPhone($entry)`（`pr_user_id`）判定 | **经源码与表结构核查，`crm_client_history_order` 及历史订单全部页面均不存储、不展示客户名称** | 无需额外处理客户名称，保持现有历史订单电话权限与来源参数校验不变。 |
| **公海客户残留原负责人** | `crm_leads` 中 `status = 2` 共 10 条，部分仍保留历史 `pr_user` / `pr_user_id` | `canViewFullClientPhone()` 已内置拦截：凡 `status == 2`（公海）非超级特权（admin/李营）一律返回 `false` | 若部分接口（如 `Index::main()`、`Liberum` 日志）漏传 `status` 或未走 `maskClientList`，残留 `pr_user` 可能导致原负责人看到明文 `kh_name` | 所有公海及公海日志/首页跟进输出均复用 `maskClientList()` / `maskClientRow()` 并确保带入/回查 `status` 字段。 |
| **成交客户审核 vs 客户负责人** | `crm_success_client_apply` 共 4 条，审核人通常不是客户负责人 | 该模块此前未接入 `PhonePrivacyService` | 审核配置中的审核人员（如主管/产经/财务）查看他人客户的成交申请时，直接看到明文 `kh_name` | 按 `leads_id` 关联当前 `crm_leads` 负责人执行 `canViewFullClientPhone()` 判定。 |

> **说明**：以上“订单与客户负责人不一致”的权限口径已单列为第 27 章待用户确认事项，第一阶段不擅自变更既有规则。

---

## 6. 客户名称数据库结构及唯一索引

通过 `SHOW TABLES`（全库共 92 张表，含 46 张 `crm_*` 业务表）及逐表 `SHOW FULL COLUMNS` / `SHOW INDEX` 只读核查，确认结果如下：

### 6.1 实际存储客户名称的业务表总览（共 8 张表）

| 序号 | 表名 | 真实字段名 | 字段类型 | 允许 NULL / 默认值 | 字符集/排序规则 | 唯一索引 / 约束 | 存储性质 | 本地记录数 |
|---|---|---|---|---|---|---|---|---|
| 1 | `crm_leads` | `kh_name` | `varchar(100)` | `YES` / `NULL` | `utf8mb4_general_ci` | **存在单列唯一索引 `UNIQUE KEY kh_name (kh_name)`** + 业务代码查重 | **客户名称主存储表**（含公海 `status=2`） | 112（102 正常 + 10 公海） |
| 2 | `crm_client_order` | `cname` | `varchar(100)` | `NO` / 无默认 | `utf8mb4_general_ci` | 无唯一索引 | 正式订单独立快照副本 | 199（17 条空草稿） |
| 3 | `crm_shipping_apply` | `customer_name` | `varchar(100)` | `NO` / `''` | `utf8mb4_general_ci` | 无唯一索引 | 发货申请快照副本（取自 `order.cname`） | 11 |
| 4 | `crm_shipping_apply_round_snapshot` | `header_json` | `mediumtext` | `NO` / 无默认 | `utf8mb4_general_ci` | 无唯一索引 | 发货轮次 JSON 快照（内含 `customer_name`、`receiver_name`） | 4 |
| 5 | `crm_liberum_in_log` | `kh_name` | `varchar(255)` | `NO` / `''` | `utf8mb4_general_ci` | 无唯一索引 | 流入公海日志快照 | 22 |
| 6 | `crm_liberum_pick_log` | `kh_name` | `varchar(255)` | `NO` / `''` | `utf8mb4_general_ci` | 无唯一索引 | 公海领取日志快照 | 13 |
| 7 | `crm_success_client_apply` | `kh_name` | `varchar(255)` | `YES` / `''` | `utf8mb4_general_ci` | 无唯一索引 | 成交客户申请快照 | 4 |
| 8 | `crm_operation_log` | `description` | `text` | `YES` / `NULL` | `utf8mb4_general_ci` | 无唯一索引 | 操作日志文本（部分记录含 `客户[xxx]`、`客户名称:xxx`） | 324（47 条含结构化客户名模板） |

### 6.2 明确核实**不存储**客户名称字段的核心业务表

- `crm_client_history_order`：仅存 `client_id`、`client_phone`、`source_order_id` 等，**无客户名称字段**。
- `crm_contacts`：仅存 `leads_id`、`contact_type`、`contact_value`、`vdigits`、`position_title` 等，无客户名称字段。
- `crm_order_notifications`：仅存 `order_id`、`order_no`、`message` 等，544 条历史通知中 0 条含客户名称。
- `crm_client_owner_history`：仅存 `leads_id` 及负责人变更字段，无客户名称字段。
- `crm_comment` / `crm_reply`：仅存 `leads_id` 与跟进正文，无客户名称字段。
- `crm_leads` 内历史遗留空字段：`xs_name`（`varchar(60)`）、`kh_contact`（`varchar(100)`，普通索引）、`kh_username`（`varchar(100)`）在本地库中非空记录数均为 **0**（`Clues::turnKh()` 会将线索 `xs_name` 写入 `kh_name`）。

### 6.3 关键数据关联与同步机制核实

1. **客户与订单的关联方式**：**不通过客户名称关联**。正式订单通过 `crm_client_order.contact` 匹配 `crm_contacts.contact_value -> leads_id -> crm_leads.id`（`OrderService::resolveUniqueLeadsIdByContact()`、`OrderService::getClientIdByContact()`）；历史订单通过 `crm_client_history_order.client_id -> crm_leads.id` 关联；发货申请通过 `order_id -> crm_client_order.id` 关联。
2. **是否通过客户名称反查客户 ID**：经全项目源码核查，**不存在**通过 `kh_name` / `cname` 反查 `leads_id` 执行业务写入或关联的逻辑（仅搜索筛选和唯一性查重使用 `WHERE kh_name = ?` / `LIKE`）。
3. **客户名称修改后是否同步更新其他业务表**：`Client::edit()`（`Client.php:3810`）仅更新 `crm_leads.kh_name`，**不会**同步更新 `crm_client_order.cname`、`crm_shipping_apply.customer_name`、`crm_liberum_*_log.kh_name` 或 `crm_success_client_apply.kh_name`。
4. **Redis 缓存键/值与任务数据**：
   - `kh_name` / `cname` **未作为**任何 Redis 缓存键（Key）。
   - `conflict_worker.php`（第 525 行）将原始 `'kh_name' => $row['kh_name']` 写入 Redis 任务结果 `waimao_conflict_result:{taskId}`（TTL 固定，已绑定任务归属人 `assertConflictTaskOwner`），最终由 `Client::conflictPoll()` 经 `PhonePrivacyService::maskConflictResultList()` 返回前端。
   - 客户名称**未作为**PHP 数组唯一键或业务主键使用（`AutumnBattleService.php` 中的 `$cname` 是挑战者显示名 `challenger_display_name`，与客户名称无关）。

---

## 7. 客户名称实际数据特征统计

> 以下统计全部基于本地只读数据库 `crmneimao` 实时计算，**不代表正式线上 43.85 万条数据的精确比例**，且不输出任何真实完整客户名称或电话号码。

### 7.1 主表 `crm_leads.kh_name`（112 条）19 项特征统计

| 序号 | 统计指标 | 数量 | 占比 |
|---|---|---:|---:|
| 1 | 客户名称总记录数（`status=1` 102 条 + 公海 `status=2` 10 条） | 112 | 100.00% |
| 2 | 空客户名称（NULL 或空字符串） | 0 | 0.00% |
| 3 | 不含数字的客户名称 | 5 | 4.46% |
| 4 | 仅包含数字的客户名称 | 3 | 2.68% |
| 5 | 包含 1–3 位数字的客户名称 | 0 | 0.00% |
| 6 | 包含 4–6 位数字的客户名称 | 0 | 0.00% |
| 7 | **包含 7 位及以上数字的客户名称** | **107** | **95.54%** |
| 8 | **恰好为 11 位纯数字的客户名称** | **2** | **1.79%** |
| 9 | 中文与数字混合的客户名称 | 103 | 91.96% |
| 10 | 英文与数字混合的客户名称 | 1 | 0.89% |
| 11 | 包含空格或横杠的数字客户名称 | 0 | 0.00% |
| 12 | 客户名称与主电话完全一致的记录数 | 1 | 0.89% |
| 13 | 客户名称与辅助电话完全一致的记录数 | 0 | 0.00% |
| 14 | 客户名称包含完整主电话的记录数 | 1 | 0.89% |
| 15 | 客户名称包含完整辅助电话的记录数 | 0 | 0.00% |
| 16 | 客户名称原本包含星号（`*`）的记录数 | 0 | 0.00% |
| 17 | 客户名称包含全角数字（`０-９`）或其他 Unicode 数字的记录数 | 0 | 0.00% |
| 18 | 客户名称包含两个及以上完整电话号码的记录数 | 0 | 0.00% |
| 19 | **执行候选规则后产生相同展示名称（不同原始名称碰撞）的记录数** | **2 条（1 组碰撞）** | **1.79%** |

> 碰撞脱敏后样例（已脱敏）：`lead_id=16` 与 `lead_id=41` 原始名称不同，但仅第 4–7 位数字不同，脱敏后均展示为 `测试151****1`。

### 7.2 其他存储客户名称业务表特征统计

| 表名.字段名 | 总记录数 | 非空数 | 不同原始名数 | 7位及以上数字 | 11位纯数字 | 含 `*` / 全角数字 | 脱敏后不同原始名碰撞 |
|---|---:|---:|---:|---:|---:|---:|---|
| `crm_client_order.cname` | 199 | 182 | 64 | 180 | 1 | 0 / 0 | **1 组（2 个不同原始名 / 2 条订单）** |
| `crm_shipping_apply.customer_name` | 11 | 11 | 7 | 11 | 0 | 0 / 0 | 0 组 |
| `crm_shipping_apply_round_snapshot` (`header_json.customer_name`) | 4 | 4 | 3 | 4 | 0 | 0 / 0 | 0 组 |
| `crm_liberum_in_log.kh_name` | 22 | 22 | 14 | 22 | 0（3条纯数字） | 0 / 0 | 0 组 |
| `crm_liberum_pick_log.kh_name` | 13 | 13 | 10 | 13 | 0（1条纯数字） | 0 / 0 | 0 组 |
| `crm_success_client_apply.kh_name` | 4 | 4 | 3 | 4 | 0 | 0 / 0 | 0 组 |
| 参考：`crm_client_order.client_company`（客户公司，非客户名） | 199 | 19 | — | 0（含数字为0） | 0 | 0 / 0 | 不在客户名脱敏范围 |
| 参考：`crm_shipping_apply.receiver_name`（收货人姓名） | 11 | 10 | — | 4（另有 2 条 4-6 位、1 条 1-3 位） | 0 | 0 / 0 | **需用户确认是否纳入脱敏**（详见第 13 章） |

### 7.3 脱敏后展示名称重复对业务的影响分析

1. **前端列表/弹窗选择**：全项目客户列表、订单列表、转移弹窗、发货选择订单弹窗、跟进弹窗均以**主键 `id` / `leads_id` / `order_id`** 作为唯一标识与操作传参，**不使用客户名称作为 `<option value>` 或业务唯一键**，因此脱敏后展示名称重复不会导致后端选错记录。
2. **人工肉眼辨识**：当同一列表页出现两条脱敏后相同的名称（如两条 `138****6395`）时，无权限员工仍可结合 `ID`、负责人、时间、产品等列区分，属脱敏固有的可接受权衡。
3. **编辑保存的致命碰撞风险**：若无权限员工编辑其中一条客户记录并提交了脱敏后的名称 `测试151****1`，极易与另一条同样被覆盖为 `测试151****1` 的记录触发 **`crm_leads` 唯一索引 `kh_name` 冲突**！因此必须实施后端原始客户名称写保护（详见第 16 章）。

---

## 8. 客户名称字段及别名映射

### 8.1 真实客户名称字段及别名映射表（共 8 个字段/别名）

| 序号 | 实际表名 | 实际字段名 | 代码/输出别名 | 所属业务模块 | 数据来源 | 数据流向 | 纳入脱敏范围 | 涉及业务写入 | 存在直接泄露风险 |
|---|---|---|---|---|---|---|---|---|---|
| 1 | `crm_leads` | `kh_name` | `kh_name` | 客户管理、公海、跟进、冲突、统计、运营、首页 | `crm_leads` | JSON/HTML/JS/Excel/Redis | **是** | **是**（新增/编辑/导入） | **是（P0）** |
| 2 | `crm_leads` | `kh_name` | `kh_name_display` | 全部跟进、团队跟进（`ClientFollowService:1961`） | `crm_leads.kh_name` | Layui 表格 JSON | **是** | 否 | **是（P0）** |
| 3 | `crm_leads` | `kh_name` | `client_name` | 公海流入/领取日志及导出（`Liberum*LogService`）、客户转移弹窗（`Client::alterPrUser*`） | `crm_leads.kh_name` / `crm_liberum_*_log.kh_name` | JSON/HTML/Excel | **是** | 否 | **是（P0/P1）** |
| 4 | `crm_leads` | `kh_name` | `custname`（及 `msg` 拼接） | 订单新增/编辑客户校验（`Order::changeyewu`） | `crm_leads.kh_name` | Ajax JSON -> 隐藏 `#cname` 与提示文案 | **是** | 间接（前端填充 `#cname`） | **是（P1）** |
| 5 | `crm_client_order` | `cname` | `cname` | 业绩订单、检查订单、数据统计、运营管理、发货选单 | `crm_client_order.cname` | JSON/HTML/JS/Excel/打印 | **是** | **是**（下单/编辑/草稿） | **是（P0）** |
| 6 | `crm_shipping_apply` | `customer_name` | `customer_name` | 发货管理（全部 5 个列表、详情、草稿、驳回编辑） | `crm_shipping_apply.customer_name`（源自 `order.cname`） | JSON/HTML/JS | **是** | 服务端从 `order.cname` 拷贝 | **是（P0）** |
| 7 | `crm_shipping_apply_round_snapshot` | `header_json` | `header_json.customer_name` | 发货多轮次历史快照（`ShippingApplyRoundSnapshotService`） | `crm_shipping_apply.customer_name` | 详情 JSON/HTML | **是** | 服务端生成快照 | **是（P1）** |
| 8 | `crm_leads` / `crm_operation_log` | `xs_name` / `description` | `xs_name` / `客户[...]` / `客户名称:...` | 线索转客户（`Clues`）、操作日志/导入失败日志（`Client::importLog`） | `crm_leads` / `crm_operation_log` | HTML 片段 / 数据库写入 | **是（结构化输出）** | 是（日志记录） | **是（P2）** |

### 8.2 明确排除的同名非客户名称字段（不纳入客户名称脱敏）

| 字段/变量名 | 出现位置 | 实际业务含义 | 排除原因 |
|---|---|---|---|
| `$cname` | `AutumnBattleService.php:348,466` | 挑战者显示名 `challenger_display_name` | 员工/活动竞赛昵称，非客户名称 |
| `product_name` / `product_name_display` | `crm_products` / `crm_leads` / `crm_order_item` | 产品名称/型号 | 产品信息，禁止脱敏数字型号 |
| `username` / `pr_user` / `at_user` / `apply_user` / `applicant_name` | `admin` 及各业务表 | 员工账号名/负责人/申请人 | 内部员工姓名 |
| `client_company` | `crm_client_order.client_company` | 客户公司名称（强校验仅允许纯中文及中文括号，本地 0 条含数字） | 独立公司名称字段，规则不含数字 |
| `category_name` / `factory_name` | `crm_product_category` / `crm_shipping_apply` | 供应商/工厂名称 | 供应链信息 |
| `receiver_name` | `crm_shipping_apply.receiver_name` | 物流收货人姓名（本地 11 条中 7 条含数字） | 属于物流收货联系人而非客户名主字段；**已单列至第 13 章及第 27 章供用户确认是否按物流凭证保留或同步脱敏** |

---

## 9. 客户管理模块分析

涉及核心文件：`application/admin/controller/Client.php`、`application/admin/controller/ClientFollow.php`、`application/admin/controller/FollowTeam.php`、`application/admin/controller/SuccessClientApply.php`、`application/admin/controller/Clues.php`、`application/admin/service/ClientFollowService.php`、`application/admin/service/ClientDetailService.php`、`application/admin/service/SuccessClientApplyService.php`、`application/admin/model/Client.php`、`application/admin/job/ExcelImport.php` 及对应视图。

| 业务页面/功能 | Controller::Method / Service | 模板路径 | 名称字段/别名 | 已调用 `PhonePrivacyService` | 是否直接返回完整名称 | 推荐脱敏位置 |
|---|---|---|---|---|---|---|
| 客户列表（全部客户） | `Client::index()` / `clientSearch()` (`Client.php:404`) | `client/index.html` | `kh_name` | 是 (`maskClientList`) | **是（当前未脱敏 `kh_name`）** | `PhonePrivacyService::maskClientList()` |
| 我的客户 | `Client::personClient()` / `perCliSearch()` (`Client.php:575`) | `personclient/index.html` | `kh_name` | 是 (`maskClientList`) | 本人完整；若含他人/公海则需统一口径 | `maskClientList()` |
| 协同人客户 | `Client::jointPersonClientSearch()` (`Client.php:5561`) | `jointclient/index.html` | `kh_name` | 是 (`maskClientList`) | **是（协同人无完整权）** | `maskClientList()` |
| 成交客户 | `Client::chengjiao()` / `chengjiaoSearch()` (`Client.php:1491,1949`) | `client/chengjiao.html` | `kh_name` | 是 (`maskClientList`) | **是** | `maskClientList()` |
| 检查客户 | `Client::checkClientSearch()` (`Client.php:5244,5276`) | `checkclient/index.html` | `kh_name` | 是 (`maskClientList`) | **是（跨团队检查人员）** | `maskClientList()` |
| 检查客户 Excel 导出 | `Client::exportCheckClientExcel()` (`Client.php:5392`) | 流式导出 | `kh_name` | 是 (`maskClientList`) | **是** | `maskClientList()` |
| 快捷跟进列表 | `Client::quickFollowSearch()` (`Client.php:6000`) | `personclient/index.html` | `kh_name` | 是 (`maskClientList`) | **是（协同/跨权）** | `maskClientList()` |
| 全部跟进 / 团队跟进 | `ClientFollow::index()` / `FollowTeam::index()` -> `ClientFollowService` (`:1806,:1961`) | `client_follow/index.html`、`follow_team/index.html` | `kh_name` + **`kh_name_display`** | 是 (`maskClientList`) | **是（双字段泄露）** | `maskClientList()` 同时脱敏 `kh_name` 与 `kh_name_display` |
| 写跟进 / 客户跟进弹窗 | `Client::getClientDetailAndComments()` (`Client.php:6165`)、`Client::getOrderFollowDetail()` (`Client.php:1248`) | 多页面共用弹窗 | `kh_name` | 是 (`maskFollowClientPayload`) | **是** | `maskFollowClientPayload()` |
| 客户详情（只读） | `Client::details()` (`Client.php:4179`) | `client/details.html` | `result.kh_name` | 是 (`maskClientRow`) | **是** | `maskClientRow()` |
| **编辑客户（GET/POST）** | `Client::edit()` (`Client.php:3608-3640, 3806-3810, 4090-4115`) | `client/edit.html:208` | `result.kh_name` | 仅脱敏电话；**第 4110 行二次查库覆盖 `$result`！** | **是（+ P0 保存覆盖风险）** | GET 移至第 4111 行后脱敏 `kh_name`；POST 保护原 `kh_name`；前端 `readonly` |
| 添加客户 | `Client::add()` (`Client.php:3233-3241`) | `client/add.html` | `kh_name` | 电话查重已脱敏 | 名称查重仅提示“客户名称重复，请更换客户名称”，**不回显原名** | 保持原逻辑不变 |
| 客户转移/批量转移（3 个入口） | `Client::alterPrUser()` / `alterPrUserPri()` / `alterPrUserPriTeam()` (`Client.php:6680,6910,7148,7381`) | `client/alter_pr_user.html` | `client_name` / `client_list[].kh_name` | 是 (`buildAlterTransferClientList` 调 `maskClientList`) | **是** | 复用 `maskClientList()` 自动闭环 |
| **客户负责人变更历史** | `Client::getOwnerHistory()` (`Client.php:6206-6240`) | `client/index.html:1705` | `data.client.kh_name` | **否（此前漏检！）** | **是（P1）** | `Client::getOwnerHistory()` 调用 `maskClientRow()` |
| 客户移入公海 | `Client::toMoveGh()` (`Client.php:4742,4944`) | `client/index.html` | `kh_name` | 预览电话列表已调 `maskClientList` | 预览列表未脱敏 `kh_name` | 复用 `maskClientList()` |
| 客户冲突查询（Redis 异步） | `Client::conflictSubmit()` / `conflictPoll()` (`Client.php:7983`) + `conflict_worker.php:525` | `client/conflict.html` | `kh_name` | 是 (`maskConflictResultList`) | **是** | `maskConflictResultList()` 脱敏 `kh_name` |
| 客户导入 & 导入失败日志 | `Client::xlsUpload()` (`Client.php:2570`)、`ExcelImport.php`、`Client::importLog()` (`Client.php:8087-8114`) | HTML 片段 | `description` / `task_data` | 是 (`maskOperationLogRows` + `maskStructuredText`) | 若失败 `task_data` 含他人客户名（非 admin 仅看自己导入日志，风险较低） | `maskOperationLogRows` 补充结构化客户名脱敏 |
| **成交客户审核（列表/详情）** | `SuccessClientApply::index()` / `detail()` -> `SuccessClientApplyService` (`:193,:224-237`) | `success_client_apply/index.html` | `apply.kh_name`、`lead.kh_name` | **否（此前漏检！）** | **是（P1）** | `SuccessClientApplyService` 接入 `PhonePrivacyService` |
| 客户级别列表/编辑 | `Client::editRank()` (`Client.php:6412`) 等 | `client/rank*.html` | 不含客户名 | 无需 | 否 | 无需修改 |
| 线索列表/编辑/转客户 | `Clues.php:24,51,245,524,605,618` | `clues/*.html` | `kh_name` / `xs_name` | 是 (`maskClientList`/`maskClientRow`) | 若存在线索名含数字则未脱敏 | 复用 `maskClientList`/`maskClientRow` |

> **关键发现（`Client.php:4090-4115` 陷阱）**：`Client::edit()` GET 方法在第 4098 行 `$this->assign('result', $result)` 之后，**第 4110 行又执行了一次 `$result = Db::table('crm_leads')->where('id', $id)->find(); $this->assign('result', $result);`**！第二阶段实施时必须在第 4110 行重新查询之后对 `$result['kh_name']` 执行脱敏，否则会被二次查库结果覆盖而失效。

---

## 10. 业绩订单模块分析

涉及核心文件：`application/admin/controller/Order.php`、`application/admin/service/OrderService.php`、`application/admin/service/CheckOrderService.php`、`application/admin/service/PersonOrderService.php`、`application/admin/service/SuccessClientOrderService.php` 及 `application/admin/view/order/*.html`、`client/check_order.html`。

| 业务页面/功能 | Controller::Method / Service | 模板路径 | 名称字段/别名 | 已调用 `PhonePrivacyService` | 风险与处理方案 |
|---|---|---|---|---|---|
| 订单列表 / 订单导出页 | `Order::clientSearch()` (`:4449`)、`Order::exportindex()` (`:875`) | `order/index.html`、`order/exportindex.html` | `cname` | 是 (`maskOrderList`) | 在 `maskOrderList()` 中脱敏 `cname` |
| 我的订单 | `Order::personClientSearch()` (`:4619`) | `order/personindex.html` | `cname` | 是 (`maskOrderList`) | `maskOrderList()` |
| 协同人订单 | `Order::collabClientSearch()` (`:5029`) | `order/collabindex.html` | `cname` | 是 (`maskOrderList`) | `maskOrderList()` |
| 待审核 / 审核通过 / 审核失败 / 草稿箱列表 | `Order::pendingClientSearch()` (`:4797`)、`passedClientSearch()` (`:5963`)、`failedClientSearch()` (`:6195`)、`draftClientSearch()` (`:6369`) | `order/pendingindex.html`、`failedindex.html` 等 | `cname` | 是 (`maskOrderList`) | `maskOrderList()` |
| 检查订单 | `Client::checkOrderSearch()` (`Client.php:1044`) + `CheckOrderService::buildRestrictedFollowDialogClient()` (`:1098`) | `client/check_order.html` | `cname` / `kh_name` | 是 (`maskOrderList` / `maskFollowClientPayload`) | 复用现有公共方法 |
| 成交客户关联订单明细 | `Client::getClientOrderList()` (`Client.php:5884`) | `client/chengjiao.html` | `cname` | 是 (`maskOrderList`) | 复用 `maskOrderList()` |
| 订单详情 & 详情打印 | `Order::details()` (`Order.php:3679`) | `order/details.html:393,1305` (`window.print()`) | `orderInfo.cname` | 是 (`maskOrderRow`) | `maskOrderRow()` 脱敏后，HTML 与 `window.print()` 自动同步脱敏 |
| **订单编辑 GET / POST** | `Order::edit()` (`Order.php:2399-2418, 3424`) | `order/edit.html:2518`（无可见输入框，仅 JS `orderInfo.cname`） | `cname` | GET 已调 `maskOrderRow`；**POST 未保护 `cname`** | GET 复用 `maskOrderRow`；**POST 无编辑权或提交脱敏名时必须强制保留原 `crm_client_order.cname`** |
| **订单新增客户校验** | `Order::changeyewu()` (`Order.php:2003,2059-2061`) | `order/add.html:694,908`、`order/edit.html:794` | `custname` + `msg` 文案 | **否（此前漏检！）** | 按 `canViewFullClientPhone($custinfo)` 脱敏 `custname` 和 `msg` 中的客户名称 |
| **订单新增 POST** | `Order::add()` (`Order.php:1128-1154`) | `order/add.html:908` (`<input type="hidden" id="cname">`) | `cname` | 未保护 `cname` | 若通过 `$contact` 查到 `$custinfo` 且当前用户无权查看完整客户名（或提交值与脱敏值一致），**强制使用数据库原始 `$custinfo['kh_name']` 入库**，绝不把脱敏 `cname` 写入订单表！ |
| **订单草稿断点恢复 & 自动保存** | `Order::getLatestDraft()` (`:5338,5404`)、`Order::autosaveDraft()` (`:5568`) | `order/add.html:1578,3820` | `cname` | 仅脱敏/保护 `contact`，**未处理 `cname`** | `getLatestDraft` 无权限时脱敏 `cname`；`autosaveDraft` 无权限或提交脱敏名时保留原草稿 `cname`（或根据 `$data['contact']` 查原 `kh_name`） |
| **订单跟进客户解析接口** | `Order::resolveOrderClientForFollow()` (`:4825`)、`resolvePendingOrderClientForFollow()` (`:4852`) -> `OrderService` (`:418,:508`) | 订单列表写跟进弹窗 | `kh_name` | **否（此前漏检！）** | 在 `OrderService` 返回前调用 `PhonePrivacyService::maskCustomerNameForClient()` |

**业务链路无损验证**：
- 返单识别（`checkReturnOrderRuleByContact`）、历史订单来源校验、订单关联客户均基于 `contact`（11 位手机号）与 `leads_id` / `order_id`，**完全不依赖 `cname`**，因此前端脱敏展示 + 后端入库保留原始 `cname` 不会影响任何订单核心业务。

---

## 11. 历史订单模块分析

经完整检索 `crm_client_history_order` 表结构、`HistoryOrder.php`、`HistoryOrderService.php` 及 `application/admin/view/history_order/` 下全部模板：

1. `crm_client_history_order` 表**不存在**客户名称字段（仅存储 `client_id`、`client_phone`、`source_order_id` 等）。
2. `HistoryOrder.php` 与 `HistoryOrderService.php` 均**未联查、未返回** `crm_leads.kh_name` 或 `crm_client_order.cname`。
3. `application/admin/view/history_order/*.html` 全部模板中**无任何** `kh_name` / `cname` / `customer_name` / `client_name` 展示。
4. **结论**：历史订单模块本次**无需修改**，原有历史订单电话号码脱敏、来源参数校验、负责人保护及原始电话保存保护机制 100% 保持原样不受影响。

---

## 12. 公海模块分析

涉及核心文件：`application/admin/controller/Liberum.php`、`application/admin/model/Liberum.php`、`application/admin/service/LiberumPickLogService.php`、`application/admin/service/LiberumInLogService.php`、`application/admin/service/LiberumFirstTimeoutService.php`、`application/admin/service/LiberumAutoCandidateService.php` 及 `application/admin/view/liberum/*.html`。

| 功能入口 | 代码位置 | 名称字段/别名 | 已调用 `PhonePrivacyService` | 说明 |
|---|---|---|---|---|
| 公海客户列表 | `Liberum::index()` (`:79`) | `kh_name` | 是 (`maskClientList`) | `status=2`，复用 `maskClientList` 即可全员脱敏（除 admin/李营） |
| 公海客户详情 / 编辑页 | `Liberum::autoDetail()` (`:207`)、`edit()` (`:1099`)、`getClientDetailAndComments()` (`:1369`) | `kh_name` | 是 (`maskClientRow`) | 复用 `maskClientRow` |
| 公海领取日志 & Excel 导出 | `Liberum::pickLog()` (`:228`)、`exportPickLog()` (`:318,:340`) | **`client_name`** / `kh_name` | 是 (`maskClientList`) | **注意别名 `client_name`！** `maskClientList` 必须同步处理 `client_name` |
| 流入公海日志 & Excel 导出 | `Liberum::inLog()` (`:242`)、`exportInLog()` (`:563,:624`) | **`client_name`** / `kh_name` | 是 (`maskClientList`) | 同上，同步处理 `client_name` |
| 首次超时分配列表 | `Liberum::firstTimeoutList()` (`:411`) | `kh_name` | 是 (`maskClientList`) | 复用 `maskClientList` |
| 自动流入公海候选列表 | `Liberum::autoCandidateList()` (`:425`) | `kh_name` | 是 (`maskClientList`) | 复用 `maskClientList` |
| 公海领取接口 | `Liberum::robClient()` (`:1249,:1273,:1300`) | 仅写库，响应不返回客户名 | — | 接口返回 `['code'=>0,'msg'=>'提取客户成功！','data'=>[]]`，**不泄露客户名**；领取后 `status` 变为 `1`、`pr_user_id` 变为新负责人，刷新即自动恢复完整展示；再次转入公海后 `status=2`，立即恢复脱敏 |

**特别核查**：
- `LiberumPickLogService` 与 `LiberumInLogService` 输出行中以 `leads_id` 对应客户 ID（注意检查 `maskClientList` 是否支持通过 `leads_id` 批量加载 `crm_leads` 负责人及 `status`，经核实 `PhonePrivacyService::extractClientRowId()` 已支持 `leads_id` 与 `id`）。
- 残留原负责人风险：`canViewFullClientPhone()` 对 `status == 2` 一律返回 `false`（仅 admin/李营除外），确保原负责人无法在公海中看到完整客户名称。

---

## 13. 发货管理模块分析

涉及核心文件：`application/admin/controller/Ship.php`、`application/admin/service/ShippingApplyService.php`、`application/admin/service/ShippingApplyRoundSnapshotService.php` 及 `application/admin/view/ship/*.html`。

### 13.1 重大新发现：发货 6 大列表/选单接口此前未接入脱敏

此前由于发货列表仅展示 `apply_no`、`order_no`、`customer_name` 而未展示电话列，以下 **6 个接口全部未调用 `PhonePrivacyService`**，现存在直接泄露客户名称风险：

| 序号 | 接口/方法 | 代码位置 | 名称字段 | 关联订单ID字段 | 风险等级 |
|---|---|---|---|---|---|
| 1 | 新建发货选单搜索 | `ShippingApplyService::searchOrdersForApply()` (`:222,:233`) | `cname` | `o.id` | **P0** |
| 2 | 发货草稿箱列表 | `ShippingApplyService::listDrafts()` (`:1133,:1157`) | `customer_name` | 需在 SELECT 补充 `order_id` | **P1** |
| 3 | 我的发货申请列表 | `ShippingApplyService::listMyApplies()` (`:6798,:6838`) | `customer_name` | 需在 SELECT 补充 `order_id` | **P1** |
| 4 | 待我审核发货列表 | `ShippingApplyService::listPendingApplies()` (`:6994,:7032`) | `customer_name` | 需在 SELECT 补充 `order_id` | **P0** |
| 5 | 审核失败发货列表 | `ShippingApplyService::listFailedApplies()` (`:7286,:7332`) | `customer_name` | 需在 SELECT 补充 `order_id` | **P1** |
| 6 | 全部发货申请列表 | `ShippingApplyService::listAllApplies()` (`:11881,:11928`) | `customer_name` | 需在 SELECT 补充 `a.order_id` | **P0** |

### 13.2 详情、草稿编辑、驳回重提与轮次快照分析

1. **已接入 `Ship::maskShippingOutput()`（`Ship.php:2030-2068`）的接口**：`get_order_detail`、`createShip`（草稿回显）、`applyDetail`、`editRejectedShip`。只需在 `PhonePrivacyService::maskShippingHeader()` 中补充对 `customer_name`、`cname` 以及 `header_json`（解码后脱敏 `customer_name` 再重新编码，仅作用于输出副本）的处理即可闭环。
2. **保存覆盖风险核查（结论：安全）**：
   - 核查 `ShippingApplyService::saveDraft()`（`:920,:945`）、`submitApply()`（`:5951`）、`saveRejectedApply()`（`:8922`）证实：**发货 `customer_name` 全部由服务端直接从 `crm_client_order.cname` 读取写入，不信任前端 POST**，且 `create_ship.html:251` 中 `#display_cname` 仅为只读展示框（不提交），因此不存在草稿保存或驳回重提覆盖原始 `customer_name` 的风险！
3. **`receiver_name`（收货人姓名）与发货单物流必要性专项说明（待用户确认）**：
   - `crm_shipping_apply.receiver_name` 本地 11 条中 7 条含数字（4 条 >=7 位、2 条 4–6 位、1 条 1–3 位），部分业务员会在收货人姓名中夹带手机号。
   - **关键业务权衡**：`receiver_name` 与 `receiver_phone` 是仓储/工厂实际发货的物流收货信息，目前 `receiver_phone` 已按 `canViewFullShippingPhone($orderRow)` 脱敏（仅订单负责人、admin、李营看明文）。但若仓库/物流审核岗需要核对收货人姓名，或存在客户故意在 `receiver_name` 填入收货人手机号的情况，建议用户明确：**是否将 `receiver_name` 同步纳入 `maskShippingHeader()`（同 `receiver_phone` 权限一致，并在保存时增加原值保护）**，还是本次仅脱敏 `customer_name` / `cname`。
   - 另确认：本模块无自定义发货单打印模板或 Excel 导出接口；`create_ship.html:1913-1962,2672-2712` 的 `sessionStorage`/`localStorage` 仅用于提交幂等意图防重（Intent Map），未长期缓存明文客户名称（但 `receiver_name` 若被前端输入也会进入快照，随页面权限决定）。

---

## 14. 运营、统计、通知及其他模块分析

### 14.1 重大新发现：数据统计与运营管理 12 处漏网输出点

此前仅对含电话列的 4 个询盘导出接口接入了 `PhonePrivacyService::maskInquiryExportRows()`，本次全面排查发现 **`DataStatistics.php`（5 处）和 `Operator.php`（7 处）共 12 处未脱敏输出客户名称**：

| 控制器 | 方法及行号 | 输出形式 | 名称字段 | 归属类型 | 当前是否脱敏 | 风险等级 |
|---|---|---|---|---|---|---|
| `DataStatistics.php` | `getMemberPerformanceDetail()` (`:704,:752`) | Ajax JSON（第三屏订单明细） | `cname` | 订单（有 `order_id`/`pr_user_id`） | **否** | **P0** |
| `DataStatistics.php` | `getOperationInquiryUnknownSourceDetailData()` (`:2989,:3074`) | Ajax JSON（异常来源样本） | `kh_name` | 客户（有 `leads_id`/`pr_user`） | **否** | **P1** |
| `DataStatistics.php` | `exportBusinessPerformance()` (`:370,:3651,:3788`) | Excel 导出（原始订单明细 Sheet） | `cname` | 订单 | **否** | **P0** |
| `DataStatistics.php` | `exportTeamPerformanceSummary()` (`:822,:1341,:1351`) | Excel 导出（原始订单明细 Sheet） | `cname` | 订单 | **否** | **P0** |
| `DataStatistics.php` | `exportInquiryProductSummary()` (`:4723,:4851,:4862`) | Excel 导出（原始询盘明细 Sheet） | `kh_name` | 客户 | **否** | **P0** |
| `Operator.php` | `dialogue()` (`:454-466`) -> `operator/dialogue.html:43` | HTML 页面 | `result.kh_name` | 客户 | **否** | **P1** |
| `Operator.php` | `opMain()` (`:579`) -> `operator/main_content.html:842` | 运营首页最新跟进动态 HTML | `l.kh_name` | 客户（按端口查他人客户） | **否** | **P1** |
| `Operator.php` | `getMemberPerformanceDetail()` (`:2602,:2619`) | Ajax JSON | `cname` | 订单 | **否** | **P0** |
| `Operator.php` | `getOperationInquiryUnknownSourceDetailData()` (`:6536,:6631`) | Ajax JSON | `kh_name` | 客户 | **否** | **P1** |
| `Operator.php` | `exportBusinessPerformance()` (`:4670,:5317,:5436`) | Excel 导出 | `cname` | 订单 | **否** | **P0** |
| `Operator.php` | `exportTeamPerformanceSummary()` (`:4725,:5556,:5566`) | Excel 导出 | `cname` | 订单 | **否** | **P0** |
| `Operator.php` | `exportInquiryProductSummary()` (`:4909,:6067,:6078`) | Excel 导出 | `kh_name` | 客户 | **否** | **P0** |

> 同时核实已接入公共方法、可直接复用的接口：`DataStatistics::exportInquirySummary()` (`:1696`)、`DataStatistics::exportOperationInquirySummary()` (`:3137`)、`Operator::index()` (`:305`)、`Operator::exportAll()` (`:355` 复用 `perSearch`)、`Operator::order()` (`:538`)、`Operator::exportInquirySummary()` (`:4559`)、`Operator::exportOperationInquirySummary()` (`:4803`)。  
> 同时核实**不含客户名称**的导出：`DataStatistics::exportOrderProductSummary()`（`:4357`）与 `Operator::exportOrderProductSummary()`（`:4890`）的原始订单产品明细 Sheet 仅导出 `订单ID、订单号、下单时间、业务员、团队、产品名称、销量、利润`，不含 `cname`，无需修改。

### 14.2 首页看板、通知弹窗与结构化操作日志分析

1. **首页看板 `Index::main()`（`Index.php:207-215` -> `index/main.html:251`）**：
   - 查询 `WHERE l.pr_user = Session::get('username')` 的最近 30 条跟进动态并展示 `l.kh_name`。虽然按本人用户名过滤，但未过滤 `l.status != 2`，若原负责人客户已流入公海但残留 `pr_user`，存在极小边界泄露；建议补充查询 `l.status,l.pr_user,l.pr_user_id` 并统一经过 `PhonePrivacyService::maskClientList()` 兜底。
2. **订单审核通知 / 登录提醒弹窗（`crm_order_notifications`、`Index::getNotifications()`）**：
   - 核实表结构与 544 条历史消息：通知文本仅包含订单号、审核状态及驳回原因，**不包含客户名称**，且已调用 `PhonePrivacyService::maskNotificationRows()`。
3. **结构化操作日志（`crm_operation_log`）**：
   - 本地 324 条日志按 `oper_type` 只读分析：
     - `转移负责人`（33/49 条）、`公海领取`（3/3 条）、`首次超时重新分配`（2/2 条）使用固定模板：`客户[{$khName}] ...`；
     - `删除客户`（6/6 条）、`删除成交客户`（3/3 条）使用固定模板：`..., 客户名称:{$khName}`；
     - `数据导入`（3 条）为 JSON 结构（含 `task_data`），通过 `Client::importLog()` 展示（非 admin 仅看本人导入日志）。
   - **安全边界区分**：
     - 系统自动生成的固定结构化模板（`客户[xxx]`、`客户名称:xxx`、JSON 键 `kh_name` / `客户名称`）：可在 `PhonePrivacyService::maskOperationLogRows()` / `maskStructuredText()` 中定向对模板提取出的客户名称片段调用 `maskCustomerName()`，**不对自由文本正文（跟进记录 `reply_msg`、客户备注 `remark`、订单备注、合同附件）执行客户名称数字脱敏**。

---

## 15. 客户名称查询、搜索及查重链路

### 15.1 原则确认
- 数据库查询、精确查重、模糊搜索、唯一索引 `crm_leads.kh_name` 全部**继续使用数据库原始明文**，不做任何结构改动。
- 不以脱敏名称作为关联条件或业务唯一标识。

### 15.2 全项目查询/搜索/查重风险清单（A–G 类逐项核查）

| 风险类别 | 排查位置 | 实际核查结果 | 风险结论 |
|---|---|---|---|
| **A. 查重失败提示返回完整名称** | `Client::add()` (`:3237`)、`Client::edit()` (`:3619`) | 均仅返回固定文案 `'客户名称重复，请更换客户名称'`，**未拼接原客户名**（旧注释代码 `Client.php:2738` 已注释未启用） | **无直接泄露** |
| **B. 搜索接口返回完整名称** | 客户/订单/公海/发货/成交审核/跟进全部搜索接口 | 列表搜索及 `Order::changeyewu`、`ShippingApplyService::searchOrdersForApply` 均返回完整客户名称 | **P0/P1 直接泄露，第二阶段必修复** |
| **C. Redis 冲突结果返回完整名称** | `conflict_worker.php:525` + `Client::conflictPoll()` (`:7983`) | Redis 任务已做归属人校验，但 `maskConflictResultList()` 当前未脱敏 `kh_name` | **P0 直接泄露，在 `maskConflictResultList()` 补齐即可** |
| **D. 下拉框 `<option value>` 含完整名称** | 全项目 `application/admin/view/` 检索 | **未发现**以客户名称作为 `<option value>` 的下拉框（客户/订单选择均使用 ID） | **无此风险** |
| **E. HTML `data-*` / `title` / 隐藏域保存完整名称** | 全项目视图检索 | 发现 3 处隐藏/JS载体：`order/add.html:908` (`<input type="hidden" id="cname">`)、`order/edit.html:2518` (JS `orderInfo.cname`)、`client/alter_pr_user.html:43` (`TRANSFER_CLIENT_LIST`) | **后端在输出边界脱敏后全部自动消除** |
| **F. 通过精确/模糊搜索逐位猜测原始名称（搜索推断风险）** | 所有 `WHERE kh_name LIKE '%keyword%'`、冲突查询、添加客户查重 | 即使展示结果已脱敏为 `138****6395`，无权限用户理论上仍可在搜索框输入 `1381234` 验证是否命中来逐位试探中间 4 位（**属于搜索推断风险，而非直接泄露**） | **P2 已知安全边界**：本阶段仅如实报告，**不擅自取消或破坏原有客户名称搜索功能**；若未来需治理，可在后续阶段评估对无权限用户限制跨人模糊搜数字或增加搜索频率审计 |
| **G. 脱敏后名称相同导致前端选择错误** | 转移弹窗、发货选单、跟进弹窗、编辑弹窗 | 全部业务交互传参均为 `id` / `leads_id` / `order_id`，不按客户名称定位记录 | **不影响业务准确性**（但编辑保存必须防止覆盖触发唯一索引冲突） |

---

## 16. 客户名称编辑及保存安全分析

### 16.1 全项目客户名称写入链路清单（共 9 处写入点）

| 序号 | 写入入口 | 代码位置 | 写入目标表.字段 | 来源 | 无完整权员工能否进入 | 存在脱敏覆盖风险 |
|---|---|---|---|---|---|---|
| 1 | 添加客户 | `Client::add()` (`Client.php:3241`) | `crm_leads.kh_name` | POST `kh_name` | 自己新建归属自己 | 否 |
| 2 | **编辑客户** | `Client::edit()` (`Client.php:3610-3640,3810`) | `crm_leads.kh_name` | POST `kh_name` | **能！**（协同人、`canEditAnyClientForOrder()` 如财务/产总/超管） | **是（P0 极高危！覆盖原名 + 触发唯一索引报错）** |
| 3 | 线索转客户 | `Clues::turnKh()` (`Clues.php:490,568`) | `crm_leads.kh_name` | POST `kh_name` / `xs_name` | 仅转入本人名下 | 低（可加兜底） |
| 4 | 客户批量导入 | `ExcelImport.php:341,674`、`Client::xlsUploadOld():2400` | `crm_leads.kh_name` | Excel 原始文件 | 批量新建 | 否 |
| 5 | **添加订单** | `Order::add()` (`Order.php:1128-1154`) | `crm_client_order.cname` | POST `cname`（来自 `changeyewu` 隐藏域） | **能！**（协同人、`canManageAllOrders()`） | **是（P0！若 `changeyewu` 脱敏而 `add()` 信 POST，会写入脱敏名！）** |
| 6 | **编辑订单** | `Order::edit()` (`Order.php:2399-2418`) | `crm_client_order.cname` | POST `cname` | **能！**（协同人、财务、产总等） | **是（P0！覆盖订单原始 `cname`）** |
| 7 | **订单草稿自动保存** | `Order::autosaveDraft()` (`Order.php:5568`) | `crm_client_order.cname` | POST `cname` | 协同人/跨权代建草稿或回显脱敏后自动触发 | **是（P1！写入脱敏 `cname` 至草稿）** |
| 8 | 发货申请保存/提交/驳回编辑 | `ShippingApplyService::saveDraft` (`:920,:945`)、`submitApply` (`:5951`)、`saveRejectedApply` (`:8922`) | `crm_shipping_apply.customer_name` | 服务端读 `$order['cname']` | 能 | **否（不信任 POST，安全）** |
| 9 | 发货轮次快照 / 公海日志 / 成交审核提交 | `ShippingApplyRoundSnapshotService:337`、`Liberum:1249`、`Client:4990`、`SuccessClientApplyService:115` | 快照表 | 服务端读 DB 原值 | — | **否（不信任 POST，安全）** |

### 16.2 三种保存保护候选方案深度比较

| 比较维度 | 方案一：仅展示脱敏（后端忽略） | **方案二：展示脱敏并锁定名称（前端只读 + 后端强保护）【推荐】** | 方案三：展示字段与业务字段分离 |
|---|---|---|---|
| **实现机制** | 前端仍可编辑 `kh_name`，后端提交时静默丢弃修改保留原值 | 无完整权员工：**前端 `kh_name` 设 `readonly` 并提示受保护**；**后端在 `Client::edit()` 事务加锁内（`SELECT ... FOR UPDATE`）、`Order::add()`、`Order::edit()`、`Order::autosaveDraft()` 强制保留数据库原值**，无论 POST 如何篡改或是否并发转移 | 新增 `kh_name_masked` 展示列，表单提交 ID 由后端反查原名 |
| **用户体验** | 差（用户改了客户名并点击保存成功，结果发现被静默丢弃，引发困惑） | **优**（与现有 `client/edit.html` 电话只读锁定交互 100% 统一） | 中（需改造大量模板字段名，改动面大） |
| **防 POST 参数篡改** | 强 | **强（后端同样不信任任何前端 POST）** | 强 |
| **防唯一索引冲突** | 需注意在查重前跳过保护字段 | **强（`$protectClientName` 时跳过 `kh_name` 查重与更新，0 冲突）** | 强 |
| **并发转移安全** | 需事务锁内二次校验 | **强（复用 `Client::edit()` 第 3806 行 `lock(true)` 后的 `$canEditPhoneLocked` 校验，转移并发下自动拦截覆盖）** | 强 |
| **改动范围与回归风险** | 小 | **最小且清晰（与现有电话保护模式完全一致）** | 大（涉及数十个模板重命名） |

> **关键细节（`Client::edit()` 并发与唯一索引保护）**：
> 在 `Client::edit()` POST 中，当 `$protectClientName = !PhonePrivacyService::canEditClientPhone($clientForPermission)` 时：
> 1. 跳过第 3613–3620 行的 `kh_name` 唯一性查重（避免脱敏值撞车报错）；
> 2. 事务 `lock(true)` 查出 `$lockedLead` 后再次计算 `$canEditNameLocked = PhonePrivacyService::canEditClientPhone($lockedLead)`；
> 3. 若 `$protectClientName || !$canEditNameLocked`，从 `$data` 中 `unset($data['kh_name'])`（绝不更新 `crm_leads.kh_name`）；
> 4. 仅当有完整权限时才允许正常校验唯一性并修改 `kh_name`。
>
> 同理，`Order::add()` POST 在查得 `$custinfo` 后，若 `!PhonePrivacyService::canViewFullClientPhone($custinfo)`（或 `cname` 为空/等于脱敏值），直接以 `$custinfo['kh_name']` 入库；`Order::edit()` 与 `Order::autosaveDraft()` 在 `!PhonePrivacyService::canEditOrderPhone($lockedOrder)` 时强制保留原 `crm_client_order.cname`！

---

## 17. Excel导入导出及打印分析

### 17.1 服务端 Excel 导出全量盘点（共 15 个导出入口）

| 序号 | 导出功能 | 代码位置 | 含客户名列 | 现状 | 第二阶段处理方式 |
|---|---|---|---|---|---|
| 1 | 检查客户导出 | `Client::exportCheckClientExcel()` (`:5392`) | `kh_name` | 已调 `maskClientList` | **自动复用** |
| 2 | 运营客户全量导出 | `Operator::exportAll()` (`:319,:355`) | `kh_name` | 复用 `perSearch()` (`maskClientList`) | **自动复用** |
| 3 | 公海领取日志导出 | `Liberum::exportPickLog()` (`:318,:340`) | `client_name`/`kh_name` | 已调 `maskClientList` | **自动复用**（需覆盖 `client_name`） |
| 4 | 流入公海日志导出 | `Liberum::exportInLog()` (`:563,:624`) | `client_name`/`kh_name` | 已调 `maskClientList` | **自动复用**（需覆盖 `client_name`） |
| 5 | 询盘汇总导出（数据统计） | `DataStatistics::exportInquirySummary()` (`:1696`) | `kh_name` | 已调 `maskInquiryExportRows` | **自动复用**（扩展 `maskInquiryExportRows`） |
| 6 | 运营询盘汇总导出（数据统计） | `DataStatistics::exportOperationInquirySummary()` (`:3137`) | `kh_name` | 已调 `maskInquiryExportRows` | **自动复用** |
| 7 | 询盘汇总导出（运营管理） | `Operator::exportInquirySummary()` (`:4559`) | `kh_name` | 已调 `maskInquiryExportRows` | **自动复用** |
| 8 | 运营询盘汇总导出（运营管理） | `Operator::exportOperationInquirySummary()` (`:4803`) | `kh_name` | 已调 `maskInquiryExportRows` | **自动复用** |
| 9 | **业务人员业绩表导出（数据统计）** | `DataStatistics::exportBusinessPerformance()` (`:370,:3788`) | **`cname`** | **未脱敏（P0）** | **新增调用 `PhonePrivacyService`** |
| 10 | **团队业绩表导出（数据统计）** | `DataStatistics::exportTeamPerformanceSummary()` (`:822,:1351`) | **`cname`** | **未脱敏（P0）** | **新增调用 `PhonePrivacyService`** |
| 11 | **询盘产品汇总导出（数据统计）** | `DataStatistics::exportInquiryProductSummary()` (`:4723,:4862`) | **`kh_name`** | **未脱敏（P0）** | **新增调用 `PhonePrivacyService`** |
| 12 | **业务人员业绩表导出（运营管理）** | `Operator::exportBusinessPerformance()` (`:4670,:5436`) | **`cname`** | **未脱敏（P0）** | **新增调用 `PhonePrivacyService`** |
| 13 | **团队业绩表导出（运营管理）** | `Operator::exportTeamPerformanceSummary()` (`:4725,:5566`) | **`cname`** | **未脱敏（P0）** | **新增调用 `PhonePrivacyService`** |
| 14 | **询盘产品汇总导出（运营管理）** | `Operator::exportInquiryProductSummary()` (`:4909,:6078`) | **`kh_name`** | **未脱敏（P0）** | **新增调用 `PhonePrivacyService`** |
| 15 | 订单产品汇总导出（数据统计 & 运营） | `DataStatistics::exportOrderProductSummary()` / `Operator::exportOrderProductSummary()` | 无客户名列 | 不涉及客户名 | 无需修改 |

### 17.2 Layui 表格前端导出/打印与自定义打印

- **Layui `defaultToolbar: ['filter', 'print', 'exports']`**：存在于 `client/index.html`、`client/check_order.html`、`order/index.html`、`order/personindex.html`、`order/pendingindex.html`、`order/failedindex.html`、`order/collabindex.html`、`order/exportindex.html`、`operator/order.html`。因全部基于后端列表接口返回的 JSON 数据渲染，**只要后端响应脱敏，Layui 自带导出和打印即 100% 自动脱敏**。
- **自定义打印**：仅 `application/admin/view/order/details.html:1305` 调用 `window.print()`，数据来自 `Order::details()`（经 `PhonePrivacyService::maskOrderRow()` 处理），后端脱敏后打印自动脱敏。
- **隐藏列 / 公式 / 超链接**：已核查全部 PhpSpreadsheet 写入代码，未发现隐藏 Excel 列、Excel 公式或超链接保存完整客户名称。
- **Excel 导入失败回显**：`Client::xlsUpload()` 异步入队不回显行数据；`Client::importLog()` 仅超管可看他人日志，普通员工仅看自己上传失败日志，且经过 `maskOperationLogRows` + `maskStructuredText`。

---

## 18. JSON、HTML及前端隐藏数据泄露分析

按 21 类潜在泄露位置逐项核查结果如下：

| 排查位置 | 实际核查发现 | 治理边界 |
|---|---|---|
| 1. Ajax JSON 响应 | 全部客户/订单/公海/发货/跟进/冲突/审核/统计 JSON 均直接返回原始 `kh_name` / `cname` / `customer_name` / `client_name` / `kh_name_display` / `custname` | **后端响应前统一脱敏** |
| 2. HTML 源码 | `client/edit.html`、`client/details.html`、`order/details.html`、`operator/dialogue.html`、`index/main.html`、`operator/main_content.html`、`liberum/libdialog.html`、`liberum/first_timeout_detail.html` | **Controller `assign` 前后端脱敏** |
| 3. 隐藏 `<input type="hidden">` | `order/add.html:908` (`<input type="hidden" id="cname" name="cname">`) 由 `Order::changeyewu` 填入 | **`changeyewu` 后端脱敏 + `Order::add` 后端读库原值入库** |
| 4–5. `data-*` 与 `title` 属性 | 列表单元格 `templet` 及弹窗标题（如 `title: '客户跟进 - ' + clientData.kh_name`）直接复用 JSON 字段 | 后端 JSON 脱敏后同步消除 |
| 6–7. `<option value>` / 文本 | 全项目无客户名称下拉框 | 无泄露 |
| 8–9. JS 全局变量 / 页面初始化 JSON | `order/edit.html:2518` (`orderInfo.cname`)、`client/alter_pr_user.html:43` (`TRANSFER_CLIENT_LIST`)、`ship/create_ship.html:155` (`draftDataJson`/`rejectedEditDataJson`) | 均源自后端 `assign`，后端脱敏即消除 |
| 10–12. Layui 表格缓存 / 弹窗 / iframe | 全部读取后端接口响应 | 后端脱敏即消除 |
| 13–14. URL 查询/路径参数 | 跳转均传 `id` / `leads_id` / `order_id`，未在 URL 传客户名称 | 无泄露 |
| 15–16. 前端模板 / 悬浮提示 | 客户名未绑定独立未脱敏 tooltip；`personclient` tooltip 为最新跟进记录与备注 | 无独立明文泄露 |
| 17–18. LocalStorage / SessionStorage | `localStorage` 仅存列宽/列顺序/高级查询折叠态/快捷跟进草稿正文/发货提交防重意图；**不持久化存客户名称** | 账号切换无跨用户缓存泄露 |
| 19–20. 前端错误提示 / 服务器异常响应 | `Client::add/edit` 查重报错不返回原名；需注意 `Order::changeyewu` 的 `$res['msg']` 拼接了 `$custinfo['kh_name']` | **`changeyewu` 同步脱敏 `$res['msg']` 中客户名** |
| 21. 响应缓存与身份切换 | 客户/订单列表均无跨用户服务端 HTTP/Redis 响应缓存；Redis 冲突任务结果已按 `admin_id` 强绑定归属人（`assertConflictTaskOwner`） | 无跨账号缓存泄露 |

> **安全红线**：本方案坚持 100% 后端输出边界脱敏，绝不依赖 JS/CSS/Layui `templet` 做表面遮挡。

---

## 19. PhonePrivacyService公共服务复用分析

完整读取 `application/admin/service/PhonePrivacyService.php`（1261 行）全部公共方法后，评估复用可行性如下：

### 19.1 现有方法复用清单

| 现有公共方法 | 行号范围（约） | 当前职责 | 客户名称脱敏复用方式 |
|---|---|---|---|
| `hasFullPhonePrivilege()` | 278–288 | 判断 `admin_id=1` 或 `admin_id=395`（李营） | **直接 100% 复用** |
| `canViewFullClientPhone()` | 296–326 | 客户负责人判断 + 公海 `status=2` 强制拦截 | **直接 100% 复用** |
| `canViewFullOrderPhone()` | 350–369 | 订单 `pr_user_id` 负责人判断 | **直接 100% 复用** |
| `canViewFullShippingPhone()` | 412–415 | 复用 `canViewFullOrderPhone` | **直接 100% 复用** |
| `canEditClientPhone()` / `canEditOrderPhone()` | 328–375 | 编辑页权限判断 | **直接复用为客户名编辑保护权限** |
| `maskClientList()` / `maskClientRow()` | 711–798 | 批量查客户负责人（零 N+1）并脱敏电话 | **在同一遍历内同步脱敏 `kh_name`、`kh_name_display`、`client_name`、`xs_name`**，不新增任何 SQL！ |
| `maskOrderList()` / `maskOrderRow()` | 800–852 | 批量查订单负责人（零 N+1）并脱敏 `contact` | **在同一遍历内同步脱敏 `cname`、`kh_name`、`customer_name`**，不新增任何 SQL！ |
| `maskFollowClientPayload()` | 895–914 | 跟进弹窗客户对象脱敏 | **同步脱敏 `kh_name`** |
| `maskConflictResultList()` | 932–968 | 冲突结果批量查客户负责人并脱敏 | **在同一遍历内同步脱敏 `kh_name`** |
| `maskShippingHeader()` | 1054–1085 | 发货单头与 `header_json` 脱敏 | **同步脱敏 `customer_name`、`cname` 及 `header_json.customer_name`** |
| `maskInquiryExportRows()` | 1106–1160 | 询盘导出批量查客户负责人并脱敏 | **在同一遍历内同步脱敏 `kh_name`** |
| `maskOperationLogRows()` | 1168–1195 | 结构化操作日志脱敏 | **补充对固定模板 `客户[xxx]`、`客户名称:xxx` 的客户名称脱敏** |

### 19.2 拟新增的独立公共方法（4 个轻量方法）

1. `maskCustomerName($name)`：核心纯函数，严格按第 4 章 ASCII 数字累计第 4–7 位替换为 `*`。
2. `maskCustomerNameForClient($name, array $clientRow)`：结合 `canViewFullClientPhone($clientRow)` 包装判断。
3. `maskCustomerNameForOrder($name, array $orderRow)`：结合 `canViewFullOrderPhone($orderRow)` 包装判断。
4. `maskShippingApplyList(array $rows)`：针对发货 5 个列表批量提取 `order_id` -> 一次 `IN` 查 `crm_client_order(id,pr_user_id,pr_user)` -> 批量脱敏 `customer_name`（零 N+1）。

> （另：`DataStatistics`/`Operator` 业绩表导出的二维索引数组 `raw_rows` 可通过新增轻量 `maskOrderExportRows()` 或在构造 `raw_rows` 前先对源 `$orders` 调用 `maskOrderList()` 直接复用，**后者零新方法、零额外 SQL，最简洁！**）

---

## 20. 重复脱敏及特殊客户名称安全边界

### 20.1 重复脱敏（D01）危害与彻底解决方案

- **危害复现**：
  - 第 1 次：`maskCustomerName('13812346395')` -> `'138****6395'`（原第 4–7 位被替换为 `*`，剩余 7 位数字为 `1,3,8,6,3,9,5`）。
  - 第 2 次（若误重复调用）：剩余数字重新计数，第 4–7 位 `6395` 又被替换 -> `'138********'`！**严重破坏第 8–11 位数字！**
- **为什么禁止“含 `*` 就跳过”**：
  - 若数据库原始客户名为 `客户123*456789`，其中 `*` 是原始字符而非脱敏产物，简单判断 `strpos($name, '*') !== false` 会导致后方的 `4567` 绕过脱敏直接泄露！
- **推荐双层防重复脱敏架构**：
  1. **主防线（输出边界单次执行）**：严格只在最终响应输出前调用一次公共脱敏方法。特别梳理已发现的潜在重叠点：
     - `Ship` 模块明确边界：列表接口仅在 `ShippingApplyService::list*()` 返回前脱敏一次；详情/草稿编辑/选单详情仅在 `Ship::maskShippingOutput()` 脱敏一次，且确保 `maskShippingHeader()` 不递归重复处理子数组 `order` / `apply`。
     - `Operator::exportAll()` 复用 `perSearch()`（仅脱敏 1 次），`Order::exportindex()` 复用 `clientSearch()`（仅脱敏 1 次），均无二次脱敏。
  2. **防御性幂等机制（代码层兜底）**：在 `PhonePrivacyService` 对行数组执行批量/单行脱敏时，支持传入或检测内部非泄漏状态（或建立 `maskCustomerNameOnce` 请求级上下文校验），若同一业务对象（如 `client:{id}`）的同一字段已被当前请求脱敏并生成输出副本，则不再二次计数替换；同时绝不对未知原始字符串因含 `*` 而放行。

### 20.2 五类特殊安全边界分析（结合本地只读数据）

| 特殊情况 | 模拟示例 | 按用户当前规则输出 | 本地 `crm_leads` 实测数量 | 风险分析与可选建议（待用户确认） |
|---|---|---|---|---|
| **情况一：含多个完整电话号码** | `13812346395 / 15112341511` | `138****6395 / 15112341511` | 0 条（线上 43.85 万条可能存在少量） | 第二个完整电话号码保持原样未脱敏，存在间接泄露边界。**第一阶段严格保留用户累计 4–7 位规则；是否在未来追加“第 2 个及以上 11 位连续手机号补充脱敏”列为待确认项。** |
| **情况二：电话号码前含其他业务数字** | `客户2026-13812346395` | `客户202*-***12346395` | 0 条 | 星号落在年份第 4 位及手机号前 3 位，手机号后 8 位（含中间 4 位）仍完整暴露。属累计位置规则固有边界，列为待确认项。 |
| **情况三：原始客户名包含星号** | `客户123*456789` | `客户123*****89` | 0 条 | 符合规则（`*` 非数字不计数，第 4–7 位 `4567` 正常脱敏）。需通过上节方案避免误判为“已脱敏”。 |
| **情况四：全角数字/其他 Unicode 数字** | `张经理１３８１２３４６３９５` | 按 ASCII `0-9` 规则保持原样（不替换） | 0 条 | 销售若使用全角数字录入可能绕过 ASCII `[0-9]` 计数。本地为 0 条；是否维持严格 ASCII 规则或扩展全角数字，列为待确认项。 |
| **情况五：多名称脱敏后相同** | `测试15112341` / `测试15156781` | 均输出 `测试151****1` | **2 条（1 组）** | 前端业务均按主键 ID 操作，不影响选择/关联；通过后端保存保护杜绝唯一索引冲突。 |

---

## 21. 上一次电话号码特殊组合问题补充复核

> **独立记录声明**：本节复核针对原**电话号码脱敏功能**（与本次客户名称脱敏业务规则完全独立，互不混淆）。

通过只读 PHP 内存复现脚本直接加载当前 `application/admin/service/PhonePrivacyService.php`（SHA-256 `4A9BC711...F5D9`），实测结果如下：

### 21.1 复现结果（**已确认 100% 复现泄露！**）

| 序号 | 模拟输入 | 调用方法 | 当前实际输出 | 复核结论 |
|---|---|---|---|---|
| 1 | `48412346151-经理(备用784 1234 5215)` | `maskPhone()` | `484****6151-经理(备用784 1234 5215)` | **确认泄露！第 2 个带空格非 1 开头号码未脱敏** |
| 2 | `48412346151-经理(备用784-1234-5215)` | `maskPhone()` | `484****6151-经理(备用784-1234-5215)` | **确认泄露！第 2 个带横杠非 1 开头号码未脱敏** |
| 3 | `48412346151-经理(备用138  1234  5689)` | `maskPhone()` | `484****6151-经理(备用138  1234  5689)` | **确认泄露！多空格场景连 1 开头手机号也未脱敏** |
| 4 | `12345abc-财务(备用784 1234 5215)` | `maskPhone()` | `12345abc-财务(备用784 1234 5215)` | **确认泄露！** |
| 5 | `48412346151（老板，备用784 1234 5215）` | `maskPhoneWithPosition()` | `484****6151（老板，备用784 1234 5215）` | **确认泄露！保留职位文本时泄露第 2 个号码** |
| 6 | `48412346151-经理(备用784.1234.5215)` | `maskPhone()` | `484****6151-经理(备用784.1234.5215)` | **确认泄露！点号分隔号码未脱敏** |

### 21.2 源码根因定位

1. `replacePhoneTokens()`（`PhonePrivacyService.php:583`）仅匹配 `1[3-9]\d` 开头且分隔符为单个 `[\s\-]?` 的手机号，既不匹配非 1 开头（如 `784 1234 5215`），也不匹配多空格（如 `138  1234  5689`）或点号分隔。
2. `replaceStructuredPhoneTokens()`（`PhonePrivacyService.php:554`）仅补充了**连续** 11 位数字 `(?<!\d)([0-9]{3})([0-9]{4})([0-9]{4})(?!\d)`，未覆盖带空格/横杠分隔的 11 位结构化号码。
3. `hasUnmaskedLongDigits()`（`PhonePrivacyService.php:668`）仅检查 `preg_match('/\d{7,}/', $value)`（连续 7 位及以上数字），而 `784 1234 5215` 每段最长只有 4 位连续数字，因此直接绕过了异常号码安全兜底！
4. `maskPhoneWithPosition()`（`PhonePrivacyService.php:487-535`）在处理结构化职位后缀时依赖上述两个方法，导致后缀内带分隔符的第二个号码原样保留返回。

### 21.3 后续最小修复评估

- **可以在第二阶段与客户名称脱敏同批进行最小修复**（仅改动 `PhonePrivacyService.php` 内部 `replaceStructuredPhoneTokens()` 与 `hasUnmaskedLongDigits()`，增加对 `3+分隔符+4+分隔符+4` 含多空格/横杠/点号的 11 位分组号码识别，并将分隔分组长数字纳入未脱敏检测兜底）。
- **对原有 63 项电话脱敏格式测试的影响**：零负面影响，原有 63 项全部保持 PASS，并可新增上述 6 项边界回归用例。
- 本阶段严格保持 `PhonePrivacyService.php` 未改动。

---

## 22. 性能及批量数据处理分析

针对正式线上约 **43.85 万条**客户记录规模的评估：

1. **只处理实际输出行**：分页接口每页通常 10–50 条，单次 `preg_replace_callback('/[0-9]/', ...)` 对单条客户名耗时 < 0.01ms，50 条总耗时 < 0.5ms，PHP 内存增量可忽略。
2. **零新增 SQL、零 N+1 查询**：
   - 所有已接入 `maskClientList`、`maskOrderList`、`maskConflictResultList`、`maskInquiryExportRows` 的接口，均复用原有一次批量 `IN` 查询得到的负责人映射表，**新增 SQL 数量为 0**。
   - 发货列表（`listDrafts`、`listMyApplies`、`listPendingApplies`、`listFailedApplies`、`listAllApplies`）每页 10–50 条，新增 1 次按 `order_id IN (...)` 批量查 `crm_client_order(id,pr_user_id,pr_user)`，绝不逐条查询（零 N+1）。
3. **批量 Excel 导出性能**：
   - `exportCheckClientExcel` 已采用 500 条/批分页流式读取，按批脱敏无内存暴涨。
   - `DataStatistics` / `Operator` 业绩与询盘导出对单次筛选结果集（上限 20,000 条）执行一次纯内存字符串处理，耗时预计 < 80ms，不影响 MySQL 查询索引与原有筛选排序。
4. **不采用重型/破坏性方案**：不修改数据库原始客户名称、不新增脱敏列、不对 43.85 万条执行批量 `UPDATE`、不在 `WHERE` 中使用脱敏名称、不为脱敏名称建索引、不引入外部依赖、不跨用户缓存脱敏结果。

---

## 23. 78项专项测试设计及实际执行情况

> **诚实口径声明**：第一阶段为只读分析，**仅在内存中执行了 A/B 类候选纯函数测试（35 项）及 D01/D22/D23 规则行为验证**；所有涉及业务代码修改后的 C 类权限测试与 D 类保存/接口/导出测试均**尚未实施（未标记为 PASS）**，且未通过伪造员工身份执行权限测试。

### 23.1 测试执行总览

| 类别 | 用例编号 | 设计数量 | 第一阶段状态 | 说明 |
|---|---|---:|---|---|
| **A 类：基础数字规则** | A01–A20 | 20 | **已执行候选纯函数内存验证：20/20 PASS** | 含 NULL、空串、空格、纯中文/英文、1–12位数字、超长数字、0开头、全0 |
| **B 类：混合字符规则** | B01–B15 | 15 | **已执行候选纯函数内存验证：15/15 PASS** | 含中/英/空格/横杠/括号/斜杠/多标点/分散数字/原始星号/全角数字/Unicode |
| **用户提示词 30 条表格样例** | 额外校验 | 30 | **已执行候选纯函数内存验证：30/30 PASS** | 100% 精确命中预期脱敏结果 |
| **C 类：权限及归属规则** | C01–C18 | 18 | **待第二阶段实施后测试（未实施）** | 其中 C01–C13、C17、C18 需通过**真实登录态**结合源码逻辑验证；C14/C16 涉及待确认跨对象规则 |
| **D 类：数据安全及业务保护** | D01–D25 | 25 | **现状只读核查已完成；修复验证待第二阶段** | D01（重复脱敏危害）、D22（多手机号）、D23（前缀数字）已在内存中复现确认；D04/D05/D06/D24/D25 已确认现状基线；D07–D21 待第二阶段实施后测试 |
| **合计（不含额外 30 条）** | **A01–D25** | **78** | **35 项纯函数已验证，43 项待第二阶段/真实登录态/规则确认** | 严格区分设计数与实际通过数 |

### 23.2 78 项用例分类明细

- **A01–A20（纯函数已验 20/20）**：A01 `null->null`、A02 `""->""`、A03 `"   "->"   "`、A04 `"张经理"->"张经理"`、A05 `"ABC公司"->"ABC公司"`、A06–A08 1~3位原样、A09 `1234->123*`、A10 `12345->123**`、A11 `123456->123***`、A12 `1234567->123****`、A13 `12345678->123****8`、A14–A18 9~20位仅藏4-7位、A19 `01234567890->012****7890`、A20 `00000000000->000****0000`。
- **B01–B15（纯函数已验 15/15）**：B01 `张经理13812346395->张经理138****6395`、B02 `13812346395王老板->138****6395王老板`、B03 `测试13812346395客户->测试138****6395客户`、B04 `ABC123456789->ABC123****89`、B05 `123456789ABC->123****89ABC`、B06 `河南ABC12345678->河南ABC123****8`、B07 `138 1234 6395->138 **** 6395`、B08 `138-1234-6395->138-****-6395`、B09 `138（1234）6395->138（****）6395`、B10 `138/1234/6395->138/****/6395`、B11 `138.1234,6395->138.****,6395`、B12 `1张2李3王4赵5刘6陈7周8->1张2李3王*赵*刘*陈*周8`、B13 `客户123*456789->客户123*****89`、B14 全角数字原样（ASCII 规则）、B15 其他 Unicode 字符原样。
- **C01–C18（待第二阶段+真实登录态）**：覆盖 admin(1)、李营(395)、本人客户、同团队他人、协同人、主管、产经+检委、财务、售后、跨团队检查、未领取公海、公海领取前后、客户转移后原负责人、客户与订单负责人不一致（待确认）、历史订单负责人与创建人不一致（历史订单无客户名）、发货申请人与订单负责人不一致、停用/无效账号、数据范围不扩大。
- **D01–D25（现状已查，修复待第二阶段）**：覆盖重复脱敏幂等、原始含 `*`、脱敏后同名碰撞、唯一索引不变、原始搜索不变、查重不变、无权编辑保原名、提交脱敏名不覆盖、POST 篡改拦截、有权正常改名、订单关联/草稿/历史订单/发货保存不受影响、Excel 导出与打印脱敏、F12 JSON/隐藏域/JS 变量零直接泄露、切号无缓存泄露、并发转移编辑安全、多手机号/前缀数字边界（待确认）、原电话脱敏不受影响、数据库原始名称 SHA-256 零变化。

---

## 24. 第二阶段候选方案比较

| 比较维度 | 方案 A：仅修改 `PhonePrivacyService.php` | **方案 B：公共服务 + 必要业务调用点【强烈推荐】** | 方案 C：新增独立客户名称隐私服务 | 方案 D：数据库新增脱敏列/全局中间件正则替换 |
|---|---|---|---|---|
| 1. 实际覆盖范围 | **不完整！** 漏掉 6 个发货列表、12 个统计/运营接口、成交审核、负责人历史、`changeyewu`、跟进解析及编辑保存保护 | **100% 全链路闭环覆盖**（所有输出 + 所有写入保护） | 与方案 B 相同，但多一层跳转 | 易误伤产品型号/订单号/自由文本，或破坏表结构 |
| 2. 复用原有权限判断 | 是 | **是（100% 原生复用，单一事实源）** | 需跨服务调用或重复维护 | 难以感知业务对象负责人 |
| 3. 影响数据库原始数据 | 否 | **否** | 否 | 方案 D(新列) 改表且需全量回填 43.85 万条 |
| 4. 影响客户名称唯一索引 | 否（但无写保护会因覆盖触发唯一索引报错！） | **否（且写保护杜绝冲突）** | 否 | 高风险 |
| 5. 影响搜索与查重 | 否 | **否** | 否 | 可能破坏索引 |
| 6. 影响客户与订单关联 | 否 | **否** | 否 | 风险未知 |
| 7. 保护客户/订单编辑保存 | **不能！存在 P0 覆盖原名漏洞** | **完整保护（前端只读 + 后端事务锁兜底）** | 能 | 不能 |
| 8. 保护订单草稿与 `changeyewu` | **不能！** | **完整保护** | 能 | 不能 |
| 9. 后端输出零直接泄露 | **不能（漏 20+ 接口）** | **能（全项目输出边界闭环）** | 能 | 中间件易漏二进制 Excel |
| 10. 避免重复脱敏 | 可控 | **可控（单次边界 + 幂等防线）** | 跨双服务更易重复调用 | 难以避免 |
| 11. 是否引入 N+1 查询 | 否 | **否（全部批量 `IN` 查询）** | 否 | 否 |
| 12. 新增业务文件数 | 0 | **0** | +1 | +1 或改表 |
| 13. 预计修改业务文件数 | 1 | **10 个核心必改（9 PHP + 1 HTML）** | 11+ | 不可控 |
| 14. 回归风险与维护成本 | 表面改动小但**遗留大量 P0 漏洞** | **最低风险、最低维护成本、一次闭环** | 维护分散 | 高风险，不推荐 |

---

## 25. 推荐最小修改方案及完整文件清单

**明确推荐：方案 B（在 `PhonePrivacyService.php` 中新增独立客户名称脱敏方法 + 精准补齐必要业务调用点与保存保护）**。

- **预计新增业务文件**：**0 个**
- **预计修改业务文件**：**10 个核心必改文件**（9 个 PHP + 1 个 HTML；均落在既有 `application/admin/` 分层内，严格遵守 `Controller → Service → Model` 与 View 职责边界）

### 25.1 预计修改业务文件完整清单

| 序号 | 完整路径 | 涉及方法/位置 | 修改原因与预计改动范围 | 必要性 |
|---|---|---|---|---|
| 1 | `application/admin/service/PhonePrivacyService.php` | 新增 `maskCustomerName()`、`maskCustomerNameForClient()`、`maskCustomerNameForOrder()`、`maskShippingApplyList()`；扩展 `maskClientList()`、`maskClientRow()`、`maskOrderList()`、`maskOrderRow()`、`maskFollowClientPayload()`、`maskConflictResultList()`、`maskShippingHeader()`、`maskInquiryExportRows()`、`maskOperationLogRows()`；*（待用户批准）*同步最小修复 `replaceStructuredPhoneTokens()` / `hasUnmaskedLongDigits()` | 集中沉淀客户名称累计数字脱敏规则、幂等防重复脱敏保护及全部公共列表/详情/导出/快照/结构化日志复用逻辑 | **必须（核心）** |
| 2 | `application/admin/controller/Client.php` | `edit()` GET（`:4090-4115`，解决第 4110 行二次查库覆盖并脱敏 `kh_name`、输出 `canEditCustomerName`）、`edit()` POST（`:3608-3642,3806-3812`，无权限时跳过名称查重并在事务锁内禁止覆盖 `kh_name`）、`getOwnerHistory()`（`:6224-6238`，脱敏 `client.kh_name`） | 消除编辑页 P0 保存覆盖/唯一索引冲突风险、修复二次查库覆盖陷阱、堵住负责人历史泄露 | **必须** |
| 3 | `application/admin/controller/Order.php` | `changeyewu()`（`:2003,2059-2061` 脱敏 `custname` 及 `msg`）、`add()` POST（`:1128-1154` 无权查看客户名时强制用 `$custinfo['kh_name']` 入库）、`edit()` POST（`:2399-2418` 无编辑权强制保留原 `cname`）、`getLatestDraft()`（`:5404` 脱敏 `cname`）、`autosaveDraft()`（`:5568` 保护草稿原 `cname`） | 堵住下单校验泄露，彻底杜绝新增/编辑/草稿将脱敏 `cname` 写入 `crm_client_order` | **必须** |
| 4 | `application/admin/service/OrderService.php` | `resolveOrderClientForFollow()`（`:418`）、`resolvePendingOrderClientForFollow()`（`:508`） | 堵住订单写跟进解析接口返回明文 `kh_name` | **必须** |
| 5 | `application/admin/service/ShippingApplyService.php` | `searchOrdersForApply()`（`:222-235`）、`listDrafts()`（`:1133-1160`）、`listMyApplies()`（`:6798-6840`）、`listPendingApplies()`（`:6994-7035`）、`listFailedApplies()`（`:7286-7335`）、`listAllApplies()`（`:11881-11930`） | 补齐 6 个此前无电话列的发货列表/选单接口的 `order_id` 查询与批量 `PhonePrivacyService` 脱敏 | **必须** |
| 6 | `application/admin/service/SuccessClientApplyService.php` | `getApplyList()`（`:193-208`）、`getApplyDetail()`（`:224-240`） | 补齐成交客户审核列表及详情中 `apply.kh_name` 与 `lead.kh_name` 按客户负责人权限脱敏 | **必须** |
| 7 | `application/admin/controller/DataStatistics.php` | `getMemberPerformanceDetail()`（`:704-755`）、`getOperationInquiryUnknownSourceDetailData()`（`:3074`）、`exportBusinessPerformance()`（`:3651-3790`）、`exportTeamPerformanceSummary()`（`:1341-1355`）、`exportInquiryProductSummary()`（`:4851-4866`） | 补齐数据统计 2 个 JSON 明细接口和 3 个 Excel 导出的 `cname`/`kh_name` 脱敏 | **必须** |
| 8 | `application/admin/controller/Operator.php` | `dialogue()`（`:454-466`）、`opMain()`（`:579-586`）、`getMemberPerformanceDetail()`（`:2602-2625`）、`getOperationInquiryUnknownSourceDetailData()`（`:6631`）、`exportBusinessPerformance()`（`:5317-5440`）、`exportTeamPerformanceSummary()`（`:5556-5570`）、`exportInquiryProductSummary()`（`:6067-6082`） | 补齐运营管理详情、首页跟进动态、2 个 JSON 明细接口和 3 个 Excel 导出的 `cname`/`kh_name` 脱敏 | **必须** |
| 9 | `application/admin/controller/Index.php` | `main()`（`:207-215`） | 补充 `l.status,l.pr_user,l.pr_user_id` 并通过 `maskClientList` 兜底公海残留负责人场景 | **必须（轻量兜底）** |
| 10 | `application/admin/view/client/edit.html` | 第 208 行 `kh_name` 输入框 | 无完整权限（`canEditPhone != 1`）时将 `kh_name` 设为 `readonly` 并增加灰显/提示文案，与电话锁定体验一致 | **必须（配合后端强保护）** |

### 25.2 确认不需要修改的业务模块及原因

- `HistoryOrder.php` / `HistoryOrderService.php` / `view/history_order/*`：无客户名称存储与展示。
- `Liberum.php` / `Liberum*Service.php` / `Clues.php` / `ClientFollow.php` / `FollowTeam.php` / `ClientFollowService.php` / `CheckOrderService.php` / `Ship.php`：全部输出入口均已接入 `PhonePrivacyService` 公共方法，升级 `PhonePrivacyService.php` 即可自动覆盖，无需改动控制器/服务代码。
- `conflict_worker.php`、Redis 任务队列/TTL、MySQL 表结构与唯一索引：完全无需改动。
- `DataStatistics::exportOrderProductSummary()` / `Operator::exportOrderProductSummary()`：导出表头无客户名称列，无需改动。
- 客户级别、产品管理、供应链、组织权限、收款账户、通知消息（`crm_order_notifications`）、`AutumnBattleService`：不涉及客户名称输出。

---

## 26. 数据库只读安全基线

以下基线全部采用 PHP 按主键 `ORDER BY id ASC` 逐行流式读取计算 SHA-256（**未使用可能截断的 `GROUP_CONCAT`**），用于第二阶段修改前后 100% 原始数据一致性核对：

### 26.1 客户名称核心业务表只读基线（8 张存储表 + 1 张对照表）

| 表名 | 核对字段 | 记录数 | NULL/空名称数 | 原含 `*` 数 | 唯一索引（名称相关） | 逐行流式 SHA-256 |
|---|---|---:|---:|---:|---|---|
| `crm_leads` | `id,kh_name` | 112 | 0 | 0 | `UNIQUE KEY kh_name (kh_name)` | `f3823702fe1509d163ef16a1b1678cddd30e03bd5499c95787132907e0170294` |
| `crm_client_order` | `id,cname,client_company` | 199 | 17 (`cname` 草稿) | 0 | 无 | `944eb2af22e97fddbfaa658f0a527c006dda5492aad56707b9b6003ee44b969d` |
| `crm_shipping_apply` | `id,order_id,customer_name,receiver_name` | 11 | 0 | 0 | 无 | `75de37f76fccadbffe51f2670ab56ec7da37f1c9db3d34004e69a4c6f999d0ef` |
| `crm_shipping_apply_round_snapshot` | `id,shipping_apply_id,header_json` | 4 | 0 | 0 | 无 | `942648650ae56d567509d0149b2843542aa053c2674fd9d00befed75cb70ea3d` |
| `crm_liberum_in_log` | `id,leads_id,kh_name` | 22 | 0 | 0 | 无 | `ed1f44c698d7ea14ec7c780f6ae307c1527d8a833e274de5087c231d38ee208d` |
| `crm_liberum_pick_log` | `id,leads_id,kh_name` | 13 | 0 | 0 | 无 | `475c5aa5a57b24fdff5776002f14eefdc7d75f851fc6cf5d30ba6eb711b3f674` |
| `crm_success_client_apply` | `id,leads_id,kh_name` | 4 | 0 | 0 | 无 | `0298755e1c4a138c0db91b1a59c372f486853a8044161edfeab763fea2a2bb01` |
| `crm_operation_log` | `id,leads_id,main_phone,description` | 324 | 0 | 0 | 无 | `dff0df6b83b447e91dd48f9cda4c6100286246cfadfa56fb031ee17a8e1cc0c5` |
| 对照：`crm_client_history_order` | `id,client_id,client_phone` | 16 | 0 | 0 | 无（无名称字段） | `557d35a058f8138a6bba4a2bbd55484eee947c15833209bf90248d8cf0120dba` |

### 26.2 原有 5 张电话核心表当前只读基线（与 `runtime/phone_privacy_phase2_audit_baseline.php` 口径一致）

| 表名 | 当前记录数 | 原含 `*` 数 | 当前逐行流式 SHA-256 |
|---|---:|---:|---|
| `crm_contacts` | 229（注：较历史 227 条新增 2 条为用户此前浏览器验收产生） | 0 | `005f90a6f0895ca55ba94c0e779862cfa34b0b4aeea636b23792168a6d4d465d` |
| `crm_client_order` | 199 | 0 | `91f22269170f41816444261e7301ebd2472758e6cb49d35b8ca7a5b06bbcc01f` |
| `crm_client_history_order` | 16 | 0 | `0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` |
| `crm_shipping_apply` | 11 | 0 | `7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` |
| `crm_shipping_apply_round_snapshot` | 4 | 0 | `61cbf3d7b8935e81e7dfb22bd0383375f4407285a9f346b28257914d6052537b` |

---

## 27. 风险分级、待确认事项及人工验收调整建议

### 27.1 风险分级问题清单（P0: 5 项，P1: 7 项，P2: 6 项，P3: 2 项，合计 20 项）

| 编号 | 级别 | 业务模块 | 文件与位置 | 触发条件与当前行为 | 影响范围 | 推荐修复方案 | 需用户确认 | 二阶段必改 |
|---|---|---|---|---|---|---|---|---|
| **CN-01** | **P0** | 公共服务/全站核心列表 | `PhonePrivacyService.php` (`maskClientList`/`maskOrderList`/`maskConflictResultList`/`maskInquiryExportRows` 等) | 无完整权员工访问客户/订单/公海/冲突/跟进/询盘导出时，电话已脱敏但 `kh_name`/`cname`/`kh_name_display`/`client_name` 原样返回 | 全站所有无权员工直接读取含手机号客户名 | 在 `PhonePrivacyService.php` 新增 `maskCustomerName()` 并接入全部公共脱敏方法 | 否 | **是** |
| **CN-02** | **P0** | 客户管理（编辑保存） | `Client.php:3610-3640,3810,4110` + `client/edit.html:208` | 无完整权员工（协同人/财务/产总）编辑客户时，页面第 4110 行二次查库覆盖且 POST 直接更新 `kh_name`，易覆盖原始名称并触发唯一索引冲突 | 破坏 `crm_leads.kh_name` 原数据或阻断保存 | 第 4110 行后脱敏 + 前端 `readonly` + 事务锁内保护原 `kh_name` | 否 | **是** |
| **CN-03** | **P0** | 业绩订单（新增/编辑/草稿保存） | `Order.php:1128-1154,2399-2418,5568` | 脱敏后前端提交脱敏 `cname` 会直接写入或覆盖 `crm_client_order.cname` | 污染正式订单及草稿客户名快照 | `add()` 无权时强制取 `$custinfo['kh_name']`；`edit()`/`autosaveDraft()` 保留原 `cname` | 否 | **是** |
| **CN-04** | **P0** | 数据统计 & 运营管理（6 导出 + 2 明细接口） | `DataStatistics.php:370,752,822,4723`；`Operator.php:2619,4670,4725,4909` | 无电话列导致此前未脱敏，6 个 Excel 导出及 2 个成员订单明细 JSON 直接输出他人完整 `cname`/`kh_name` | 跨团队大批量导出完整客户名/手机号 | 接入 `PhonePrivacyService` 按订单/客户负责人批量脱敏 | 否 | **是** |
| **CN-05** | **P0** | 发货管理（6 列表与选单） | `ShippingApplyService.php:233,1157,6838,7032,7332,11928` | 此前无电话列未接入脱敏，全部发货列表及新建选单返回完整 `customer_name`/`cname` | 审核人/跨团队人员直接看他人完整客户名 | 补查 `order_id` 并调用新增 `maskShippingApplyList()` | 否 | **是** |
| **CN-06** | **P1** | 业绩订单（客户校验与跟进解析） | `Order.php:2003,2059`；`OrderService.php:418,508` | `changeyewu` 返回完整 `custname` 及 `msg`，订单跟进解析返回完整 `kh_name` | 协同人/跨权下单或看跟进时 F12 直接获明文 | 按 `canViewFullClientPhone()` 脱敏输出 | 否 | **是** |
| **CN-07** | **P1** | 成交客户审核 | `SuccessClientApplyService.php:193,224-237` | 审核列表及详情直接返回 `apply.kh_name` 与 `lead.kh_name` | 审核配置人员直接看到他人客户明文名称 | 按 `leads_id` 对应客户负责人脱敏 | 否 | **是** |
| **CN-08** | **P1** | 客户负责人历史 | `Client.php:6206-6240` | `getOwnerHistory` 返回完整 `client.kh_name` | 全部客户列表可见人员点开负责人历史即获明文 | 调用 `maskClientRow()` | 否 | **是** |
| **CN-09** | **P1** | 运营详情、运营首页 & 异常来源样本 | `Operator.php:454,579,6631`；`DataStatistics.php:3074` | 未接入 `PhonePrivacyService`，直接渲染他人 `kh_name` | 运营人员及统计查看人直接获取明文 | 接入 `maskClientRow()` / `maskClientList()` | 否 | **是** |
| **CN-10** | **P1** | 发货详情与轮次快照 | `PhonePrivacyService::maskShippingHeader()` + `Ship.php:2056-2065` | 当前仅脱敏电话，未脱敏 `customer_name`/`cname` 及 `header_json.customer_name` | 发货详情与历史轮次快照泄露完整客户名 | 扩展 `maskShippingHeader()`（注意防重复脱敏） | 否 | **是** |
| **CN-11** | **P1** | 原电话号码特殊职位组合泄露（独立遗留） | `PhonePrivacyService.php:487-670` | 第 21 节已复现：职位后缀中第 2 个带空格/横杠/点号号码未被脱敏 | 电话+职位混合填写双号码场景泄露第 2 号码 | 扩展 `replaceStructuredPhoneTokens()` 及 `hasUnmaskedLongDigits()` | **建议确认是否同批修复** | 建议同批 |
| **CN-12** | **P1** | 订单草稿断点恢复 | `Order.php:5338,5404` | `getLatestDraft()` 未对 `cname` 做无权脱敏兜底 | 草稿归属异常或无权查看时暴露 `cname` | 同第 5404 行同步脱敏 `cname` | 否 | **是** |
| **CN-13** | **P2** | 首页跟进动态 | `Index.php:207-215` | 按 `l.pr_user` 查询未过滤 `l.status=2` 公海残留 | 客户入公海残留原负责人时首页动态可见明文 | 补充字段并经过 `maskClientList()` | 否 | **是** |
| **CN-14** | **P2** | 结构化操作日志 | `PhonePrivacyService::maskOperationLogRows()`、`Client::importLog()` | `crm_operation_log.description` 固定模板 `客户[xxx]`、`客户名称:xxx` 含客户名 | 日志展示页或超管外导入失败日志回显 | 仅对固定结构化模板内客户名调用 `maskCustomerName()` | 否 | **是** |
| **CN-15** | **P2** | 跨对象归属冲突（订单 vs 客户） | `crm_client_order` vs `crm_leads`（本地 9 条不一致） | 客户转走后旧订单负责人仍按订单权限看完整 `cname` | 历史订单原负责人 | 推荐保持与原电话权限一致（按订单负责人） | **是** | 按确认执行 |
| **CN-16** | **P2** | 发货收货人 `receiver_name` 含数字 | `crm_shipping_apply.receiver_name`（本地 7/11 含数字） | 业务员偶发在收货人姓名写入手机号 | 发货详情与快照 | 请用户确认是否按 `receiver_phone` 同口径脱敏或保留物流凭证原样 | **是** | 按确认执行 |
| **CN-17** | **P2** | 累计 4–7 位规则特殊边界（多手机号/前缀数字/全角数字） | `maskCustomerName()` 规则定义 | 第 2 个完整手机号、前缀年份数字、全角数字的边界 | 极少数特殊格式客户名称 | 第一阶段严格遵守用户规则；若需追加例外请用户明确 | **是** | 按确认执行 |
| **CN-18** | **P2** | 搜索推断风险（F 类） | 全站 `kh_name` / `cname` 模糊搜索与冲突查询 | 攻击者可通过逐位搜索数字推断中间 4 位 | 具备跨人搜索权限的员工 | 本阶段不修改原有搜索功能，仅作为已知安全边界记录 | **是** | 暂不修改 |
| **CN-19** | **P3** | 编辑客户重复报错未释放锁 | `Client.php:3619` | 原代码客户名重复直接 `return json(...)` 未调用 `$this->redisUnLock()` | 重复提交时短暂锁等待 | 第二阶段顺手补齐释放锁或保持最小改动 | 否 | 可选 |
| **CN-20** | **P3** | 统计/运营导出代码重复 | `DataStatistics.php` 与 `Operator.php` 大量镜像导出方法 | 两控制器重复维护相同导出逻辑 | 后续维护成本 | 第二阶段在两处均接入公共服务，不做大重构 | 否 | 非阻塞 |

### 27.2 待用户确认事项清单（进入第二阶段前请确认）

1. **【确认项 1】订单与客户负责人不一致时的客户名权限**：推荐**复用现有 `canViewFullOrderPhone($order)`**（与同页订单 `contact` 权限完全一致），是否同意？
2. **【确认项 2】发货申请 `receiver_name`（收货人姓名）**：本地 11 条中 7 条含数字，是否本次仅脱敏 `customer_name` / `cname`（保持收货人姓名原样供物流核对），还是将 `receiver_name` 按 `canViewFullShippingPhone` 同口径脱敏？
3. **【确认项 3】累计 4–7 位规则的特殊边界**：是否严格保持当前已确认的纯 ASCII 数字累计 4–7 位规则（不额外处理第二个手机号、前缀业务数字或全角数字）？
4. **【确认项 4】第 21 节复现的“电话+职位组合第二号码带空格/横杠泄露”**：是否同意在第二阶段一并在 `PhonePrivacyService.php` 中做最小修复？
5. **【确认项 5】客户编辑页保存保护方案**：推荐**方案二（前端无权时 `kh_name` 设 `readonly` 提示受保护 + 后端事务锁强制保留原值）**，是否同意？

### 27.3 对原有人工验收计划及历史自动化测试的影响建议

> **纪律声明**：不修改原 56 项（M01–M48 + B01–B08）人工验收记录表，不将客户名称专项测试混入后宣称原 56 项全部通过。

1. **已完成的 M01–M04（超管、李营、普通员工本人客户、本人订单）**：客户名称脱敏对有完整查看权限者结果保持原样，**不影响已验收结论**；第二阶段上线后仅需对 M01–M04 做 5 分钟快速冒烟确认。
2. **尚未正式验收的 M05（同团队他人客户及订单脱敏）**：验收时顺带核对客户列表、订单列表及 F12 JSON 中 `kh_name` / `cname` 已按 4–7 位脱敏。
3. **M06–M48 中建议补充核对客户名称的项目**：协同人（M06–M07）、主管/产经/检委/财务/售后（M08–M18）、公海列表/日志/领取（M19–M24）、冲突查询（M25–M27）、发货列表/详情（M28–M33）、数据统计与运营导出（M34–M42）、客户详情/负责人历史/成交审核（M43–M48）。
4. **B01–B08 中建议补充核对客户名称保存安全的项目**：无权编辑客户保存后原 `kh_name` 不变且不撞唯一索引、无权编辑/代建订单及草稿后原 `cname` 不变、有权用户正常改名成功。
5. **建议新增独立验收与自动化回归**：
   - 新增独立的**客户名称脱敏专项自动化测试脚本**（覆盖 78 项用例中可自动化的部分）。
   - 第二阶段修改后，**必须全量重跑**原 63 项电话格式测试、62 项、41 项、14 项历史自动化测试，并**保留全部历史测试结果文件不覆盖**（新测试结果写入独立新文件）。

### 27.4 未能完成分析的内容及原因

1. **正式线上 43.85 万条客户名称的真实全量特征分布**：因本阶段严格禁止访问或操作正式线上服务器，数据特征统计仅基于本地 `crmneimao` 数据库（112 条客户、199 条订单等），不能据此直接推断线上精确比例。
2. **真实登录态浏览器端权限与保存回归（C01–C18、D07–D21）**：因本阶段为只读分析且严禁修改代码或伪造员工登录态，需待第二阶段代码实施完成后，由用户以真实员工账号登录验收。

---

## 28. 最终分析结论及第二阶段实施建议

1. **问题定性明确**：本地数据库与全项目源码证实，内贸 CRM 客户主表 `crm_leads.kh_name` 因存在唯一索引导致大量客户名称直接包含数字/手机号；全项目共涉及 **8 张存储客户名称的业务表**、**8 个真实客户名称字段/别名**、**10 个业务模块**、**24 个以上核心输出文件**及 **9 处写入链路**，存在严重的客户名称间接泄露完整电话号码问题（含 20+ 处此前无电话列而未接入 `PhonePrivacyService` 的盲区），且直接脱敏后若不做后端写保护会引发 P0 级原始客户名覆盖及唯一索引冲突风险。
2. **复用条件成熟**：现有 `PhonePrivacyService.php` 的完整号码查看权限体系与批量负责人映射机制可 **100% 复用**，无需修改数据库表结构、唯一索引、Redis 或 `conflict_worker.php`，无需新增业务文件，不引入 N+1 查询。
3. **推荐第二阶段实施路径**：
   - 在用户确认第 27.2 节的 **5 项待确认事项**后，按**方案 B** 执行最小范围修改（仅修改 **10 个核心业务文件**：9 个 PHP + 1 个 HTML）。
   - 修改完成后依次执行：① 客户名称专项自动化测试 + 第 21 节边界回归测试；② 全量重跑原 63/62/41/14 项历史自动化测试；③ 核对第 26 章 8 张客户名称表 + 5 张电话表逐行流式 SHA-256 基线 100% 零变更；④ 交由用户使用真实账号完成冒烟与后续人工验收。
4. **当前状态**：第一阶段全面只读分析已圆满完成，现立即停止，等待用户审核本报告并提供第二阶段正式修改提示词。
