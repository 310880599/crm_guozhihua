# 内贸 CRM 第二阶段实施报告：刘彪 C 端运营范围统一与“我的数据”等入口修复

> 实施性质：第二阶段代码修改与本地只读验证（未修改 `Products/main`、未修改数据库结构或生产配置、未执行 `git commit`/`push`/部署、未修改账号密码或伪造浏览器登录态）。

---

## 一、工作区与本地库核实基线

| 核验项 | 实际结果 |
|---|---|
| 工作区绝对路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 分支 | `master` |
| Git HEAD | `8c37213ef4052036dd5ef98a00e6ab7bcbec2b2a` |
| 修改前 `git status` | 仅存在未跟踪的一阶段审计报告 `docs/内贸CRM_我的数据与产品分析_运营人员逐人对账只读审计报告.md`（已保留） |
| 本地数据库 | `config/database.php` 指向 `crmneimao`（内贸版 CRM），PHP `7.4.3` |
| 刘彪账号核实 | `admin_id = 317`，`group_id = 12`（运营），`is_open = 1`（启用），`inquiry_id = 12`，`port_id = ''`，`org = ',豫工,'` |
| C 端渠道核实 | `crm_inquiry.id = 12`，`inquiry_name = 'C端'` |

---

## 二、改动文件清单与核心业务规则

### 2.1 新增与修改文件

1. **新增 `application/admin/service/OperatorInquiryScopeService.php`**
   - 集中封装运营人员询盘范围判定与安全参数绑定，避免在各控制器/服务中重复拼接 SQL：
     - `isCEndWholeChannelManager(array $adminInfo): bool`：严格校验 `admin_id === 317`、`group_id === 12`、`is_open === 1`、`inquiry_id === 12` 四项条件同时满足，**不依赖 `username` 姓名判断身份**。
     - `resolveScope(array $adminInfo): array`：
       - 刘彪特例 → `mode = 'whole_channel'`，`inquiry_id = 12`（不限制端口，涵盖已分配端口、未分配运营的端口及 `port_id` 为空的 C 端询盘，绝不查非 C 端）；
       - 已配置 `inquiry_id` 且 `port_id` 非空的启用账号 → `mode = 'channel_ports'`（保持原有渠道与端口交集）；
       - 其他未配置端口的运营账号（或停用/未配渠道账号）→ `mode = 'empty'`（强制返回空集，杜绝越权放开整渠道或全组织）。
     - `applyScopeToQuery($query, array $scope, string $alias = '', string $bindPrefix = 'op_scope')`：统一使用安全参数绑定（`FIND_IN_SET(:prefix_p0000, port_id) > 0`），采用定长 4 位零填充参数名（`p0000..p9999`）规避 ThinkPHP 5.1 `getRealSql()` 短前缀替换冲突（如 `:key_1` 误命中 `:key_10`）。
     - `appendOtherFollowerRowsForCEndManager(...)`：仅为刘彪特例在 `Operator/perPanel` 左侧业务汇总与团队汇总中补充统计“同 C 端范围 + 同时间 + `status=1`，但跟进人不在本组织启用 10/11 组业务员集合内”的有效询盘，归类标注为 `其他角色/历史跟进人`（有 `pr_user` 时保留姓名并标为 `(其他角色/历史跟进人)`，团队汇总归入 `其他角色/历史跟进人`），**不全局放宽其他运营人员的角色过滤条件**。

2. **修改 `application/admin/controller/Operator.php`**
   - `perSearch()`（我的询盘列表）：改用 `OperatorInquiryScopeService::resolveScope()` + `applyScopeToQuery()`，修复原先对任意空 `port_id` 运营放开整渠道的问题；仅刘彪按整个 C 端查询，其他空端口运营返回空列表。
   - `getPerPanelData()` 与 `getLeadsSubQuery()`（我的数据 `Operator/perPanel`）：
     - 运营组（`group_id = 12`）统一走 `OperatorInquiryScopeService`：
       - 刘彪：业务员汇总、团队汇总、询盘产品汇总三张表统一按 `inquiry_id = 12`（不限端口）、同一时间和 `status = 1` 口径统计，并调用 `appendOtherFollowerRowsForCEndManager()` 保留非 10/11 组及禁用/历史跟进人的 C 端有效询盘；保留已软删历史产品在“我的数据”中的原有计数口径；
       - 其他空端口运营：三张表直接返回空数组 `[]`；
       - 已配端口运营：在顶层 Query 直接施加参数化范围条件（避开 ThinkPHP 5.1 闭包丢失 `whereRaw` 参数绑定的框架缺陷），保持原有渠道端口交集与角色口径；
       - 超级管理员及其他非 10/11/12 角色：原有逻辑不变。
   - `main()` 与 `getPanelData()`（运营首页 `Operator/main`）：
     - 同步使用 `OperatorInquiryScopeService` 修正三处个人统计：最近跟进动态（`$result`）、跟进数据（`$all_count`/`$today_count`/`$genjinlv`，保留 `status=1, issuccess=-1` 及今日 `last_up_time` 口径）、个人本月询盘（`$xp_count`，保留本月 `status=1` 及 `at_time OR to_kh_time` 口径，并修复原 `getPanelData()` 中 `$current_admin_info` 未定义导致查不到当前账号最新配置的问题）；
     - 组织级汇总（`yw_data`、`yy_data`、`oper_prod`、`order_prod`、`total_inquiry_stats`）保持原样，未误改为个人汇总。

3. **修改 `application/admin/service/OperatorInquiryExportService.php`**
   - `buildBaseQuery()` 第 9 步改用 `OperatorInquiryScopeService::resolveScope()` + `applyScopeToQuery()`，与 `Operator::perSearch()` 共用同一范围规则。
   - 已核对后台异步导出 Worker 链路（`Operator::createExportTask()` → `OperatorExportTaskService::createTask()` → `export_operator_worker.php` → `OperatorExportTaskService::executeClaimedTask()` → `OperatorInquiryExportService::exportToXlsxFile()`）：Worker 始终按任务 `owner_admin_id` 实时从数据库 `admin` 表解析身份上下文（`resolveOperatorContext($adminId)`）并传入 `buildBaseQuery()`，且打包发布前再次实时复核权限，不存在“创建任务时正确、后台执行时放宽”的风险；原有状态筛选、返单排除、脱敏（`PhonePrivacyService`）和主键游标分批异步导出机制完整保留。

---

## 三、逐项验证结果（本地库只读 + 内存/临时表隔离验证）

### 3.1 PHP 7.4 语法检查

- `php -l application/admin/service/OperatorInquiryScopeService.php` → `No syntax errors detected`
- `php -l application/admin/service/OperatorInquiryExportService.php` → `No syntax errors detected`
- `php -l application/admin/controller/Operator.php` → `No syntax errors detected`

### 3.2 刘彪（`admin_id=317`）多时间窗口与全入口验证

| 样本窗口 | 唯一 `status=1` 询盘 ID | `perPanel` 业务员汇总合计 | `perPanel` 团队汇总合计 | `perPanel` 产品汇总合计（有产品名） | 核验结论 |
|---|---|---:|---:|---:|---|
| 全量样本（`2025-08-01 ~ 2026-12-31`） | `[5, 39, 100, 114]`（共 4 条） | **4** | **4** | **4** | 通过；左侧明细为 `郭志华(自己的团队11):2`、`魏红岩(扬帆队):1`、`安晓娜(其他角色/历史跟进人):1`，`id=5` 未漏计；产品为 `全地形消防车111:2`、`养护器:1`、`光伏板清洗机22222:1`（保留软删产品 `ID:29` 原有口径） |
| `2026 全年`（`2026-01-01 ~ 2026-12-31`） | `[39, 100, 114]`（共 3 条） | **3** | **3** | **3** | 通过 |
| `2026-03`（`2026-03-01 ~ 2026-03-31`） | `[39]`（共 1 条） | **1** | **1** | **1** | 通过 |
| `2026-07-03` | `[100]`（共 1 条） | **1** | **1** | **1** | 通过 |
| `2026-08-20` | `[]`（0 条） | **0** | **0** | **0** | 通过 |

### 3.3 刘彪统计、列表、导出一致性与差异说明

- `Operator::perSearch()`（我的询盘列表）全量区间返回 ID：`[5, 39, 65, 100, 114]`（共 5 条），`inquiry_id` 唯一值为 `[12]`，**0 条非 C 端询盘**。
- `OperatorInquiryExportService::buildBaseQuery()` 全量区间返回 ID：`[5, 39, 65, 100, 114]`（共 5 条），与列表 100% 一致，**0 条非 C 端询盘**。
- **列表/导出与 `perPanel` 统计的差异逐项解释**：
  1. **`status` 口径差异（5 条 vs 4 条）**：`perPanel` 固定统计 `status = 1`（有效客户），排除公海客户 `id = 65`（`status = 2`）；`perSearch` 与导出在未手动选择状态筛选时返回全部状态（含 `status = 2` 公海），传入 `status = 1` 筛选后返回 `[5, 39, 100, 114]`（共 4 条），与 `perPanel` 完全一致。
  2. **返单排除规则**：`perSearch` 与导出调用 `applyInquirySummaryExcludeRepeatLead` / `applyRepeatLeadExclusion` 排除 `source='返单'`、`xs_source='返单'` 或 `inquiry_id` 对应“返单”渠道的记录；当前本地库 C 端（`inquiry_id=12`）5 条记录均不命中返单条件，故返单规则在本地样本中未产生额外扣减（若生产库存在 C 端询盘其 `source/xs_source='返单'`，列表与导出会按原有返单规则排除，而 `perPanel` 统计不排除）。
- **`Operator/main` 运营首页验证**：
  - 刘彪本月个人询盘 `xp_count = 0`（本地库 `2026-12` 无 C 端询盘，未溢出为全组织）；
  - 刘彪跟进数据（`status=1, issuccess=-1`）命中 C 端 `[100, 114]` 共 2 条；
  - 组织级汇总 `yw_data`（88 条）、`yy_data`（66 条）保持原有组织级口径，未被误改成个人汇总。

### 3.4 非刘彪空端口反例与隔离临时表验证（零库污染）

- **内存测试替身反例（5 组全部返回 `mode = 'empty'`、导出条数 = `0`）**：
  1. 其他运营空端口（`admin_id=999, group_id=12, is_open=1, inquiry_id=12, port_id=''`）
  2. 同名伪造（`admin_id=999, username='刘彪', group_id=12, is_open=1, inquiry_id=12, port_id=''`）——证实不依赖姓名判定
  3. `admin_id=317` 但 `is_open=0`（已禁用）
  4. `admin_id=317` 但 `group_id=10`（非运营组）
  5. `admin_id=317` 但 `inquiry_id=10`（非 C 端渠道）
- **会话级 `CREATE TEMPORARY TABLE` 隔离验证（执行后已立即 `DROP`）**：
  - 构造 C 端空串端口（`9001`）、C 端 `NULL` 端口且空产品名（`9002`）、C 端未分配运营端口 `999`（`9003`）、竞价非 C 端（`9004`）、C 端公海空端口（`9005`）：
    - 刘彪导出命中 `[9001, 9002, 9003, 9005]`，严格排除非 C 端 `9004`；
    - 刘彪 `status=1` 全部有效询盘数 = `3`（含空产品名 `9002`），有产品名的询盘数 = `2`（`9001, 9003`），验证空产品名不进入产品分组且两口径分别核对；
    - 非刘彪空端口运营查询同一临时表 = `0` 条。

### 3.5 已有端口运营与超级管理员回归验证（全量样本 `2025-08-01 ~ 2026-12-31`）

| 账号 (`admin_id`) | `perPanel` 业务汇总 (`yw_list`/`yw_total`) | `perPanel` 产品汇总 (`oper_prod`) | 导出 `status=1` | 导出全状态 | 结论 |
|---|---:|---:|---:|---:|---|
| 丁振明 (`312`) | 43 / 43 | 50 | 50 | 57 | 无回归 |
| 李鹏辉 (`311`) | 9 / 9 | 12 | 12 | 12 | 无回归 |
| 张渊明 (`320`) | 3 / 3 | 4 | 4 | 5 | 无回归（11 端口参数绑定通过） |
| 关浩 (`319`) | 0 / 0 | 0 | 0 | 0 | 无回归（11 端口参数绑定通过） |
| 王腾 (`323`) | 0 / 0 | 0 | 0 | 0 | 无回归（10 端口参数绑定通过） |
| 晋明亮 (`321`) | 0 / 0 | 0 | 0 | 0 | 无回归（11 端口参数绑定通过） |
| 常卢鑫 (`313`) | 0 / 0 | 0 | 0 | 0 | 无回归 |
| 翟巧巧 (`314`) | 0 / 0 | 0 | 0 | 0 | 无回归 |
| 韩舒心 (`322`) | 0 / 0 | 0 | 0 | 0 | 无回归 |
| 杨康 (`406`) | 0 / 0 | 0 | 0 | 0 | 无回归 |
| `admin` (`1`，超管) | 88 | 0 | 0 | 0 | 原有权限与行为无变化 |

---

## 四、未完成的真实账号页面验收（需人工/测试环境真实登录确认）

本次严格遵守只读核验边界，未修改任何账号密码、未伪造真实浏览器登录态，也未启动线上异步导出 Worker，因此**以下项目尚未完成真实页面验收，不得视为页面验收已通过**：

1. 使用刘彪真实账号登录浏览器，逐页检查：
   - `Operator/perPanel`（我的数据）：切换“今天 / 本月 / 自定义历史区间”，确认左侧业务员汇总（含“其他角色/历史跟进人”显示样式）、团队汇总与右侧询盘产品汇总渲染正常、导出表格按钮正常；
   - `Operator/perList`（我的询盘）：列表分页、筛选、点击“导出全部数据”触发后台异步导出并下载核对 XLSX 文件内容与脱敏结果；
   - `Operator/main`（运营首页）：“我的询盘（月）”卡片、跟进数据、最近跟进动态及下方组织级统计正常渲染。
2. 使用真实非刘彪空端口运营测试账号（测试环境）登录验证“我的数据”“我的询盘”及导出均返回空结果。
3. 使用已配置端口的重点运营（丁振明、李鹏辉、张渊明等）和超管 `admin` 登录抽检页面展示无异常。

---

## 五、仍待后续单独处理的 `Products/main` 及其他边界外问题

按本次修改边界，以下问题**未在本次修改**，保留供后续单独排期处理：

1. `Products/main` 当组织下无可用运营配置时去掉 `whereRaw` 退化为全库查询的安全隐患（原审计 `P0-3`）；
2. `Products::getOperProdData` 使用 `WHERE p.is_deleted = 0` 破坏 `LEFT JOIN`、剔除已软删历史产品导致与 `perPanel` 产品数不一致（原审计 `P1-1`）；
3. `Products::productCategoryCount` 按 `product_name` 文本 JOIN `crm_products`，在同组织同名产品下导致销售产品厂家汇总翻倍计数（原审计 `P1-2`）；
4. `Products::getOrderProdData` 未过滤 `check_status = 2`、订单头与 `crm_order_item` 并存时跳过明细、且 `COUNT(o.id)` 未按 `SUM(oi.qty)` 统计产品件数（原审计 `P1-3`）；
5. `Products/main` 运营查询未限 `group_id = 12`、未隔离 `org`、禁用/未分配端口历史询盘回溯缺失及 `auth_rule.id=324` 菜单权限路径规范（原审计 `P1-4`/`P1-5`）；
6. `Operator/perPanel` 对非刘彪普通运营（如丁振明/李鹏辉/张渊明）和 `admin` 的非 10/11 组跟进人统一口径及 `at_time OR to_kh_time` 公海回捞跨月重复口径（需业务方确认后统一治理）。
