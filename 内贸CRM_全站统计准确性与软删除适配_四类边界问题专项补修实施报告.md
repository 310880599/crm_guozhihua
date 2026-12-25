# 内贸 CRM 全站统计准确性与软删除适配 —— 四类统计边界问题专项补修实施报告

---

## 第一章：实施结论

本轮任务在河南豫工机械**内贸版 CRM**（基线提交 `6cfcf908f8a27bb11080f4e339310d9487e21f4c`）上，针对上一轮全站统计改造后登记的 **4 类统计边界问题（PATCH-001 至 PATCH-004）** 完成源码核实、修改前缺陷复现、最小范围补修、专项自动化测试及既有 312 项自动化测试全量回归。

**核心实施结论：**
1. **PATCH-001（产品分析与运营成交订单权限边界）**：已确认并修复 `Products::resolveProductAnalysisOperatorScope()` 对所有非运营角色/停用账号/未登录身份默认返回 `null` 导致全公司数据越权的 P0 缺陷，以及 `Products::main()` 因 `auth_rule.id=324` 带 `/admin/` 前缀绕过 `Common::initialize()`、`productCategoryCount()`/`productCountryCount()` 允许外部伪造 `operatorScope`/`org` 或直接 HTTP 访问的风险；完整保留刘彪（`admin_id=317`）整 C 端权限与产品总监叶诗龙（`392`）全局权限；核实 `PersonOrderService` 中 `group_id IN (12,13,16)` 为既有合法设计，未擅自删除，并补齐了停用/无效登录 fail-closed 保护及 `Operator::personOrderSearch()` 的 `Operator/order` 菜单权限校验。
2. **PATCH-002（运营询盘多端口重复统计及三连屏下钻归属）**：已在 `OperatorInquiryScopeService` 统一抽取多端口解析与归属汇总算法，并同步落地到 `DataStatistics.php` 与 `Operator.php` 两个入口及 Excel Sheet1~4 导出。彻底区分渠道唯一询盘总数、人员归属次数与端口归属次数；修复第三屏按首端口 `break` 导致的跨运营端口错归（如 `'13,12'` 下钻丁振明却误归李鹏辉端口 `13`）；修复混合端口（正常已分配端口 + 停用/未分配/缺失端口）在虚拟分组中被无声丢弃以及 `FIND_IN_SET` 含空格漏匹配问题；修复 Sheet4 因 `LEFT JOIN crm_inquiry_port` 隐式转换丢失第二端口的问题。
3. **PATCH-003（产品分析真实销量与历史无明细订单兼容）**：彻底清除 `Products.php` 全部 4 处将 `qty=0`、`qty IS NULL`、`qty<0` 折算为 `1` 件销量的错误 SQL，并停止将无明细历史订单的订单笔数 `COUNT(o.id)` 直接混入产品件数 `SUM(qty)`；改为仅将真实正数 `qty > 0` 计入已知销量，单独暴露 `missing_qty_order_count`、`zero_qty_item_count`、`null_qty_item_count`、`negative_qty_item_count`、`negative_qty_sum` 及保留原始历史产品名称（含“等”/多产品分隔符归入 `历史多产品/未识别汇总`），并在 `main_content.html` 做最小条件附注展示。
4. **PATCH-004（团队与业务员业绩统计及导出 20000 条截断）**：在 `BusinessPerformanceSplitService` 实现基于稳定主键游标（`id > $lastId AND id <= $maxId ORDER BY id ASC`）的分批迭代与整型分（cents）零浮点误差累计器，彻底清除 `DataStatistics.php`（5 处）与 `Operator.php`（3 处）团队及业务员业绩统计和导出中的 `limit(20000)` / `limit(1000)` 硬截断；保留 `BusinessPerformanceSplitService::splitOrderProfit()` 协同人分摊与守恒规则，并对 Excel 原始明细 Sheet 增设单次同步安全上限显式拦截，禁止返回看似成功却截断的不完整文件。
5. **自动化验证结果**：新增专项测试 `tests/stats_boundary_patch_test.php` **160/160 PASS**；原有 3 套回归测试 **312/312 PASS**（`102 + 158 + 52`）；累计 **472 PASS / 0 FAIL / 0 SKIP**；7 个新增/修改 PHP 文件 `php -l` 全部通过；`git diff --check` 零告警；本地数据库 8 张核心业务表主键集合与字段内容 SHA-256 指纹前后 100% 一致，未执行任何 DDL，未自动执行 Git 提交、推送或部署。

---

## 第二章：本轮实际 Git 基线及工作区核验结果

实施前执行的 Git 基线核验结果如下：

| 核验项 | 实际结果 | 预期比对 |
|---|---|---|
| 当前工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | 一致 |
| 当前项目身份 | 河南豫工机械**内贸版 CRM**（本地库 `crmneimao`，Redis 前缀 `crm_in_`） | 一致 |
| 当前 Git 分支 | `master` | 一致 |
| 实际完整 HEAD | `6cfcf908f8a27bb11080f4e339310d9487e21f4c`（短提交号 `6cfcf90`） | 一致 |
| HEAD 提交说明 | `内贸CRM全站统计准确性与软删除适配：第二阶段实施存档，待统计边界补修与页面验收` | 一致 |
| 改造前初始工作区状态 | 干净（`git status --short` 为空） | 一致 |
| 前期 2 份报告与 3 份旧测试 | 已完整读取且保留原样、零改动 | 一致 |

---

## 第三章：PATCH-001 权限边界核实与补修

### 3.1 源码与数据库权限核实结果
1. **产品分析权限缺陷（确认 P0 越权）**：
   - 核查 `auth_rule` 表发现：`id=324`（产品分析）的 `href` 为 `/admin/products/main`，授权给 `auth_group.group_id IN (1, 12, 13)`（超级管理员、运营、产品总监）。但 `Common::initialize()` 按不带前缀的 `products/main` 匹配 `auth_rule`，导致所有已登录账号都绕过了 `Common::initialize()`！
   - 原 `Products::resolveProductAnalysisOperatorScope()` 中 `if ($isSuper || $groupId !== (int)$this->yygid) { return null; }` 将**所有非运营角色**（包括普通业务员 `325`、财务郭海波 `393`、主管加产经李营 `395`、团队主管）直接返回 `null`，等同超级管理员查询全公司销量。
   - `Products::productCategoryCount()` 与 `Products::productCountryCount()` 为 `public` 方法，既可被外部 HTTP 路由直接访问，又存在 `if (func_num_args() < 3)` 逻辑，外部传入 `operatorScope=null` 或伪造 `org` 即可直接覆盖服务端权限（实测普通运营丁振明 `312` 及停用运营账号 `315` 传入 `operatorScope=null` 均可查出全公司 `159` 件销量）。
2. **刘彪整 C 端特殊权限核实**：
   - `OperatorInquiryScopeService::isCEndWholeChannelManager()` 严格校验 `admin_id=317 AND group_id=12 AND is_open=1 AND inquiry_id=12`，不依赖姓名。本轮完整复用 `OperatorInquiryScopeService`，未散落重复硬编码。
3. **运营管理 → 成交订单（`PersonOrderService` & `Operator::personOrderSearch`）核实**：
   - 经核查数据库 `auth_rule.id=316`（`Operator/order`，成交订单）授权给 `group_id IN (1, 12, 13, 16)`（超管、运营、产品总监、售后主管），且对比历史提交 `5124c3d^` 重构前原 `Operator::personOrderSearch()` 代码，`$isSuper` 包含 `group_id = 12, 13, 16` 属于**既有、明确设计的全局查看权限**，本轮不擅自删减原有合法权限。
   - 但发现两处真实安全缺口：
     - `Operator::personOrderSearch()` 无独立 `auth_rule` 节点，无 `Operator/order` 菜单权限的账号可直接请求该接口；
     - `PersonOrderService::search()` 在未登录或停用账号导致 `$current_username === ''` 时，跳过 `pr_user` 过滤退化为查询全公司订单（fail-open）。

### 3.2 实施修复措施
1. **`application/admin/controller/Products.php`**：
   - 新增 `loadTrustedProductAnalysisAdmin()`：始终依据 `session('aid')` 实时查库 `admin` 表并校验 `is_open = 1`，无效/停用身份一律返回 `null`。
   - 新增 `hasProductAnalysisAccess()`：超管（`admin_id=1 / group_id=1 / username='admin'`）与产品总监（`group_id=13`）放行；其余角色实时查询 `auth_group.rules` 是否包含 `auth_rule` 中 `LOWER(TRIM(LEADING '/' FROM href)) IN ('admin/products/main', 'products/main')` 对应节点 ID，动态兼容后台扩展授权，不写死少数 `admin_id`。
   - 修复 `resolveProductAnalysisOperatorScope()`：未登录、停用账号或无菜单权限角色一律 fail-closed 返回 `['mode' => 'empty', ..., 'denied' => true]`；运营角色继续调用 `OperatorInquiryScopeService::resolveScope()`（保留刘彪整 C 端，普通运营空端口 fail-closed）。
   - 在 `main()` 入口增加权限拦截（POST/Ajax 返回 HTTP 403 JSON，GET 返回 HTTP 403）。
   - 抽离 `protected` 内部实现 `buildProductCategoryCount()` / `buildProductCountryCount()` 供 `main()` 调用；保留 `public productCategoryCount()` / `productCountryCount()` 作为既有内部调用与回归测试兼容入口，但在方法首部加入 `isDirectHttpAccessToInternalProductStats()` 拦截外部直接 HTTP 路由请求（返回 HTTP 403 JSON），并在每次调用时**强制忽略外部传入的 `$operatorScope` 和 `$org`**，由服务端实时重算可信权限范围与组织。
2. **`application/admin/service/PersonOrderService.php` & `application/admin/controller/Operator.php`**：
   - `PersonOrderService::search()` 实时查库核验 `session('aid')` 有效且 `is_open = 1`，无效/停用或空用户名 fail-closed 返回 `code = 403` 及空数据；非全局角色强制绑定服务端 `$current_admin['org']`，防止外部伪造 `keyword[org]`。
   - `Operator::personOrderSearch()` 新增 `hasOperatorOrderAccess()`，校验当前有效启用账号拥有 `Operator/order` 菜单权限（或超管），未授权直接返回 HTTP 403 JSON。

---

## 第四章：PATCH-002 多端口统计及下钻修复

### 4.1 缺陷根因
1. `crm_leads.port_id` 为 `varchar(255)` 逗号分隔多端口字段。原第二屏 `getOperationInquirySummaryStaffData()` 用 `$total += $cnt` 直接累加各运营人员计数，一条跨运营多端口询盘（如 `'13,12'` 分属李鹏辉、丁振明）导致第二屏 `summary.total_count` 膨胀为 `2`（第 1 屏为 `1`）。
2. 原第三屏 `buildOperationInquiryPortSummaryFromLeadRows()` 遍历询盘全部端口遇到第一个有效端口即 `break`，导致从运营 B（仅拥端口 `12`）下钻第三屏时，因排序靠前的端口 `13` 也在整渠道 `$validPortMap` 中，错误地将询盘归属给运营 A 的端口 `13`；同时同一运营多端口（如 `'12,14'`）丢失第二端口。
3. 原虚拟分组条件写成 `NOT (任意活跃端口命中)`，导致单条混合端口询盘（如 `正常端口 12 + 停用端口` 或 `正常端口 12 + 未分配有效端口`）在虚拟分组中被无声丢弃。
4. 原 SQL `FIND_IN_SET('14', l.port_id)` 对带空格的端口字符串（如 `' , abc, -5, 0, 14, ,'`）无法匹配，造成第 2 屏与第 3 屏口径不一致。
5. 原导出 Sheet4 使用 `leftJoin('crm_inquiry_port cp', 'l.port_id = cp.id')`，MySQL 隐式将 `'12,14'` 转为 `12`，丢失后续端口名称。

### 4.2 实施修复措施
1. **`application/admin/service/OperatorInquiryScopeService.php`**：新增公共复用辅助方法：
   - `parseLeadPortIds()`：清洗逗号/中文逗号/空格、去重、过滤空值与非正整数无效值。
   - `fetchPortMetaMap()`、`formatSinglePortDisplayName()`、`formatLeadMultiPortDisplay()`：精确区分 `未指定端口`、`端口记录已缺失(ID:X)`、`名称（已停用）`、`名称（未分配）` 及正常端口；Sheet4 多端口用 ` / ` 完整展示。
   - `leadMatchesUnassignedVirtualGroup()`：正确纳入空端口、记录缺失端口、停用端口、未绑定有效端口及混合端口中的未分配部分；受当前登录人端口白名单约束，普通运营无法越权查看他人/未分配端口。
   - `summarizeLeadPortAttributions()`：第三屏及 Excel Sheet3 共享核心算法，按 `lead.id` 去重计算唯一询盘总数 `summary.total_count` / `unique_lead_count`，同时输出 `port_attribution_total` 与 `has_multi_port`；下钻具体运营人员时严格仅统计落在 `staff_port_ids ∩ allowed_port_ids` 内的所有命中端口（彻底消除首端口 `break` 错归与多端口丢失）。
   - `applyScopeToQuery()` 的 `FIND_IN_SET` 升级为 `REPLACE(REPLACE(IFNULL(..., ''), ' ', ''), '，', ',')`。
2. **`application/admin/controller/DataStatistics.php` & `application/admin/controller/Operator.php`**：
   - 两入口第 2 屏、第 3 屏、`buildOperationInquiryPortSummaryFromLeadRows()` 及 Excel Sheet1~4 全部接入 `OperatorInquiryScopeService` 统一逻辑，确保两入口与导出 100% 同源一致；第 2 屏明确区分 `summary.total_count`（按主键去重唯一询盘数）与 `staff_attribution_total`（人员归属总次数）。
   - `Operator::getPanelData()` 的 `yyData_total` 升级为 `COUNT(DISTINCT l.id)` 去重；`buildPanelUnassignedOperationRows()` 同步接入 `leadMatchesUnassignedVirtualGroup()` 保留混合端口历史归属。
   - 两入口 `buildLeadPortIntersectAdminPortsWhere()` 同步升级 `FIND_IN_SET` 空格与中文逗号清洗。

---

## 第五章：PATCH-003 真实销量及历史订单兼容修复

### 5.1 业务口径核实
- 核查 `crm_order_item.qty` 表结构为 `int(11) NULL DEFAULT NULL`，且核查 `OrderService.php` 与发货模块确认：本系统**不存在**使用负数 `qty` 表示退货冲销的合法业务规则，`qty < 0` 属于无法确认的异常数量数据；`crm_client_order` 无任何数量字段，仅有 `product_name varchar(100)` 文本摘要字段。

### 5.2 实施修复措施
1. **`application/admin/controller/Products.php`**：
   - 全部 4 处统计查询（`getOrderProdDataWithMeta()`、厂家汇总、地区产品汇总、地区厂家汇总）移除 `ELSE 1` 折算逻辑，改用：
     - 已知实际销量（`count`）：`SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 0 END)`；
     - 分别独立统计：`zero_qty_item_count`（`qty = 0` 计为 0，不折算为 1）、`null_qty_item_count`（`qty IS NULL` 不折算为 1）、`negative_qty_item_count` 与 `negative_qty_sum`（`qty < 0` 单独记录为异常数量，不折算为正数 1）。
   - 无 `crm_order_item` 明细的历史有效订单（`NOT EXISTS`）：不再将 `COUNT(o.id)` 加进 `count`（产品销量）；单独计入 `meta['missing_qty_order_count']` 与 `meta['legacy_orders']` 保留原始 `o.product_name` 追溯。
   - 新增 `isLegacyCompositeProductName()`：对含“等”结尾或常见多产品分隔符（`、` `,` `，` `;` `；` `+`）的历史名称明确归入 `历史多产品/未识别汇总` 并保留 `raw_product_name`，不推断为单一真实产品明细。
   - 保持 `getOrderProdData()` 原有返回格式向后兼容，新增 `getOrderProdDataWithMeta()` 与 `*_meta` 扩展字段，避免旧调用方报错。
2. **`application/admin/view/products/main_content.html`**：
   - 在“销售产品汇总”与“销售产品厂家汇总”卡片的 `.filter-bar` 中，以最小改动增加条件附注：仅当 `missing_qty_order_count > 0`、`abnormal_qty_item_count > 0` 或 `zero_qty_item_count > 0` 时展示简明口径提示；无异常时与原界面完全一致，绝不出现 `undefined`/`NaN`/`Array`。

---

## 第六章：PATCH-004 大批量统计及导出截断修复

### 6.1 截断位置清点
经全量排查，共定位并修复 **8 处**直接影响团队与业务员业绩统计总额或导出完整性的硬截断（以及 2 处运营询盘原始明细 `limit(20000)` 和 `admin` 补零 `limit(500)`）：

| 序号 | 文件 | 方法 | 原截断方式 | 修复方式 |
|---|---|---|---|---|
| 1 | `DataStatistics.php` | `collectTeamPerformanceData()`（团队第1屏/Sheet1） | `->limit(20000)` | 主键游标分批 + 整型分累计 |
| 2 | `DataStatistics.php` | `getTeamMemberPerformanceData()`（团队第2屏） | `->limit(20000)` | 主键游标分批 + 整型分累计 |
| 3 | `DataStatistics.php` | `getMemberPerformanceDetail()`（团队第3屏） | `->limit(20000)` | 主键游标分批 + 整型分累计 + 排序还原 |
| 4 | `DataStatistics.php` | `collectTeamPerformanceExportData()`（团队导出 Sheet2/3/4） | `->limit(20000)` | 主键游标分批 + 整型分累计 + 安全上限显式报错 |
| 5 | `DataStatistics.php` | `collectBusinessPerformanceExportData()`（业务员导出） | `->limit(20000)` + `limit(500)` | 主键游标分批 + 整型分增量累加器 + 显式上限保护 |
| 6 | `Operator.php` | `collectBusinessPerformanceExportData()`（遗留业务员导出） | `->limit(20000)` + `limit(500)` | 主键游标分批 + 整型分增量累加器 + 显式上限保护 |
| 7 | `Operator.php` | `collectTeamPerformanceExportData()`（遗留团队导出） | `->limit(20000)` | 主键游标分批 + 整型分累计 + 顺带修正 `role/order_count_weight` |
| 8 | `Operator.php` | `getMemberPerformanceDetail()`（遗留团队第3屏） | `->limit(1000)` | 主键游标分批 + 整型分累计 |
| 附加 | `DataStatistics.php` | `getPerformanceData()`（业务员页面） | 全量 `select()` + `limit(500)` | 接入同源主键游标分批降内存峰值，确保页导完全一致 |
| 附加 | `DataStatistics.php` & `Operator.php` | `collectOperationInquiryExportData()` | Sheet4 `->limit(20000)` | 移除静默截断，改为全量收集 + `EXPORT_MAX_RAW_DETAIL_ROWS` 显式报错 |

*(注：正常 Top10 榜单、列表常规分页以及未涉及本次 4 类问题的询盘产品/订单产品原始明细不在盲目去 limit 范围内，均保持原样。)*

### 6.2 核心实现与一致性边界
- **稳定主键游标**：`BusinessPerformanceSplitService::iterateQueryByIdCursor()` 先读取闭区间上界 `MAX(id)`（无写锁，避免并发插入拖尾），以 `id > $lastId AND id <= $maxId ORDER BY id ASC LIMIT $batchSize`（默认 `2000`）推进。主键唯一单调，绝不因 `order_time` 相同跳行、绝不因 JOIN 重复计数、绝不丢弃最后一批。
- **零浮点误差累计**：引入 `toCents()` / `fromCents()` 整型分累计，严格复用 `BusinessPerformanceSplitService::splitOrderProfit()`，万级以上订单跨批次利润分摊误差为 `0.00`。
- **防伪成功保护**：原始明细 Sheet 设定显式上限常量 `EXPORT_MAX_RAW_DETAIL_ROWS = 100000`，超出时抛出 `\RuntimeException` 由导出入口捕获并返回清晰提示，绝不静默截断返回看似成功却缺失数据的 Excel 文件。

---

## 第七章：既有 Q1 至 Q8 业务规则保留情况

| 规则编号 | 业务规则要求 | 本轮保留验证结果 |
|---|---|---|
| **Q1** | 正常询盘统一 `crm_leads.status = 1`，排除公海及未转化线索，保留返单排除规则 | 完整保留，原回归 `E-01~E-05` 全部 PASS |
| **Q2** | 正常有效成交订单统一 `check_status = 2 AND is_deleted = 0` 且按 `order_time` 统计 | 完整保留，原回归 `A-01~A-19`、`F-01~F-06` 全部 PASS |
| **Q3** | 业务人员业绩表页脚及 Excel 合计仅统计可见明细，排除隐藏考核名单 | 完整保留，原回归 `G-01~G-09` 及新增 `P4-11~P4-12` 全部 PASS |
| **Q4** | 历史统计允许查看已停用来源及端口并标“（已停用）”，新建业务禁选停用项 | 完整保留，原回归 `C-01~C-08` 及新增 `P2-04/21`、`P4-08` 全部 PASS |
| **Q5** | 保持原询盘量、成单率、利润率口径，不将订单专属条件乱套到询盘分母 | 完整保留，所有业绩汇总公式未变 |
| **Q6** | 审核通过订单软删除后不自动修改 `crm_leads.issuccess` | 完整保留，原回归 `B-12` PASS |
| **Q7** | 产品分析优先按真实 `crm_order_item` 统计并兼容无明细历史订单 | 完整保留并进一步强化，新增 `P3-01~P3-25` 及原 `J-01~J-05` 全部 PASS |
| **Q8** | 运营询盘历史统计保留“历史已停用／未分配端口”分组 | 完整保留并补齐混合端口与缺失端口支持，原 `D-01~D-12` 与新增 `P2-10/19~25` 全部 PASS |

---

## 第八章：实际修改、新增文件完整清单

本轮共**修改 7 个生产文件（0 新增生产文件）**、**新增 1 个测试文件**、**新增 1 份实施报告**（未修改任何旧测试或旧报告）：

### 8.1 修改的生产文件（7 个）
1. `application/admin/controller/Products.php`（预计 4 个主要文件之一）
2. `application/admin/controller/DataStatistics.php`（预计 4 个主要文件之一）
3. `application/admin/controller/Operator.php`（预计 4 个主要文件之一）
4. `application/admin/service/PersonOrderService.php`（预计 4 个主要文件之一）
5. `application/admin/service/OperatorInquiryScopeService.php`（额外修改，必要性见下）
6. `application/admin/service/BusinessPerformanceSplitService.php`（额外修改，必要性见下）
7. `application/admin/view/products/main_content.html`（额外修改，必要性见下）

**超出预计 4 个主要生产文件的明确必要性依据：**
- `OperatorInquiryScopeService.php`：提示词 6.5 明确要求尽量复用相同统计辅助方法、避免 `DataStatistics.php` 与 `Operator.php` 形成新的多端口口径分叉，同时需修复该 Service 内 `FIND_IN_SET` 遇到带空格多端口漏匹配的真实缺陷。
- `BusinessPerformanceSplitService.php`：提示词 8.1/8.2 要求复用统一分摊逻辑、引入稳定主键游标分批迭代并消除跨批次浮点累计误差，将其沉淀在既有 `BusinessPerformanceSplitService` 中使 `DataStatistics` 与 `Operator` 共用唯一实现，完全符合项目 `Controller → Service → Model` 分层规范。
- `application/admin/view/products/main_content.html`：提示词 7.3 要求以最小必要方式区分已知实际产品销量、缺失数量历史订单笔数与异常数量明细，并明确允许对直接关联的产品分析模板做最小修改。

### 8.2 新增的测试与交付文件（2 个）
1. `tests/stats_boundary_patch_test.php`（专项自动化测试脚本，160 项断言）
2. `内贸CRM_全站统计准确性与软删除适配_四类边界问题专项补修实施报告.md`（本报告）

---

## 第九章：每个文件涉及的方法、代码位置、修改前后差异及修改必要性

| 文件 | 涉及方法 / 区域 | 修改前行为 | 修改后行为 | 修改必要性 |
|---|---|---|---|---|
| `application/admin/service/PersonOrderService.php` | `search()`（L36-155） | 依赖 `Admin::getMyInfo()`，未登录或停用账号时 `current_username=''` 跳过 `pr_user` 过滤退化为全公司查询；允许非全局角色传 `keyword[org]` | 实时查 `admin` 表校验 `is_open=1`，无效/停用 fail-closed 返回 `code=403`；保留既有 `1/12/13/16` 全局查看权限；非全局角色强制绑定自身 `org` | 修复 PATCH-001 停用/无效登录 fail-open 与 `org` 伪造风险 |
| `application/admin/controller/Products.php` | `main()`、`loadTrustedProductAnalysisAdmin()`、`hasProductAnalysisAccess()`、`resolveProductAnalysisOperatorScope()`、`productCategoryCount()`/`buildProductCategoryCount()`、`productCountryCount()`/`buildProductCountryCount()`、`getOrderProdData()`/`getOrderProdDataWithMeta()`、`isLegacyCompositeProductName()` | 非运营角色/停用/未登录返回 `null` 查全公司；`main()` 绕过 `Common::initialize()`；公开统计方法可外部 HTTP 直接访问及伪造 `operatorScope`/`org`；4 处 `ELSE 1` 将 `0/NULL/负数` 折算为 1；无明细历史订单笔数直接计入 `count` | 实时查库 + 动态 `auth_group.rules` 校验；`main()` 无权 403；外部直接 HTTP 调内部统计方法 403；强制服务端重算可信范围忽略伪造参数；仅 `qty>0` 计入销量，`0/NULL/负数` 与无明细订单单独输出到 `meta` | 修复 PATCH-001 产品分析越权风险与 PATCH-003 真实销量失真缺陷 |
| `application/admin/view/products/main_content.html` | 销售产品汇总卡片、销售产品厂家汇总卡片（L7-95） | 仅展示总计数字，无异常明细或无明细历史订单提示 | 当且仅当存在缺失数量历史订单或异常/0 数量明细时展示简明附注，无异常时界面不变 | 满足 PATCH-003 最小必要区分口径要求 |
| `application/admin/service/OperatorInquiryScopeService.php` | `applyScopeToQuery()`、新增 `parseLeadPortIds()`、`fetchPortMetaMap()`、`formatSinglePortDisplayName()`、`formatLeadMultiPortDisplay()`、`leadMatchesUnassignedVirtualGroup()`、`summarizeLeadPortAttributions()` | `FIND_IN_SET` 未清洗空格；无共享多端口归属汇总方法 | 清洗空格与中文逗号；提供去重唯一询盘数 + 交集端口归属 + 混合端口虚拟分组保留 + 多端口展示统一实现 | 修复 PATCH-002 多端口归属缺陷并避免两入口口径分叉 |
| `application/admin/service/BusinessPerformanceSplitService.php` | 新增 `toCents()`、`fromCents()`、`iterateQueryByIdCursor()`、`createPerformanceAccumulator()`、`accumulateOrderPerformance()`、`finalizePerformanceAccumulator()`；重构 `aggregateOrderPerformance()` | 仅支持一次性内存数组浮点累加，无主键游标分批迭代能力 | 提供闭区间 `MAX(id)` 主键游标分批迭代与整型分零误差流式累加器 | 修复 PATCH-004 20000 截断与万级累加浮点误差 |
| `application/admin/controller/DataStatistics.php` | `getPerformanceData()`、`getTeamMemberPerformanceData()`、`getMemberPerformanceDetail()`、`collectTeamPerformanceExportData()`、`collectTeamPerformanceData()`、`collectBusinessPerformanceExportData()`；`getOperationInquirySummaryStaffData()`、`getOperationInquirySummaryPortData()`、`buildOperationInquiryPortSummaryFromLeadRows()`、`collectOperationInquiryExportData()`、`collectOperationStaffRowsForExport()`、`collectOperationPortRowsForExport()`、`buildLeadPortIntersectAdminPortsWhere()` | 5 处业绩方法 `limit(20000)` 截断；第 2 屏累加人员数冒充唯一总数；第 3 屏与导出按首端口 `break` 错归；Sheet4 `LEFT JOIN` 丢多端口且 `limit(20000)`；`FIND_IN_SET` 漏空格 | 全部业绩统计与导出改主键游标 + 整型分累计 + 显式安全上限；运营询盘三连屏及导出接入统一多端口算法，彻底修复跨运营错归与混合端口丢弃 | 修复 PATCH-002 与 PATCH-004（入口二主链路） |
| `application/admin/controller/Operator.php` | `hasOperatorOrderAccess()`、`personOrderSearch()`、`getPanelData()`、`buildPanelUnassignedOperationRows()`、`getMemberPerformanceDetail()`、`collectBusinessPerformanceExportData()`、`collectTeamPerformanceExportData()`、`resolveCurrentOperatorAllowedPortIdsForSummary()`、`collectOperationInquiryExportData()`、`collectOperationStaffRowsForExport()`、`collectOperationPortRowsForExport()`、`buildOperationInquiryPortSummaryFromLeadRows()`、`getOperationInquirySummaryStaffData()`、`getOperationInquirySummaryPortData()`、`buildLeadPortIntersectAdminPortsWhere()` | `personOrderSearch` 无菜单权限校验；面板 `yyData_total` 未去重且虚拟分组丢混合端口；3 处业绩方法 `limit(1000/20000)`；运营三连屏与导出同存在多端口错归与 `limit(20000)` | 补齐 `Operator/order` 权限校验；面板去重与混合端口同步；3 处业绩方法改主键游标 + 整型分；运营三连屏及导出与 `DataStatistics` 100% 同源 | 修复 PATCH-001/002/004（入口一控制面板与遗留接口） |

---

## 第十章：专项测试及实际缺陷复现结果

### 10.1 修改前真实缺陷复现证据（原代码实测）
1. **PATCH-001 修改前复现**：
   - 普通业务员宋秀丽（`325, gid=10`）、财务郭海波（`393, gid=15`）、李营（`395, gid=19`）：原 `resolveProductAnalysisOperatorScope()` 均返回 `null`，调用 `productCategoryCount()` 均越权查出全公司 `159` 件销量；
   - 停用运营账号（`315, is_open=0`）与普通运营丁振明（`312`）传入伪造 `operatorScope=null` 调 `productCategoryCount()`，同样越权查出全公司 `159` 件销量。
2. **PATCH-002 修改前复现**：
   - 隔离事务插入 1 条双端口询盘 `port_id='13,12'`（`13` 归李鹏辉，`12` 归丁振明）：原第 1 屏总计 `1`，第 2 屏总计膨胀为 `2`，下钻丁振明第 3 屏竟返回 `[{"port_id":13,"port_name":"竞价卡2-18737157423","yw_num":1}]`（错归李鹏辉端口 `13`）。
3. **PATCH-003 修改前复现**：
   - 隔离事务插入 `qty=0`、`qty=NULL`、`qty=-3` 三条明细及 1 笔无明细订单 `'划线机 等'`：原 `getOrderProdData()` 返回 4 行全部为 `count: 1`（虚增 4 件销量）。
4. **PATCH-004 修改前复现**：
   - 源码实查确认 `DataStatistics.php` 存在 `8` 处、`Operator.php` 存在 `5` 处 `20000` 截断（含团队/业务员业绩核心方法 8 处硬截断）。

### 10.2 修改后专项测试结果（`tests/stats_boundary_patch_test.php`）
- **总计：160 PASS / 0 FAIL / 0 SKIP**（连续两次独立运行均 160/160 确定性通过）：
  - `ENV`（本地库与 InnoDB 引擎核验）：**2 PASS / 0 FAIL**
  - `PATCH-001`（12 类账号、伪造参数、控制器路由 403 拦截、刘彪整 C 端 4 类端口、`PersonOrderService`）：**56 PASS / 0 FAIL**
  - `PATCH-002`（9+3 条全边界多端口/重复/空格无效值/混合停用与未分配/空/缺失端口样本、两入口对比、端到端 PhpSpreadsheet `.xlsx` 写出回读）：**36 PASS / 0 FAIL**
  - `PATCH-003`（`qty=5`/多明细/同名不同供应商/`0`/`NULL`/`-3`/无明细单品与含“等”摘要/软删产品分类/4 类非有效订单/超管与总监及运营范围）：**25 PASS / 0 FAIL**
  - `PATCH-004`（Reflection 静态源码复核 + 真实 DB `batchSize=3` 跨 4 批游标扫描 + 端到端团队 Excel 写出回读 + 纯内存 `19999/20000/20001/25000` 边界利润守恒）：**32 PASS / 0 FAIL**
  - `SAFETY`（8 张核心表主键与内容 SHA-256 指纹 + Redis DB1 键集合指纹）：**9 PASS / 0 FAIL**

### 10.3 验证方式严格区分声明
- **真实数据库查询与事务回滚实测**：PATCH-001 全部 12 类账号权限查询、PATCH-002 全部 12 条多端口/混合端口三连屏与导出数据、PATCH-003 全部 18 种销量与历史订单样本、PATCH-004 `batchSize=3` 跨 4 批游标扫描（11 笔同 `order_time` 订单 + 协同分摊 + 停用来源 + 软删排除）。
- **控制器级模拟测试（非真实浏览器/Nginx HTTP 端口请求）**：`Products::main()`、`Products::productCategoryCount()`、`Products::productCountryCount()` 与 `Operator::personOrderSearch()` 的直接路由 403 拦截均通过 ThinkPHP `Request` 对象在 CLI 内精确构造 `controller/action/method/session` 验证，**尚未**通过本地浏览器或外网/本机 Web 端口发起真实 HTTP 抓包实测（待用户本地页面验收）。
- **端到端 Excel 实测**：PATCH-002 运营询盘 4-Sheet Excel 与 PATCH-004 团队业绩 4-Sheet Excel 均实际调用 `PhpSpreadsheet\Writer\Xlsx` 生成临时 `.xlsx` 并由 `IOFactory::load()` 回读单元格核验后删除临时文件。
- **纯内存大数据模拟**：PATCH-004 的 `19999 / 20000 / 20001 / 25000` 笔订单采用纯内存分批（每批 `2000` 条）喂入 `BusinessPerformanceSplitService::accumulateOrderPerformance()` 验证累计与利润守恒，未向本地真实表永久插入 25000 条订单。
- **静态代码复核**：通过 Reflection 剥离注释后检查核心业绩方法体是否存在 `->limit(1000/20000)`。

---

## 第十一章：原 312 项自动化测试回归结果

原有 3 套测试脚本未做任何修改、删减或预期调整，全量执行结果如下：

| 测试脚本 | 基线预期 | 实际 PASS | 实际 FAIL | 实际 SKIP | 退出码 |
|---|---:|---:|---:|---:|---:|
| `tests/stats_soft_delete_regression_test.php` | 102 | **102** | 0 | 0 | 0 |
| `tests/order_recycle_phase2_test.php` | 158 | **158** | 0 | 0 | 0 |
| `tests/order_add_draft_patch_test.php` | 52 | **52** | 0 | 0 | 0 |
| **原回归合计** | **312** | **312** | **0** | **0** | **0** |
| **加上本轮专项（160 项）累计** | **472** | **472** | **0** | **0** | **0** |

---

## 第十二章：大数据边界验证及性能分析

### 12.1 边界验证结果
| 订单规模 | 验证方式 | 批次大小 / 批次数 | 总笔数核验 | 利润分摊守恒误差 | 成交金额误差 |
|---:|---|---|---:|---:|---:|
| 11 笔（同 `order_time`） | 真实 MySQL 事务回滚 | 3 条/批，共 4 批 | 11（含停用来源，排除软删） | `0.00` 元 | `0.00` 元 |
| 19,999 笔 | 纯内存分批模拟 | 2000 条/批，共 10 批 | 19,999 | `0.00` 元 | `0.00` 元 |
| 20,000 笔 | 纯内存分批模拟 | 2000 条/批，共 10 批 | 20,000 | `0.00` 元 | `0.00` 元 |
| 20,001 笔 | 纯内存分批模拟 | 2000 条/批，共 11 批 | 20,001（第 11 批 1 条不丢） | `0.00` 元 | `0.00` 元 |
| 25,000 笔 | 纯内存分批模拟 | 2000 条/批，共 13 批 | 25,000（末批 1000 条不丢） | `0.00` 元 | `0.00` 元 |

### 12.2 性能与资源控制分析
- **游标查询复杂度**：`WHERE id > ? AND id <= ? ORDER BY id ASC LIMIT 2000` 走 `PRIMARY` 聚簇索引范围扫描，避免 `OFFSET` 深分页随页数线性退化，内存常驻峰值恒定为单批 2000 条订单。
- **并发与锁安全**：全程纯 `SELECT`，不加任何行锁/表锁；通过先取 `MAX(id)` 形成稳定闭区间 `($lastId, $maxId]`，在无写锁前提下避免并发插入拖尾。
- **Excel 资源保护**：同步导出原始明细 Sheet 设定 `EXPORT_MAX_RAW_DETAIL_ROWS = 100000`，超出即显式报错提示缩小时间范围或按团队/成员分批导出，防止 PHP OOM 或输出静默截断的残缺文件。

---

## 第十三章：本地 MySQL 及 Redis 数据保护验证

### 13.1 本地 MySQL（`crmneimao`）8 张核心表前后 SHA-256 指纹对比
| 表名 | 行数（前/后） | 主键集合 SHA-256 前 16 位（前/后） | 关键字段内容 SHA-256 前 16 位（前/后） | 比对结果 |
|---|---:|---|---|---|
| `crm_client_order` | 200 / 200 | `eb31afe04311a086` / `eb31afe04311a086` | `27d85e03be62b703` / `27d85e03be62b703` | 100% 一致 |
| `crm_order_item` | 413 / 413 | `e1d67d79d346589b` / `e1d67d79d346589b` | `7f2da1de4c716f78` / `7f2da1de4c716f78` | 100% 一致 |
| `crm_leads` | 114 / 114 | `1f925a43648f2c88` / `1f925a43648f2c88` | `a499f3927f3a04bb` / `a499f3927f3a04bb` | 100% 一致 |
| `crm_inquiry` | 8 / 8 | `6ae4d83cbf3c78c1` / `6ae4d83cbf3c78c1` | `52e9096f224634aa` / `52e9096f224634aa` | 100% 一致 |
| `crm_inquiry_port` | 73 / 73 | `31491c3b41b51a4c` / `31491c3b41b51a4c` | `6cfcb4192474e29e` / `6cfcb4192474e29e` | 100% 一致 |
| `crm_products` | 218 / 218 | `4d21f378621e99a2` / `4d21f378621e99a2` | `51b598cda81074e3` / `51b598cda81074e3` | 100% 一致 |
| `crm_product_category` | 116 / 116 | `689d6d7eeefc18ea` / `689d6d7eeefc18ea` | `b9acb43ade471c35` / `b9acb43ade471c35` | 100% 一致 |
| `admin` | 98 / 98 | `748a77373ab65596` / `748a77373ab65596` | `e5c10b440e2d7fe3` / `e5c10b440e2d7fe3` | 100% 一致 |

- 未执行任何 `ALTER TABLE / CREATE TABLE / DROP TABLE / TRUNCATE TABLE / CREATE INDEX / DROP INDEX` 等 DDL 操作。
- 注：本地测试发现 `crm_order_item` 表原本即存在 15 个历史孤儿 `order_id`（`569..610`，大于 `MAX(crm_client_order.id)=462`），本轮严守数据保护红线未做清理，并在测试脚本中使用高区间隔离主键配合事务回滚避免碰撞。

### 13.2 本地 Redis（`127.0.0.1:26739`，DB 1）保护验证
- 未执行 `FLUSHALL`、`FLUSHDB`，未修改或删除任何既有 `crm_in_*` 业务缓存（15 个 `crm_in_*` 键完整未变）、用户登录 Session 或异步导出任务键。
- 如实说明：每次独立 CLI 进程调用 `Session::init()` 时，ThinkPHP 的 Redis Session 驱动会按标准机制生成 1 个带过期 TTL 的 CLI Session 键（导致 DB1 总键数随多轮 CLI 测试进程数从 44 增至 61，但单进程内测试前后键集合 SHA-256 100% 一致，且所有既有业务键零修改、零删除）。

---

## 第十四章：原有权限及手机号脱敏回归

- **刘彪（`317`）整 C 端特殊权限**：在产品分析、运营询盘汇总三连屏、控制面板及虚拟分组中均完整保留，包含已分配/未分配/空端口/停用端口，且无法越权至非 C 端渠道（`P1-05~07/19~20`、`P2-28~29`、`P3-24`、`K-01~04` 全绿）。
- **订单软删除白名单（`admin=1` 与财务郭海波 `393`）及永久删除仅超管**：`order_recycle_phase2_test.php` 158 项断言全绿。
- **手机号及客户名数字脱敏**：`PhonePrivacyService` 在团队第 3 屏、业务员与团队 Excel 原始明细、运营询盘导出、成交订单列表及回收站详情中全部保留无回归（`K-08~09` 及回收测试全绿）。
- **草稿转正、提交锁与发货追溯保护**：`order_add_draft_patch_test.php` 52 项与回收测试发货保护断言全绿。

---

## 第十五章：本地人工浏览器验收清单

以下清单需由用户在本地浏览器实际打开核验（本轮自动化测试未在真实浏览器执行 UI 验收）：

1. **控制面板 6 个统计按钮**与**数据统计管理 6 个统计按钮**：逐一点击进入，核对两入口共 **36 个登记分屏位置**（32 个实际展示位置 + 4 个不适用位置）页面渲染正常、无 JS 报错、无 `undefined/NaN/Array`。
2. **运营询盘三连屏与多端口下钻**：
   - 使用超管打开两入口「运营询盘汇总表」，验证第 1 屏、第 2 屏、第 3 屏数据两入口一致；
   - 点击「历史已停用／未分配端口」虚拟分组进入第 3 屏，核对停用端口显示 `（已停用）`、空端口显示 `未指定端口`；
   - 导出 Excel 并打开核对 4 个 Sheet 数据与页面一致。
3. **业务人员业绩表页脚合计**：验证底部页脚合计与可见明细行之和相等，导出 Excel 合计与页面页脚一致，隐藏考核名单未混入。
4. **团队业绩三连屏及 Excel 导出**：核对第 1 屏团队总利润、第 2 屏成员分摊汇总、第 3 屏个人业绩明细及导出 Excel 4 个 Sheet 利润守恒、客户名/手机号脱敏正常。
5. **产品分析（销量、厂家、地区）**：
   - 分别用**超管（`admin`）**、**产品总监（叶诗龙 `392`）**、**刘彪（`317`）**、**普通运营（丁振明 `312`）**登录访问产品分析，核对各自数据范围准确；
   - 用**普通业务员（宋秀丽 `325`）**、**财务（郭海波 `393`）**、**李营（`395`）**尝试直接浏览器访问 `/admin/products/main`、`/admin/products/productCategoryCount`、`/admin/products/productCountryCount`，验证全部返回 403 拒绝。
6. **业绩订单 8 个子菜单与顶部 6 项统计指标**：逐一打开验证列表、来源/端口筛选（含历史停用项）与重置按钮正常。
7. **运营管理 → 成交订单**：用超管、丁振明、叶诗龙验证正常打开；用普通业务员/财务直接访问 `/admin/operator/personOrderSearch` 验证返回 403。
8. **订单回收与历史发货追溯回归**：核对回收站列表、详情、历史发货关联保护无回归。

---

## 第十六章：未解决问题、未验证事项及待用户确认事项

1. **待用户确认的业务规则（PATCH-001 运营成交订单权限口径）**：
   - 经代码与数据库核实，「运营管理 → 成交订单（`Operator/order` + `PersonOrderService::search`）」历史上明确赋予了运营组（`group_id=12`）、产品总监（`13`）、售后主管（`16`）**全局查看全公司成交订单**的权限（与「我的询盘」和「产品分析」中普通运营仅看本人渠道/端口的口径不同）。本轮恪守“不擅自删除既有合法权限”原则予以完整保留，仅补齐了菜单权限校验和停用/未登录 fail-closed。**请用户确认**：后续是否继续保持运营组在「运营管理-成交订单」查看全公司成交订单，还是需要另立需求收口至各自渠道/端口？
2. **未完成验证事项（如实声明）**：
   - **真实浏览器 / Web 端口 HTTP 实测**：本轮所有控制器与路由权限拦截均通过 PHP CLI + ThinkPHP Request 模拟完成，尚未在本地 phpStudy Apache/Nginx + 浏览器中逐页点击验证（已整理于第十五章待用户人工验收）。
   - **真实 MySQL 25,000+ 行物理大表压测**：本轮严守“不得向本地业务表永久写入 25,000 条测试订单”规范，采用真实 MySQL `batchSize=3` 跨 4 批游标实测 + 纯内存 `19999/20000/20001/25000` 边界验证组合覆盖，未在真实 MySQL 中写入 25,000 行做物理磁盘 I/O 压测。
3. **非本轮范围的已知存量数据观察**：
   - 本地库 `crm_order_item` 存在 15 个历史孤儿 `order_id`（对应订单记录早已被物理删除）；不影响现网统计（均通过 `INNER JOIN crm_client_order` 过滤），仅作信息同步，未动库。

---

## 第十七章：正式上线前注意事项及发布文件清单

### 17.1 正式上线发布生产文件清单（共 7 个，无 DDL）
1. `application/admin/controller/Products.php`
2. `application/admin/controller/DataStatistics.php`
3. `application/admin/controller/Operator.php`
4. `application/admin/service/PersonOrderService.php`
5. `application/admin/service/OperatorInquiryScopeService.php`
6. `application/admin/service/BusinessPerformanceSplitService.php`
7. `application/admin/view/products/main_content.html`

*(注：`tests/stats_boundary_patch_test.php` 与本报告为仓库测试/文档文件，可随仓库版本管理，无需暴露给公网 Web 路由。)*

### 17.2 上线前注意事项
1. 本轮无数据库表结构/索引 DDL 变更，可直接随代码发布；上线后建议清理 ThinkPHP 模板编译缓存（`runtime/temp/`），确保 `main_content.html` 立即生效。
2. 请先完成第十五章本地人工浏览器验收，并确认第十六章中「运营管理-成交订单」全局查看口径无异议后再合入上线。
3. 若线上存在后台角色被临时赋予产品分析访问需求，只需在后台角色权限中勾选 `产品分析（auth_rule.id=324）` 即可自动生效，无需改代码。

---

## 第十八章：Git 差异统计及最终交付结论

- **PHP 语法检查（`php -l`）**：全部 7 个新增/修改 PHP 文件 **0 语法错误**。
- **`git diff --check`**：退出码 `0`（无行尾空格、无冲突标记）。
- **`git diff --stat`**：
  - `application/admin/controller/DataStatistics.php`
  - `application/admin/controller/Operator.php`
  - `application/admin/controller/Products.php`
  - `application/admin/service/BusinessPerformanceSplitService.php`
  - `application/admin/service/OperatorInquiryScopeService.php`
  - `application/admin/service/PersonOrderService.php`
  - `application/admin/view/products/main_content.html`
  - 合计 `7 files changed, 2128 insertions(+), 694 deletions(-)`（加上未跟踪新增的 `tests/stats_boundary_patch_test.php` 与本报告）。
- **版本控制纪律确认**：未自动执行 `git add`、`git commit`、`git push` 及任何服务器部署操作。
- **最终交付结论**：PATCH-001 至 PATCH-004 全部补修代码、160 项专项自动化测试、原 312 项回归测试（合计 472/472 PASS）及本实施报告均已交付落盘，无阻断本地页面验收的问题，可进入用户审核与本地人工浏览器验收阶段。
