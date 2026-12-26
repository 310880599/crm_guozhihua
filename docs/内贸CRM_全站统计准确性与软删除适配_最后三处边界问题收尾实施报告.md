# 内贸 CRM 全站统计准确性与软删除适配 —— 最后三处边界问题收尾实施报告

---

## 第一章：本轮最终实施结论

本次收尾补修围绕《内贸CRM全站统计准确性与软删除适配》最后剩余的三处统计边界问题（`FINAL-001`、`FINAL-002`、`FINAL-003`）完成源码核实、修改前真实缺陷复现、最小范围代码修复、专项自动化验证与原 472 项全量回归验证。

1. **三类边界问题全部闭环修复**：
   - **FINAL-001（控制面板交叉表与端口统计）**：修复 `Operator::getCrossData()` 多端口跨运营重复累加导致唯一询盘数膨胀及互斥 `else` 丢失混合历史端口的问题；修复 `Operator::getTotalInquiryStats()` 遗留 `explode(',')` 与 `if (!$hasKnownPort)` 掩盖混合缺失端口的问题；修复 `Operator::getPanelData()` 单槽静态缓存、运营子查询权限未透传与多端口口径未区分问题；同步最小调整 `get_detail.html` 与 `main_content.html` 明确展示「唯一询盘数」与「归属次数」。
   - **FINAL-002（多端口解析与权限边界统一）**：统一 `OperatorInquiryScopeService` 的 PHP 解析（`parseLeadPortIds` / `parsePortIds`）与 MySQL 5.7 SQL 匹配（`buildPortIntersectSqlWhere`），20 类分隔符与异常边界在 PHP 与真实 MySQL 5.7.26 上达成 100% 一致；修复普通运营账号在 Excel Sheet4 原始明细导出中泄露他人/未授权端口元数据的问题；同步修复专项测试中暴露的 `Operator::buildInquirySummaryClientBaseQuery()` 对普通运营/刘彪误按负责人团队过滤 `pr_user` 导致两入口不一致的真实生产缺陷；保持刘彪（`admin_id=317`）整 C 端权限与运营成交订单原有查看权限不变。
   - **FINAL-003（Excel 大数据安全上限前置预检与内存保护）**：重构 `DataStatistics::collectOperationInquiryExportData()` 与 `Operator::collectOperationInquiryExportData()`，消除先全量 `select()` 加载全部明细再计数拦截的内存风险；对普通导出执行轻量 SQL `COUNT(DISTINCT l.id)` 前置预检，对「历史已停用／未分配端口」虚拟分组采用轻量 `(id, inquiry_id, port_id)` 主键降序游标分批预扫并在第 `max+1` 条最终命中记录处立即中断，确保候选数大于上限但最终命中小于等于上限时不误拦截；Sheet4 水合改为按批次主键分批加载与映射，彻底消除 `LEFT JOIN` 行膨胀风险；保持生产默认安全上限 `100000` 条且绝不受外部 HTTP 参数控制。
2. **自动化测试全量通过**：
   - 本轮新增专项测试 `tests/stats_final_boundary_patch_test.php`：**111 项通过，0 失败，0 跳过**（退出码 `0`）。
   - 原有 4 份自动化回归测试脚本全量重跑（未删除或放宽任何旧断言）：
     - `tests/stats_soft_delete_regression_test.php`：**102 项通过**（退出码 `0`）
     - `tests/order_recycle_phase2_test.php`：**158 项通过**（退出码 `0`）
     - `tests/order_add_draft_patch_test.php`：**52 项通过**（退出码 `0`）
     - `tests/stats_boundary_patch_test.php`：**160 项通过**（退出码 `0`）
   - **累计自动化测试通过：583 项通过，0 失败，0 跳过**。
3. **代码质量与数据安全达标**：
   - 全部 4 个新增/修改 PHP 文件通过 `php -l` 语法检查，无错误。
   - `git diff --check` 返回退出码 `0`。
   - 未执行任何数据库 DDL 或索引变更，未连接线上环境，未永久改动本地 `crmneimao` 业务表数据（7 张核心表行数、主键集合、全字段 SHA-256 指纹 100% 一致），未修改或删除 Redis DB1 原有业务键。
   - 未自动执行 `git add`、`git commit`、`git push` 及线上部署。
4. **阶段结论**：本轮统计准确性专项代码收尾阶段可以结束，无阻断本地人工页面验收或后续正式上线规划的代码级问题；待用户审核改动并完成人工浏览器验收后，即可进入发布与后续发货管理开发阶段。

---

## 第二章：实际 Git 基线及工作区核验

开始修改前对本地工作区与 Git 基线进行了完整核验：

| 核验项 | 实际结果 |
|---|---|
| 项目身份 | 河南豫工机械 **内贸版 CRM**（ThinkPHP 5.1 / PHP 7.4.3 / MySQL 5.7.26 / Layui / Redis 3.0.504） |
| 实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 本地数据库 | `crmneimao`（`127.0.0.1:3306`，MySQL `5.7.26`） |
| 本地 Redis | `127.0.0.1:26739`，DB `1`，业务前缀 `crm_in_` |
| 当前 Git 分支 | `master` |
| 基线完整 HEAD | `fc29d2c27fa0a6452ada3c5fdecefebdd95decc1`（短号 `fc29d2c`） |
| 基线提交说明 | `内贸CRM全站统计准确性改造：四类统计边界专项补修完成，472项测试通过，待最终收尾与页面验收` |
| 修改前工作区状态 | 干净（`git status --short` 无输出） |
| 前期资料完整读取 | 已完整读取 3 份历史报告及 4 份历史自动化测试脚本 |

> 核验结论：实际基线与预期 `fc29d2c` 完全一致，未执行任何 `git pull / reset / clean / stash / checkout`。

---

## 第三章：FINAL-001 缺陷根因、修改及验证

### 3.1 修改前真实缺陷复现（本地 MySQL 5.7.26 事务隔离）

构造 4 条真实唯一询盘（归属同一业务员，同一测试日）：
- `R1`: `port_id = '13,12'`（跨运营多端口：李鹏辉 + 丁振明）
- `R2`: `port_id = '12,<停用端口>'`（正常端口与停用端口混合）
- `R3`: `port_id = '12,999988'`（正常端口与缺失端口记录混合）
- `R4`: `port_id = '12、14'`（中文顿号分隔同运营多端口）

修改前实际复现结果：
1. `Operator::getCrossData()` 返回 `grandTotal = 5`（实际唯一询盘数仅为 `4`，被跨运营多端口重复累加膨胀）。
2. `Operator::getCrossData()` 使用互斥 `if (!empty($matchedOperators)) { ... } else { 虚拟列 }`，导致 `R2` 的历史停用端口归属与 `R3` 的缺失端口归属被彻底丢弃；`R4` 仅因 `explode(',', ...)` 解析顿号失败才意外落入虚拟列。
3. `Operator::getTotalInquiryStats()` 仍使用 `explode(',', $lead['port_id'])`，将 `R4('12、14')` 错判为「未指定端口」；且使用 `if (!$hasKnownPort)`，导致 `R3('12,999988')` 因命中已知端口 `12` 而静默忽略缺失端口 `999988`。
4. `Operator::getPanelData()` 存在单槽 `static $admin_info_cache`（同进程跨账号切换会读脏缓存），`getYyLeadsSubQuery()` 仍用 `explode(',')` + 原始 `FIND_IN_SET` 且未透传普通运营权限范围；`main_content.html` 与 `get_detail.html` 直接求和展示，未区分唯一询盘数与归属次数。
5. 经全局调用链检索核实：`getCrossData_style1()` 与 `getYyCrossData()` 全站零调用，无需修改。

### 3.2 最小范围修复方案

1. **`Operator::getCrossData()`**：
   - 统一通过 `OperatorInquiryScopeService::parseLeadPortIds()` 解析运营账号与询盘 `port_id`。
   - 对普通运营账号解析 `$allowedPortSet`，仅保留与授权端口有交集的运营列与归属，防止交叉表泄露他人端口。
   - **取消互斥 `else`**：活跃运营归属与 `OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup()` 独立判定，确保混合正常+停用/未分配/缺失端口同时保留正常运营归属与虚拟历史分组归属。
   - **主键去重**：单元格、业务员行、团队汇总、全局汇总全部基于 `crm_leads.id` 集合去重；表头拆分为 `['姓名', ...运营人员, ...(可选虚拟列), '归属次数', '唯一询盘数']`；`grandTotal` 与 `uniqueLeadCount` 严格等于唯一询盘数，同时输出 `attributionTotal`、`staffAttributionTotal`、`portAttributionTotal`、`hasMultiAttribution`。
2. **`Operator::getTotalInquiryStats()`**：
   - 支持透传 `$scope` 与引用输出 `&$summaryOut`（`unique_lead_count`、`port_attribution_total`、`has_multi_port`）。
   - 有配置端口的渠道直接复用 `OperatorInquiryScopeService::summarizeLeadPortAttributions()`，不再维护第二套多端口算法；保留「（已停用）」、「端口记录已缺失(ID:X)」、「未指定端口」及无端口渠道纯渠道汇总兼容性。
3. **`Operator::getPanelData()` 与 `Operator::getYyLeadsSubQuery()` 与 `Operator::buildPanelUnassignedOperationRows()`**：
   - 移除过期风险的 `static $admin_info_cache`；将 `$regularOpScopePanel` 透传至 `getYyLeadsSubQuery()` 与 `getTotalInquiryStats()`。
   - `getYyLeadsSubQuery()` 改用 `OperatorInquiryScopeService::parseLeadPortIds()` 与 `buildPortIntersectSqlWhere()`，按普通运营端口交集收口，并用 `count(DISTINCT l.id)` 计算人员与团队维度统计。
   - 在 `getPanelData()` 输出 `yy_data.summary`（`unique_lead_count`、`staff_attribution_total`、`team_attribution_total`、`has_multi_attribution`）与 `total_inquiry_stats_summary`。
4. **前端最小模板调整**：
   - `application/admin/view/operator/get_detail.html`：修复原 `<div class="summary-info">` 错置于 `<tbody>` 内部的 HTML 结构问题，展示「所有团队唯一询盘总数」，当存在多归属时附带展示人员归属次数合计与端口归属次数合计；因页面导出按钮（`tableExporter.exportToSingleSheet('.cross-table', ...)`）直接导出交叉表 DOM，导出结果同步包含「归属次数」与「唯一询盘数」两列。
   - `application/admin/view/operator/main_content.html`：在运营询盘汇总（人员/团队）与总询盘统计卡片头部展示「唯一询盘数」，多归属时使用 `<small>` 附注展示「归属次数 / 团队归属次数 / 端口归属次数」（保留 `<span>` 结构不破坏 `#yy_team_filter` 前端筛选脚本）。

### 3.3 验证结果

`tests/stats_final_boundary_patch_test.php` PART 1 共 **40 项断言（F1-01 ~ F1-39，含 F1-34a/F1-34b）全部通过**：11 条复合边界询盘在交叉表、控制面板 `getPanelData`、`getTotalInquiryStats`、两入口运营询盘三连屏及 Excel Sheet1/4 中，唯一询盘数均为 `11`，活跃人员+虚拟列归属次数为 `16`（渠道 10 为 `11+4=15`），端口归属次数为 `18`，混合停用/未分配/缺失端口全部完整保留。

---

## 第四章：FINAL-002 缺陷根因、修改及验证

### 4.1 修改前真实缺陷复现（本地 MySQL 5.7.26 事务隔离）

构造 5 条测试询盘（`12、13`、`12;13`、`12；13`、异常内部空格 `'1 2'`、异常前导零 `'012'`）：
1. 旧 SQL `FIND_IN_SET('12', REPLACE(REPLACE(IFNULL(l.port_id, ''), ' ', ''), '，', ','))` **仅命中了异常字符串 `'1 2'`**（因无条件删空格将 `'1 2'` 拼成了 `'12'`），却完全漏掉了顿号 `、`、英文分号 `;`、中文分号 `；`。
2. 旧 PHP `parseLeadPortIds()` 命中了 `、`、`;`、`；` 与 `'012'`（`ctype_digit('012')` 为真），与 SQL 判定严重分裂。
3. 旧 `OperatorInquiryScopeService::parsePortIds()` 仅执行 `explode(',', ...)`，未校验正整数，可能放行无效字符。
4. 两入口 `collectOperationInquiryExportData()` 调用 `formatLeadMultiPortDisplay($row['raw_port_id'], $portMetaMap)` 时未传入当前登录人端口白名单，普通运营丁振明（端口 `12,14`）导出混合询盘 `12、13;<停用端口>；999988` 时泄露了李鹏辉的端口 `13`、未授权停用端口及 `999988`。
5. 专项测试执行过程中同时暴露出 **`Operator::buildInquirySummaryClientBaseQuery()`** 另一真实缺陷：调用 `model('Client')->buildClientSearchAllBaseQuery($keyword)` 时未跳过按负责人团队（`team_name`）限制 `pr_user`，导致普通运营（亮剑队）与刘彪（猛虎队）在控制面板三连屏入口漏掉跨团队业务员跟进的本人端口/C 端询盘，与 `DataStatistics` 入口统计结果不一致。

### 4.2 最小范围修复方案

1. **统一 PHP 与 MySQL 5.7 严格端口解析规则（`OperatorInquiryScopeService`）**：
   - **PHP (`parseLeadPortIds` / `parsePortIds`)**：将全角空格 `　` 归一为半角空格，将 `，`、`、`、`;`、`；` 归一为 `,`，拆分后仅去除 token 首尾空白 `" \t\n\r\v\f"`，使用严格正则 `/^[1-9]\d*$/` 校验规范正整数（拒绝 `0`、负数、前导零 `'012'`、内部空格 `'1 2'` 及非数字字符），去重返回。`parsePortIds()` 复用 `parseLeadPortIds()`。
   - **MySQL 5.7 SQL (`buildNormalizedPortColumnSql` / `buildPortIntersectSqlWhere`)**：使用 MySQL 5.7 原生兼容表达式（不依赖 MySQL 8.0 `REGEXP_REPLACE`）：
     ```sql
     CONCAT(',', REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(IFNULL(col, ''), '，', ','), '、', ','), ';', ','), '；', ','), '　', ' '), ',')
     REGEXP ',[[:space:]]*(12|14)[[:space:]]*,'
     ```
     超过 50 个端口 ID 时自动按 50 个分片 `OR` 拼接，支持参数绑定，空/全无效数组 fail-closed 返回 `'1=0'`。
   - `applyScopeToQuery()`、以及 `Operator` 和 `DataStatistics` 中的 `parseCsvPortIdsForOperatorInquiry()`、`buildLeadPortIntersectAdminPortsWhere()` 全部委托至共享 Service。
2. **强化权限与 fail-closed 防护**：
   - `Operator::applyRegularOperatorInquiryScope()` 与 `DataStatistics::applyRegularOperatorInquiryScope()` 均按 `admin_id` 回表实时校验 `is_open === 1`，账号不存在或已停用直接 `1=0`。
   - `Operator::buildInquirySummaryClientBaseQuery()` 对运营询盘统计场景（`$excludeRepeatSource === false`）传入 `$skipOrgUserLimit = true`，避免按运营自身团队错误过滤业务员 `pr_user`，使控制面板三连屏与数据统计管理三连屏在普通运营、刘彪、超管视角下达成 100% 一致。
3. **Excel Sheet4 端口权限边界保护**：
   - `OperatorInquiryScopeService::formatLeadMultiPortDisplay($rawPortId, array $portMetaMap, ?array $allowedPortSet = null)` 增加可选权限集合参数：
     - 超管 / 全局权限管理人员 / 刘彪整 C 端（`$allowedPortSet === null`）：保留完整真实多端口展示元数据。
     - 普通运营人员（`$allowedPortSet !== null`）：仅展示其合法授权端口集合内的端口名称，绝不泄露他人端口或未授权停用/缺失端口。
   - 保持 `PhonePrivacyService::maskInquiryExportRows()` 手机号及客户名数字脱敏逻辑与运营成交订单原有查看权限（组 12/13/16）完全不变。

### 4.3 验证结果

`tests/stats_final_boundary_patch_test.php` PART 2 共 **30 项断言（F2-01 ~ F2-30）全部通过**：
- 20 类分隔符与边界样本（`,`、`、`、`；`、`;`、`，`、全角空格、制表符、混合分隔、重复、空串、NULL、无效字符、`112`/`120`/`1120`、`'1 2'`、`'012'` 等）在 PHP 与真实本地 MySQL 5.7.26 上 20/20 完全一致。
- 普通运营丁振明交叉表/三连屏/Excel Sheet4 仅见合法交集端口，伪造李鹏辉参数返回 `0`；无端口运营与停用运营均 fail-closed 返回 `0`；刘彪整 C 端 4 种端口全覆盖且无法跨渠道越权；两入口统计与导出完全一致。

---

## 第五章：FINAL-003 缺陷根因、修改及验证

### 5.1 缺陷根因

在修改前的 `DataStatistics::collectOperationInquiryExportData()`（原第 3855 行）与 `Operator::collectOperationInquiryExportData()`（原第 6125 行）中：
1. 先执行 `$rawRowsRaw = $detailQuery->select();`（含全表 `crm_contacts` `GROUP_CONCAT` 子查询、`LEFT JOIN admin`、`LEFT JOIN crm_inquiry`），将全部符合条件记录一次性拉入 PHP 内存；
2. 之后才在 `foreach` 中判断 `if (count($rawRows) >= self::EXPORT_MAX_RAW_DETAIL_ROWS)` 并抛出异常。
当查询命中数十万条数据时，PHP 在进入 `foreach` 之前即可能因大结果集耗尽内存（OOM）。

此外，经全面排查本次 3 个主要文件内全部 `EXPORT_MAX_RAW_DETAIL_ROWS` 使用点：团队业绩与业务员业绩导出（共 4 处）在上一轮已全部采用 `BusinessPerformanceSplitService::iterateQueryByIdCursor()` 主键游标分批读取，无同类全量 `select()` 缺陷。

### 5.2 最小范围修复方案（`DataStatistics.php` 与 `Operator.php` 同构实现）

1. **前置轻量数量预检 + 虚拟分组精准游标预扫**：
   - 在加载 Sheet1/2/3 与明细字段之前，先按最终原始明细口径（含时间、有效询盘 `status=1`、组织、来源、权限、`username` 筛选）构建 `$rawCandidateBaseQuery`。
   - **常规导出模式**：直接执行轻量 SQL `(clone $rawCandidateBaseQuery)->count('DISTINCT l.id')`；若大于上限 `$maxRawRows`（生产默认 `100000`），立即抛出 `\RuntimeException('当前查询范围内的明细数量超过单次同步Excel导出安全上限（' . $maxRawRows . '条），请缩小时间范围或按照来源、人员分批导出。')`，零明细数据加载进 PHP 内存。
   - **虚拟历史分组模式（`username === '历史已停用／未分配端口'`）**：绝不按未过滤候选总数误拒；先按来源映射启用运营已分配端口集合（同时修复了 `$inquiry_id <= 0` 全来源导出时按来源逐一映射的准确性），再以稳定主键降序游标（`l.id <= $cursorUpper ORDER BY l.id DESC LIMIT $batchSize`）每次仅扫描 `(l.id, l.inquiry_id, l.port_id)` 三个轻量字段，逐条应用 `OperatorInquiryScopeService::leadMatchesUnassignedVirtualGroup()`；**当且仅当最终命中记录出现第 `$maxRawRows + 1` 条时立即抛出超限异常**；候选数远大于上限但最终命中小于等于上限时正常放行。
2. **主键游标分批水合 + 彻底消除 JOIN 行膨胀**：
   - 新增私有方法 `buildAssignedPortSetByInquiryMap()` 与 `hydrateOperationInquiryRawDetailRowsByIds()`。
   - Sheet4 按批次主键 `$batchIds`（默认每批 `2000` 条）分别从 `crm_leads`、`crm_contacts`（`WHERE leads_id IN (...) GROUP BY leads_id`）及内存缓存的 `adminTeamMap`/`inquiryDisplayMap` 水合组装，彻底消除 `LEFT JOIN admin` 或关联表造成明细行重复的可能，并保持严格 `l.id DESC` 顺序与每批超限二次防线。
3. **测试隔离阈值保护**：
   - 新增私有属性 `private $exportMaxRawDetailRows = self::EXPORT_MAX_RAW_DETAIL_ROWS;`（默认 `100000`）与 `private $operationExportBatchSize = 2000;`，仅允许隔离单元测试通过 PHP 反射注入小阈值（如 5/10/14/15/20）验证真实 MySQL 边界，绝不读取任何外部 HTTP 请求参数。
4. **明确失败与文件安全**：
   - `exportOperationInquirySummary()` 在 `collectOperationInquiryExportData()` 抛出异常后直接由 `catch (\Throwable)` 返回 JSON `code=500` 明确提示，此时尚未创建 PhpSpreadsheet 对象、未向输出流写入任何字节、绝不返回损坏或不完整 Excel 文件。

### 5.3 验证结果

`tests/stats_final_boundary_patch_test.php` PART 3 共 **28 项断言（F3-01 ~ F3-28）全部通过**：
- 真实 MySQL 5.7 验证了低于上限、恰好等于上限、超限 1 条、明显超限（SQL 监听确认命中 `COUNT(DISTINCT)` 预检且零 `kh_name`/`GROUP_CONCAT` 水合查询）、空结果、跨 4 批含尾批无重无漏、虚拟分组候选大于上限但命中小于上限放行、虚拟分组精准卡线、权限过滤后放行、双联系方式不膨胀、`exportOperationInquirySummary` 超限返回 JSON 500 零输出流污染。
- 真实 PhpSpreadsheet `.xlsx` 写出（11,438 bytes）与回读验证通过（4 个工作表完整、Sheet4 共 16 行 = 1 表头 + 15 数据行、严格 `id DESC`），临时文件在 `finally` 中自动清理。
- 纯内存边界验证确认 `100000` 通过、`100001` 触发异常（**注：此项为纯内存计数边界验证，并非真实 100,000 行 MySQL 与 PhpSpreadsheet 内存压力测试**）。

---

## 第六章：唯一询盘数、人员归属次数、端口归属次数的统一规则

经过本轮收尾改造，全站运营询盘统计（控制面板交叉表、控制面板运营询盘汇总、总询盘统计、两入口运营询盘三连屏及 Excel 导出）统一遵循三口径清晰区分原则：

| 指标名称 | 统计主键/去重维度 | 业务含义 | 示例（1 条询盘同时挂端口 12[运营A]、14[运营A]、13[运营B]） |
|---|---|---|---|
| **唯一询盘数**（`unique_lead_count` / 交叉表 `唯一询盘数` 列与 `grandTotal`） | 按 `crm_leads.id` 严格去重 | 真实发生的客户询盘条数（跨端口/跨运营绝不重复累加） | `1` |
| **人员/列归属次数**（`staff_attribution_total` / 交叉表 `归属次数` 列） | 按 `(crm_leads.id, 运营人员或虚拟分组)` 去重后求和 | 各运营人员（含虚拟历史分组）实际关联到的询盘次数之和；同一运营多个端口命中同条询盘只计 1 次 | `2`（运营 A 计 1 + 运营 B 计 1） |
| **端口归属次数**（`port_attribution_total`） | 按 `(crm_leads.id, port_id)` 去重后求和 | 各运营端口实际关联到的询盘次数之和；同一询盘内重复出现的同一端口 ID 去重为 1 | `3`（端口 12 + 端口 14 + 端口 13） |

- 不再将「人员归属次数」或「端口归属次数」伪装为「唯一询盘数」。
- 不为凑平总数而强行将多端口询盘只分配给某一个运营人员，也不丢弃任何真实端口关联。

---

## 第七章：历史停用及未分配端口统计规则

全站统一复用 `OperatorInquiryScopeService` 共享判定，覆盖全部 6 类端口状态：

1. **正常有效且已分配给启用运营的端口**：归属对应启用运营人员。
2. **仍合法绑定到启用运营的已停用端口**：保留其真实人员归属及「（已停用）」展示标签，不因端口停用无依据地抹除既有归属。
3. **正常有效但未分配给任何启用运营的端口**：归入虚拟历史分组「历史已停用／未分配端口」。
4. **未绑定给启用运营的已停用端口**：归入虚拟历史分组「历史已停用／未分配端口」，并标注「（已停用）」。
5. **端口记录已在 `crm_inquiry_port` 中缺失的孤儿端口 ID**：归入虚拟历史分组，并在端口明细与总询盘统计中保留「端口记录已缺失(ID:X)」。
6. **空端口（`NULL` / 空字符串 / 无有效正整数 ID）**：归入虚拟历史分组，并在端口明细与总询盘统计中兜底为「未指定端口」（无端口配置的渠道按渠道整体统计）。
7. **混合端口询盘（同时含正常已分配端口与历史停用/未分配/缺失端口）**：**独立判定而非互斥 `else`**，正常端口归属对应运营，未认领的历史端口归属「历史已停用／未分配端口」，而该询盘在「唯一询盘数」口径中仍严格计为 `1`。

---

## 第八章：普通运营权限及刘彪整 C 端范围验证

| 账号/角色 | 权限判定依据 | 交叉表 | 控制面板汇总 | 两入口三连屏 | Excel Sheet4 端口展示 | 越权构造参数防护 |
|---|---|---|---|---|---|---|
| **普通运营**（如丁振明 `312`，渠道 10，端口 `12,14`） | `OperatorInquiryScopeService` `channel_ports` | 仅展示本人列与合法询盘 | 按端口交集收口 | 两入口一致，仅本人授权端口交集 | 仅展示本人授权端口，不泄露他人/未授权端口 | 伪造他人 `username`（如李鹏辉）或他渠道均返回 `0` |
| **无端口普通运营** | `mode = 'empty'` | 返回 `0` | 返回 `0` | 两入口返回 `0` | 返回空，绝不放开整渠道 | 始终 `1=0` |
| **已停用运营账号**（`is_open = 0`） | 实时回表 `admin.is_open` | 返回 `0` | 返回 `0` | 两入口返回 `0` | 返回空（fail-closed） | 始终 `1=0` |
| **刘彪**（`admin_id = 317`，整 C 端 `inquiry_id = 12`） | `OperatorInquiryScopeService` `whole_channel` | 覆盖整 C 端含虚拟列 | 覆盖整 C 端 | 两入口一致，含正常/未分配/空/停用端口 | 完整保留 C 端真实多端口元数据 | 跨渠道请求 `inquiry_id = 10` 或 `24` 返回 `0` |
| **超级管理员 / 全局权限角色** | 全局视角 | 全量（含虚拟列） | 全量 | 全量且两入口一致 | 完整保留全部真实多端口元数据 | 保持原有全局权限 |
| **运营管理 → 成交订单** | 保持既有现状 | — | — | — | 保留组 12/13/16 现有查看权限及脱敏 | 未改动既有权限设计 |

---

## 第九章：Excel 数据量限制、预检及内存资源保护

1. **安全上限值**：继续严格保持 `EXPORT_MAX_RAW_DETAIL_ROWS = 100000`，未扩大上限掩盖风险。
2. **前置预检与流控**：
   - 常规查询在加载任何明细字段前先执行 `COUNT(DISTINCT l.id)`，超限瞬间中止。
   - 虚拟分组查询按主键降序游标分批（默认 `2000` 条/批）仅拉取 `(id, inquiry_id, port_id)`，命中第 `100001` 条瞬间中止。
   - Sheet4 水合同样按 `2000` 条/批查询，消除一次性拉取全量 `crm_leads` + 全表 `crm_contacts` 子查询的内存尖峰。
3. **PhpSpreadsheet 内存约束防御性评估（客观披露）**：
   - 业务安全上限 `100000` 条是允许进入同步导出的最大记录阈值，**不代表任意 PHP `memory_limit` 配置下 PhpSpreadsheet 都能在同步请求中稳定生成 100,000 行 4-Sheet `.xlsx` 文件**。
   - PhpSpreadsheet 默认采用内存单元格集合（每个单元格约占 1~1.5 KB PHP 内存）；若 Sheet4 达 100,000 行 × 9 列（90 万单元格），在典型 256MB~512MB `memory_limit` 下仍可能触发内存不足或网关超时。
   - 本轮严格遵守要求不改造为异步队列、不更换组件、不修改服务器 `memory_limit` 与 Nginx 超时；线上建议引导业务在单次导出超过 2~3 万行时按时间区间或来源/人员分批导出，若未来存在常态化 10 万行级同步导出需求，再另行立项接入现有 Redis 异步流式导出架构。

---

## 第十章：实际新增和修改文件完整清单

### 10.1 实际修改的生产文件（共 5 个，新增生产文件 0 个）

| 序号 | 文件路径 | 文件类型 | 修改原因 |
|---|---|---|---|
| 1 | `application/admin/service/OperatorInquiryScopeService.php` | 核心 Service | 统一 PHP 与 MySQL 5.7 多分隔符严格端口解析规则；为 Excel Sheet4 多端口格式化增加 `$allowedPortSet` 权限收敛参数 |
| 2 | `application/admin/controller/Operator.php` | 核心 Controller | 修复 FINAL-001（交叉表去重、混合历史端口、`getTotalInquiryStats`、`getPanelData`、`getYyLeadsSubQuery`）、FINAL-002（端口解析/权限统一及 `buildInquirySummaryClientBaseQuery` 运营视角对齐）、FINAL-003（运营询盘导出前置预检与游标分批） |
| 3 | `application/admin/controller/DataStatistics.php` | 核心 Controller | 修复 FINAL-002（端口解析/实时停用校验/Sheet4 端口权限边界）与 FINAL-003（与 `Operator` 同构的导出前置预检、虚拟分组精准预扫与游标分批水合） |
| 4 | `application/admin/view/operator/get_detail.html` | 直接关联视图模板 | 修复 `<div class="summary-info">` 错误嵌套于 `<tbody>` 内，明确展示交叉表「所有团队唯一询盘总数」与「人员/端口归属次数合计」 |
| 5 | `application/admin/view/operator/main_content.html` | 直接关联视图模板 | 在控制面板运营询盘汇总（人员/团队）与总询盘统计卡片头部展示「唯一询盘数」，多归属时附注「归属次数/端口归属次数」 |

> 说明：超出预计的 3 个主要 PHP 文件之外，仅对直接关联的 2 个控制面板 HTML 模板做了最小必要展示调整（合计 28 行变动），符合任务第 4 节“如果需要明确区分唯一询盘数量和归属次数，允许对直接关联的 HTML 模板做最小必要修改”的授权；`Products.php`、`PersonOrderService.php`、`BusinessPerformanceSplitService.php`、`Order.php`、`OrderRecycleService.php`、`PhonePrivacyService.php`、`ShippingApplyService.php` 及数据库配置文件均 **零修改**。

### 10.2 实际新增的测试与报告文件（共 2 个）

| 序号 | 文件路径 | 用途 |
|---|---|---|
| 1 | `tests/stats_final_boundary_patch_test.php` | 本轮 FINAL-001 / FINAL-002 / FINAL-003 专项自动化测试脚本（111 项断言） |
| 2 | `内贸CRM_全站统计准确性与软删除适配_最后三处边界问题收尾实施报告.md` | 本轮最终专项实施报告（本文件） |

---

## 第十一章：实际修改方法、代码位置及必要性

| 文件 | 方法 / 区块 | 归属问题 | 修改内容与必要性 |
|---|---|---|---|
| `OperatorInquiryScopeService.php` | `parsePortIds()`、`parseLeadPortIds()` | FINAL-002 | 统一全角空格与 5 类分隔符，严格 `/^[1-9]\d*$/` 校验，拒绝前导零与内部空格，使 PHP 与 MySQL 5.7 判定 100% 等价 |
| `OperatorInquiryScopeService.php` | `buildNormalizedPortColumnSql()`、`buildPortIntersectSqlWhere()`、`applyScopeToQuery()` | FINAL-002 | 新增 MySQL 5.7 兼容 `CONCAT + REPLACE + REGEXP ',[[:space:]]*(...)[[:space:]]*,'` 50-ID 分片匹配，替换旧 `FIND_IN_SET` 漏分隔符及删空格误拼 `'1 2'` 缺陷 |
| `OperatorInquiryScopeService.php` | `formatLeadMultiPortDisplay()` | FINAL-002 | 支持 `?array $allowedPortSet = null`，普通运营 Excel Sheet4 仅展示合法授权端口，超管/刘彪保留完整元数据 |
| `Operator.php` | 属性 `$exportMaxRawDetailRows`、`$operationExportBatchSize` | FINAL-003 | 封装导出上限与分批大小（默认 `100000` / `2000`），仅支持隔离测试反射验证，不接受 HTTP 注入 |
| `Operator.php` | `getPanelData()` | FINAL-001 | 移除过期静态缓存；透传 `$regularOpScopePanel`；使用 `COUNT(DISTINCT l.id)`；输出 `yy_data.summary` 与 `total_inquiry_stats_summary` |
| `Operator.php` | `getYyLeadsSubQuery()` | FINAL-001/002 | 透传 `$scope`；改用共享 `parseLeadPortIds` 与 `buildPortIntersectSqlWhere`；按普通运营端口交集收口 |
| `Operator.php` | `getCrossData()` | FINAL-001/002 | 取消活跃运营与虚拟列互斥 `else`；按 `lead_id` 严格去重；拆分「归属次数」与「唯一询盘数」列；普通运营仅展示授权列 |
| `Operator.php` | `buildPanelUnassignedOperationRows()` | FINAL-001 | 增加 `lead_id` 去重防护 |
| `Operator.php` | `getTotalInquiryStats()` | FINAL-001 | 复用 `OperatorInquiryScopeService::summarizeLeadPortAttributions()`，保留混合缺失端口、停用标签与 `$summaryOut` 摘要 |
| `Operator.php` | `buildInquirySummaryClientBaseQuery()` | FINAL-002 | 当 `$excludeRepeatSource === false`（运营询盘三连屏与导出）时跳过按负责人团队过滤 `pr_user`，解决普通运营/刘彪两入口不一致缺陷 |
| `Operator.php` | `parseCsvPortIdsForOperatorInquiry()`、`buildLeadPortIntersectAdminPortsWhere()`、`applyRegularOperatorInquiryScope()` | FINAL-002 | 委托至共享 Service，实时校验账号 `is_open === 1` fail-closed |
| `Operator.php` | `buildAssignedPortSetByInquiryMap()`、`hydrateOperationInquiryRawDetailRowsByIds()`、`collectOperationInquiryExportData()` | FINAL-003/002 | 前置 `COUNT(DISTINCT)` 预检、虚拟分组轻量游标精准预扫、按主键分批水合防 JOIN 膨胀、Sheet4 传入 `$allowedPortSet` |
| `DataStatistics.php` | 属性 `$exportMaxRawDetailRows`、`$operationExportBatchSize`、`parseCsvPortIdsForOperatorInquiry()`、`buildLeadPortIntersectAdminPortsWhere()`、`applyRegularOperatorInquiryScope()` | FINAL-002/003 | 与 `Operator.php` 保持完全一致的端口解析、权限 fail-closed 与阈值封装 |
| `DataStatistics.php` | `buildAssignedPortSetByInquiryMap()`、`hydrateOperationInquiryRawDetailRowsByIds()`、`collectOperationInquiryExportData()` | FINAL-003/002 | 与 `Operator.php` 完全同构的前置预检、虚拟分组游标预扫、分批水合与 Sheet4 端口权限保护 |
| `get_detail.html` | `renderTable()` 合计摘要区 | FINAL-001 | 修复 HTML 闭合结构，展示「所有团队唯一询盘总数」及多归属附注 |
| `main_content.html` | 运营询盘汇总与总询盘统计头部 `.total` | FINAL-001 | 优先展示「唯一询盘数」，多归属时附注归属次数，兼容 `#yy_team_filter` 前端脚本 |

---

## 第十二章：新增专项测试结果

脚本路径：`tests/stats_final_boundary_patch_test.php`
执行命令：`php tests/stats_final_boundary_patch_test.php`
退出码：`0`

| 测试分组 | 验证方式分类 | PASS | FAIL | SKIP |
|---|---|---:|---:|---:|
| `ENV` | 本地 MySQL 5.7.26 与 InnoDB 事务支持核验 | 3 | 0 | 0 |
| `FINAL-001` | 真实 MySQL 5.7 事务隔离 + Controller 级实测 | 40 | 0 | 0 |
| `FINAL-002` | 真实 MySQL 5.7 SQL vs PHP 一致性实测 + Controller 权限实测 + 静态脱敏核验 | 30 | 0 | 0 |
| `FINAL-003` | 真实 MySQL 5.7 事务隔离 + 反射注入小阈值 + SQL 监听 + 真实 `.xlsx` 写出回读（26项）+ 纯内存 `100000/100001` 边界验证（2项） | 28 | 0 | 0 |
| `SAFETY` | 临时文件清理 + 7 张业务表全字段 SHA-256 指纹 + Redis DB1 业务键指纹 | 10 | 0 | 0 |
| **合计** | — | **111** | **0** | **0** |

> 验证方式明确区分：
> - **真实 MySQL 5.7 验证**：全部 SQL 端口匹配、交叉表、三连屏、权限交集、刘彪整 C 端、前置预检、分批游标、虚拟分组预扫均在真实本地 MySQL 5.7.26 事务内执行并强制回滚。
> - **真实 Excel 文件写出与回读验证**：使用 PhpSpreadsheet 实际写出 `11,438 bytes` `.xlsx` 并通过 `IOFactory::load()` 回读校验 4 个 Sheet 与全部数据行，随后清理临时文件。
> - **纯内存模拟验证**：`F3-27`（100,000）与 `F3-28`（100,001）为纯内存计数边界验证，未向本地 MySQL 写入 10 万条记录，亦不等同于真实 10 万行 Excel 内存压力测试。
> - **真实浏览器/HTTP 人工验证**：本轮未在真实浏览器中逐屏点击验收，详见第十六章待人工验收清单。

---

## 第十三章：原 472 项自动化测试回归结果

全部 4 份历史测试脚本在未作任何修改、未降低任何断言标准的前提下全量重跑，全部通过：

| 测试脚本 | 覆盖主题 | PASS | FAIL | SKIP | 退出码 |
|---|---|---:|---:|---:|---:|
| `tests/stats_soft_delete_regression_test.php` | 全站统计准确性与软删除回归 | 102 | 0 | 0 | 0 |
| `tests/order_recycle_phase2_test.php` | 订单软删除、回收站、恢复、发货防删保护 | 158 | 0 | 0 | 0 |
| `tests/order_add_draft_patch_test.php` | 订单草稿转正与 Redis 并发提交锁保护 | 52 | 0 | 0 | 0 |
| `tests/stats_boundary_patch_test.php` | 上一轮四类统计边界专项测试 | 160 | 0 | 0 | 0 |
| **原回归小计** | — | **472** | **0** | **0** | **全 0** |
| **叠加本轮新增专项** | `tests/stats_final_boundary_patch_test.php` | **111** | **0** | **0** | **0** |
| **新旧累计总计** | — | **583** | **0** | **0** | **全 0** |

---

## 第十四章：本地 MySQL 及 Redis 业务数据保护结果

1. **数据库 DDL 与索引**：本轮 **未执行任何** `ALTER TABLE`、`CREATE/DROP TABLE`、`TRUNCATE`、`CREATE/DROP INDEX` 或其他持久化 DDL 操作；未连接任何线上数据库或线上 Redis。
2. **本地 `crmneimao` 业务表前后全量指纹核对（行数 + 主键集合 SHA-256 + 关键字段内容 SHA-256）**：

| 业务表 | 行数（前 = 后） | 主键集合与全字段 SHA-256 指纹 |
|---|---:|---|
| `crm_leads` | 114 | 前后 100% 一致（`data_sha256=606f01b4...`） |
| `crm_contacts` | 233 | 前后 100% 一致（`data_sha256=0e39e290...`） |
| `crm_inquiry` | 8 | 前后 100% 一致（`data_sha256=810a217e...`） |
| `crm_inquiry_port` | 73 | 前后 100% 一致（`data_sha256=7459e91c...`） |
| `admin` | 98 | 前后 100% 一致（`data_sha256=68dd2674...`） |
| `crm_client_order` | 200 | 前后 100% 一致（`data_sha256=99dadfb2...`） |
| `crm_order_item` | 413 | 前后 100% 一致（`data_sha256=a7e44fb2...`） |

3. **本地 Redis DB1 安全保护核对**：
   - 未执行 `FLUSHALL` / `FLUSHDB`，未修改或删除原有登录 Session、异步导出任务、查重任务等既有业务键。
   - 专项测试前后原有非本次 CLI 会话键数量（`71`）及键集合 SHA-256 指纹（`b017a283a6a78e1f19ddf830d4564befc7453766b596d5ce402b2f5dbda5360c`）100% 一致。
   - **如实记录 ThinkPHP CLI Session 驱动行为**：在运行各 CLI 测试脚本触发 `Session::init()` 时，ThinkPHP 的 Redis Session 驱动（`config/session.php`）在脚本生命周期内会产生对应的 CLI 临时 Session 键（如 `total` 由首次运行前 `62` 增长至 `71` 为多次 CLI 测试运行自然生成的临时 Session 键，均为脚本自身 CLI 会话，未触碰任何原有业务键）。

---

## 第十五章：既有 Q1 至 Q8 及其他业务规则保持情况

| 规则编号 | 业务规则 | 本轮保持情况 |
|---|---|---|
| **Q1** | 正常询盘统一 `crm_leads.status = 1`，排除公海客户及未转化线索，保留原返单排除规则 | 完整保持（102+160+111 项回归全通过） |
| **Q2** | 有效成交订单统一使用 `order_time` 统计成交时间 | 完整保持 |
| **Q3** | 业务人员业绩表及 Excel 页脚仅合计符合条件的可见明细，排除隐藏考核名单 | 完整保持 |
| **Q4** | 历史统计允许显示停用来源/端口并保留「（已停用）」标签，新建业务禁选停用项 | 完整保持 |
| **Q5** | 保持原有询盘数、成单率、利润率等计算口径，不乱套订单专属筛选到询盘分母 | 完整保持 |
| **Q6** | 审核通过订单软删除后不自动联动修改 `crm_leads.issuccess` | 完整保持 |
| **Q7** | 优先按 `crm_order_item` 真实产品数量统计，不将 `0`/NULL/负数折算为 1，无明细历史订单不虚构销量 | 完整保持 |
| **Q8** | 保留「历史已停用／未分配端口」虚拟历史统计分组，有效成交订单统一 `check_status = 2 AND is_deleted = 0` | 完整保持且本轮补齐控制面板交叉表混合端口场景 |
| **其余 35 项保护功能** | 订单软删/回收/恢复、郭海波与超管权限、发货关联保护与历史追溯、草稿物理删除/定时清理/Redis锁、客户硬删、手机号与客户名数字脱敏、合同附件受控访问、刘彪整 C 端、团队业绩游标与分摊、我的询盘异步导出、旺春/秋季看板、供应链统计、业绩订单 8 子菜单等 | 全部完整保持，0 回归 |

---

## 第十六章：最终人工浏览器验收清单

以下 23 项均标记为 **【待人工浏览器验收】**，供用户在本地环境逐一核对：

1. `[待人工验收]` 超级管理员登录打开控制面板，页面加载、日期切换及重置无报错。
2. `[待人工验收]` 控制面板顶部/卡片 6 个统计按钮全部可正常打开与交互。
3. `[待人工验收]` 数据统计管理 6 个统计按钮全部可正常打开与交互。
4. `[待人工验收]` 两入口全部 36 个登记分屏位置布局完整、无错位。
5. `[待人工验收]` 32 个实际展示位置有准确数据且 4 个不适用位置表现符合既有设计。
6. `[待人工验收]` 控制面板运营询盘交叉表（`operator/getDetail`）正常渲染，末尾展示「归属次数」与「唯一询盘数」两列，页脚摘要位于表格下方且正确显示「所有团队唯一询盘总数」。
7. `[待人工验收]` 存在多端口/跨运营询盘时，交叉表行/团队/全局唯一询盘数与归属次数清晰区分，页面导出 Excel 结果与表格一致。
8. `[待人工验收]` 混合正常端口 + 停用/未分配/缺失端口询盘在交叉表与三连屏中均同时保留正常运营与「历史已停用／未分配端口」分组。
9. `[待人工验收]` 两入口运营询盘三连屏（来源 → 人员 → 端口）联动下钻数值一致。
10. `[待人工验收]` 两入口运营询盘 Excel 导出（4 个 Sheet）正常下载并可由 Excel/WPS 正常打开。
11. `[待人工验收]` 超出单次同步导出安全上限时，前端收到明确中文提示，无空白/损坏文件下载。
12. `[待人工验收]` 普通运营账号（如丁振明 `312`）登录查看控制面板交叉表、两入口三连屏与 Excel Sheet4，仅见本人授权端口，无他人端口泄露。
13. `[待人工验收]` 刘彪（`317`）登录查看控制面板与两入口运营询盘三连屏/产品分析，完整覆盖整 C 端（正常/未分配/空/停用端口）且无法跨渠道越权。
14. `[待人工验收]` 超级管理员与产品总监（如叶诗龙 `392`）产品分析权限与统计正常。
15. `[待人工验收]` 产品分析真实产品销量与历史无明细订单数量缺失提示显示正常。
16. `[待人工验收]` 业务人员业绩表页脚合计与 Excel 导出完全一致（隐藏考核名单已排除）。
17. `[待人工验收]` 团队业绩三连屏与 Excel 导出（3 个 Sheet）协同人利润分摊守恒一致。
18. `[待人工验收]` 业绩订单全部 8 个子菜单列表、筛选、导出功能正常。
19. `[待人工验收]` 订单页面顶部 6 项核心指标（成交金额、利润、询盘数量、成单率、利润率、成单数量）计算准确。
20. `[待人工验收]` 历史停用来源及端口筛选下拉项正常展示「（已停用）」标签，且重置按钮正常生效。
21. `[待人工验收]` 新建客户/新建订单表单中已停用来源与端口均不可选择。
22. `[待人工验收]` 订单回收列表、恢复功能及历史发货追溯正常。
23. `[待人工验收]` 普通业务员与运营视角手机号及客户名称数字脱敏保持正常。

---

## 第十七章：实际生产发布文件清单及上线注意事项

### 17.1 生产环境发布文件清单（仅 5 个文件）

1. `application/admin/service/OperatorInquiryScopeService.php`
2. `application/admin/controller/Operator.php`
3. `application/admin/controller/DataStatistics.php`
4. `application/admin/view/operator/get_detail.html`
5. `application/admin/view/operator/main_content.html`

> 注：`tests/stats_final_boundary_patch_test.php` 与各类 `.md` 实施报告仅用于仓库归档与测试环境验证，无需发布至线上生产 Web 目录（或按仓库常规发布流程隔离 `tests/`）。

### 17.2 上线注意事项

1. **无需数据库变更**：线上数据库与索引已在前期完成同步，本次上线 **不需要** 执行任何 SQL 迁移或索引变更。
2. **无需修改服务器配置**：无需调整 PHP `memory_limit`、Nginx 超时、Redis 配置或 Supervisor 队列。
3. **模板缓存清理**：发布完成后建议清理线上 `runtime/temp/` 下的 ThinkPHP 视图编译缓存，确保 `get_detail.html` 与 `main_content.html` 最新模板立即生效；如开启 OPcache，请重载 PHP-FPM。
4. **上线后冒烟建议**：使用超管、普通运营（如丁振明）、刘彪账号依次访问控制面板、交叉表、两入口运营询盘三连屏并各试导出一份小时间范围 Excel，确认响应与脱敏正常。

---

## 第十八章：未解决问题、未验证事项及最终结论

### 18.1 未解决问题

本轮指定的 `FINAL-001`、`FINAL-002`、`FINAL-003` 三类统计边界问题 **已全部解决，无未解决的代码级缺陷**。

### 18.2 未验证事项（如实披露）

1. **真实浏览器人工页面验收**：23 项人工页面点击与视觉/Layui 交互验收尚未在真实浏览器执行（详见第十六章）。
2. **真实 100,000 行 MySQL + PhpSpreadsheet 内存与耗时压力测试**：未在本地写入 10 万条真实业务记录执行端到端同步 Excel 写出压测；`100000/100001` 边界仅通过纯内存逻辑验证，小阈值（5/10/14/15/20）在真实 MySQL 5.7 上完成了端到端验证。
3. **跨浏览器 Excel 导出体验**：`get_detail.html` 前端导出依赖浏览器端 `tableExporter.exportToSingleSheet('.cross-table', ...)`，需在人工验收时于实际常用浏览器确认下载与样式渲染正常。

### 18.3 最终结论

本轮收尾补修精准聚焦 `FINAL-001`、`FINAL-002`、`FINAL-003`，最小范围改动 5 个生产文件，新增 111 项专项自动化测试并保持原 472 项自动化测试 100% 回归通过（累计 **583 项通过，0 失败，0 跳过**），本地数据库与 Redis 原有业务数据零永久污染。**本次全站统计准确性专项代码修改阶段正式收尾结束**，现停止工作并交由用户审核代码改动、审阅本报告及开展本地人工浏览器验收。
