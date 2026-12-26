# 内贸CRM全站统计准确性与软删除适配 — 第二阶段实施报告

> **项目名称**：河南豫工机械内贸版 CRM  
> **专项名称**：《内贸CRM_全站统计准确性与软删除适配专项改造》  
> **实施日期**：2026-12-25  
> **实施环境**：本地开发环境（Windows + phpstudy_pro，PHP 7.4.3，MySQL 5.7.26，Redis 127.0.0.1:26739）  
> **报告状态**：第二阶段本地代码修改、静态语法检查、独立 SQL 对照与自动化回归已完成；待用户审核及本地浏览器人工验收。未执行 `git commit`、`git push` 或服务器部署。

---

## 第一章：项目身份及 Git 基线

| 核验项 | 核验结果 |
|---|---|
| 实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 项目身份确认 | **河南豫工机械内贸版 CRM**（ThinkPHP 5.1 + PHP 7.4 + MySQL 5.7 + Redis + Layui + jQuery） |
| 本地数据库连接 | `127.0.0.1:3306` / 数据库 `crmneimao`（UTF8MB4） |
| 本地 Redis 连接 | `127.0.0.1:26739` / DB 1 / 前缀 `crm_in_`（DBSize = 40，前后未变） |
| 当前 Git 分支 | `master` |
| 当前完整 Git HEAD | `e3f9fbf1d36fd37b20f46534a1b8c3bbd634e381`（提交说明：`订单软删除与订单回收彻底完成`） |
| 与第一阶段 HEAD 一致性 | **完全一致**，无额外中间提交或冲突 |
| 初始工作区状态 | 干净（仅存在未跟踪文件 `内贸CRM_全站统计准确性与软删除适配_第一阶段只读分析报告.md`） |
| 第一阶段只读分析报告读取 | 已完整读取全部 21 章（含第 4/6/8/12/14/15/16/17/18/20 章），原报告保持完整未修改 |
| 本地测试前业务数据基线 | `crm_client_order=200`（有效 `check_status=2 & is_deleted=0` 153 笔、软删 `id=239` 1 笔、待审核 11 笔、审核失败 18 笔、草稿 17 笔；有效金额 `88,083,000.00` 元，有效利润 `50,066,806.00` 元）；`crm_order_item=413`（有效明细 159 行，`SUM(qty)=159`，其中 33 行关联软删产品、23 行关联软删分类）；`crm_leads=114`（`status=1` 104 条，排返单 94 条，`issuccess=1` 71 条）；`crm_inquiry=8`（已停用 1 个：`id=24 测试询盘来源`）；`crm_inquiry_port=73`（已停用 3 个，含 `id=87 测试运营端口`）；`admin=98`；历史停用样本 `crm_leads.id=121`、`order.id=248` 及多明细样本 `id=117/143/242` 均已重新核实存在且状态与第一阶段一致 |

---

## 第二章：用户确认的 8 项业务规则落实情况

| 规则编号 | 用户正式确认口径 | 实际实施方式 | 关键改动位置 |
|---|---|---|---|
| **Q1** | 公海询盘不计入正常询盘统计，统一 `crm_leads.status = 1`（排除 `status=0` 线索、`status=2` 公海），保留原有返单排除规则；不改公海管理/线索管理自身功能 | 在 `DataStatistics::buildInquirySummaryClientBaseQuery()` 补充 `l.status = 1`，并对 `DataStatistics`、`Operator`、`Order`、`PersonOrderService`、`CheckOrderService` 全部正常询盘聚合与成单率分母核验统一 `status = 1` 与原有返单规则 | `DataStatistics.php`、`Operator.php`、`Order.php` |
| **Q2** | 成交业绩统一按 `order_time` 统计（不再按 `create_time`）；询盘时间仍用 `at_time`，待审核/审核失败/草稿原有时间规则不动 | `Index::main()` 月成交金额、月有效订单数、月目标完成率、月业绩排行及首页有效订单卡片统一切换为 `check_status = 2`、`is_deleted = 0`、`order_time`；使用单次批量 `GROUP BY pr_user` 聚合 | `Index.php` |
| **Q3** | 业务人员业绩表页脚与全部符合条件的可见明细一致，保留 `getPerformanceExcludeUsernames()` 隐藏考核名单且不扩散到其他报表 | `DataStatistics::getPerformanceData()`、`collectBusinessPerformanceExportData()` 及遗留 `Operator::getPerformanceData()` 先过滤考核排除名单，再基于全部符合条件的可见行重算 `total_profit`、`total_money`、`total_order_count`、`total_inquiry_count` 及占比；Excel 导出与页面页脚完全一致 | `DataStatistics.php`、`Operator.php` |
| **Q4** | 历史查询与历史统计筛选器可选择已停用的询盘来源及运营端口：启用项在前、停用项在后，停用项展示加 `（已停用）` 后缀、提交值仍为原 ID 或原始名称；新建表单继续禁选停用项 | 保留 `CrmInquiry::listEnabledNames()` 和 `CrmInquiryPort::listEnabledNames()` 语义完全不变；新增 `listAllForFilter()`（返回 `['value' => 原名, 'label' => 原名/原名（已停用）, 'status' => 0/1]`）、`findIdsByName()`、`getDisplayNameMapByIds()`；全面接入业绩订单 7 个子菜单、运营成交订单及检查订单的下拉与查询 | `CrmInquiry.php`、`CrmInquiryPort.php`、`Order.php`、`Operator.php`、`CheckOrderService.php` 及 9 个视图模板 |
| **Q5** | 询盘数量与成单率分母保持现有计算口径；不将供应商/产品/金额区间等订单专属筛选强行套到询盘侧；保留零值保护与允许超过 100% 的成单率公式 | 仅修复错误的 `oper_user` 过滤、旧 `kh_status` 字段及 `array_filter` 丢 0 问题；未改动任何成单率（`成单数/询盘数×100%`）或利润率（`利润/成交金额×100%`）既有公式 | `Order.php`、`PersonOrderService.php`、`CheckOrderService.php` |
| **Q6** | 订单软删除不自动修改 `crm_leads.issuccess`（不改变成交身份、公海流转资格、客户等级及生命周期） | **保持现状，未做代码修改**；未修改 `OrderRecycleService.php`，未批量改写任何 `crm_leads.issuccess`；自动化测试 `B-12` 已验证软删订单后 `issuccess` 保持不变 | 无代码改动（ISS-014 保持现状） |
| **Q7** | 产品分析优先使用 `crm_order_item` 订单明细表统计，同时兼容无明细历史订单；不丢弃软删产品/分类，不因同名产品 JOIN 重复放大，严格区分订单笔数与 `SUM(qty)` 销量 | 重写 `Products::getOrderProdData()`、`productCategoryCount()`、`productCountryCount()`：强制 `o.check_status=2 & o.is_deleted=0`，主查询 `JOIN crm_order_item` 并按主键 `LEFT JOIN crm_products`/`crm_product_category`（去除 `is_deleted=0` 过滤），用 `NOT EXISTS` 补充无明细历史订单；产品维度以 `SUM(qty)` 计算真实销量 | `Products.php` |
| **Q8** | 运营询盘汇总三连屏、控制面板及 Excel 导出新增虚拟分组 `历史已停用／未分配端口`，保留已停用/未分配/空端口历史数据，第三屏可下钻，普通运营严格受 `OperatorInquiryScopeService` 权限约束不得越权 | 在 `DataStatistics.php` 和 `Operator.php` 定义常量 `VIRTUAL_UNASSIGNED_OPERATOR_GROUP = '历史已停用／未分配端口'`；三连屏第二屏、第三屏下钻、Excel Sheet2/3/4 及控制面板汇总/交叉表完整支持；新增 `applyRegularOperatorInquiryScope()` 在后端强制校验普通运营权限（保留刘彪 317 整 C 端权限） | `DataStatistics.php`、`Operator.php` |

---

## 第三章：18 项问题（ISS-001 至 ISS-018）实施闭环

| 编号 | 级别 | 原始问题 | 实际涉及文件 | 实际修改方法 | 修改前问题 | 修改后解决方案 | 验证方式 | 测试结果 | 解决状态与剩余风险 |
|---|---|---|---|---|---|---|---|---|---|
| **ISS-001** | P0 | 业务员控制面板绩效月排行口径错误且有重复循环 | `application/admin/controller/Index.php` | `Index::main()` | 使用旧 `status='审核通过'`、缺 `is_deleted=0`、用 `create_time` 按月且含被覆盖的重复 N+1 循环 | 统一改为 `check_status=2`、`is_deleted=0`、`order_time`；删除被覆盖重复循环；改单次 `GROUP BY pr_user` 批量查询（命中 `idx_deleted_check_ordertime`） | 独立 SQL + `F-03/04/05/06` + EXPLAIN | 通过 | **已完全解决**；待浏览器人工核对页面卡片渲染 |
| **ISS-002** | P0 | 业务员首页顶部订单统计卡片未过滤软删与审核状态 | `application/admin/controller/Index.php` | `Index::main()` | `$orderCount`、`$myOrderCount`、`$clientCount_cj` 缺 `check_status=2` / `is_deleted=0` 或按 `create_time` | 全部有效成交订单卡片加 `check_status=2` 与 `is_deleted=0`，月度指标用 `order_time`；保留 `$clientCount_cj` 原有订单笔数口径（已在本文注记卡片文案与计数含义） | 独立 SQL + `F-04/06` | 通过 | **已完全解决**；注：`$clientCount_cj` 沿用既有订单笔数口径未改去重客户数 |
| **ISS-003** | P0 | 运营管理成交订单统计缺少有效审核与软删过滤 | `application/admin/service/PersonOrderService.php` | `PersonOrderService::search()` | 未限定 `o.check_status=2` 和 `o.is_deleted=0`，将草稿/待审核/审核失败/已回收订单混入运营成交统计 | 在基础查询强制追加 `o.check_status = 2` 与 `o.is_deleted = 0`，列表与顶部总金额/总利润/成单数/成单率/利润率完全一致；严格保留 `OperatorInquiryScopeService` 权限与刘彪 317 整 C 端权限 | 独立 SQL + 事务软删恢复 `A-06~10`、`B-06/07` | 通过 | **已完全解决**；无已知剩余风险 |
| **ISS-004** | P0 | 产品分析三重统计失真（缺软删/审核过滤、绑定活跃运营白名单导致全局/产品总监归零、LEFT JOIN 后加 `is_deleted=0` 变 INNER JOIN） | `application/admin/controller/Products.php` | `main()`, `getOrderProdData()`, `productCategoryCount()`, `productCountryCount()`, 新增 `applyProductAnalysisOrderScope()` 等 | 1) 订单侧无 `check_status=2` 与 `is_deleted=0`；2) 超管/产品总监（`group_id=13`，如叶诗龙 392）强绑当前活跃运营端口导致结果归零；3) `LEFT JOIN` 后加 `p.is_deleted=0`/`c.is_deleted=0` 丢弃历史软删产品/分类订单 | 1) 强制 `o.check_status=2`、`o.is_deleted=0`；2) 超管与产品总监解耦活跃运营白名单，普通运营保留 `OperatorInquiryScopeService`（含刘彪 317 整 C 端）；3) 移除 `LEFT JOIN` 后的维表 `is_deleted=0` 条件，保留历史软删产品/分类统计 | 独立 SQL + 事务软删 + 多角色验证 `J-01~05`, `B-08`, `K-04` | 通过 | **已完全解决**；待浏览器同步核验“产品分析”与产品总监控制面板两个入口 |
| **ISS-005** | P0 | 订单顶部询盘统计错误叠加 `oper_user IN (业务员集合)` 导致按团队/组织筛选询盘归零 | `application/admin/controller/Order.php` | `Order::clientSearch()` | 按业务团队/组织筛选时，同时限制 `pr_user IN (...)` 与 `oper_user IN (...)`，而 `oper_user` 为运营人员并非业务员，导致团队顶部询盘为 0 | 仅移除该处错误的 `oper_user IN (...)` 过滤，完整保留 `pr_user` 团队/组织/个人权限与 `status=1` 口径 | 独立 SQL + `A-11`（团队“自己的团队11”询盘 60 条不再归零） | 通过 | **已完全解决**；无已知剩余风险 |
| **ISS-006** | P0 | 询盘来源筛选仍使用已废弃 `crm_leads.kh_status LIKE` 旧字段 | `Order.php`, `PersonOrderService.php`, `CheckOrderService.php`, `CrmInquiry.php` | `buildLeadsSourceWhereCondition()`, `clientSearch()`, `personClientSearch()`, `draftClientSearch()`, `pendingClientSearch()`, `failedClientSearch()`, `PersonOrderService::search()`, `CheckOrderService::search()`, `CrmInquiry::findIdsByName()` | 订单侧用 `source`、询盘侧仍用废弃 `kh_status LIKE`，导致按来源筛选时顶部询盘数量和成单率严重失真 | 新增 `CrmInquiry::findIdsByName()`（含停用来源 `status IN (0,1)`），询盘侧统一映射为 `inquiry_id IN (...)`；无匹配来源时强制 `id = 0`（不放开全量），全链路参数绑定 | 独立 SQL + `A-12~16`, `C-07/08` | 通过 | **已完全解决**；历史快照中未登记于 `crm_inquiry` 的极个别旧名不会放开全量，且保留订单侧 `o.source` 原样查询 |
| **ISS-007** | P1 | 控制面板运营询盘统计绑定当前活跃运营白名单，遗漏历史解绑/停用/空端口数据 | `application/admin/controller/Operator.php` | `getPanelData()`, `getProdAll()`, `getCrossData()`, 新增 `getGlobalOperLeadsBaseQuery()` 等 | 超管/全局视角通过当前活跃运营人员 `oper_user`/`port_id` 白名单过滤询盘，导致已解绑、已停用、空端口的历史询盘在控制面板汇总、Top10、查看全部及交叉表全部消失；另发现 `getCrossData()` 中 `['inquiry_id', '<>', null]` 存在 ThinkPHP SQL 语法缺陷 | 解耦全局统计与当前活跃运营绑定关系，普通运营仍走 `OperatorInquiryScopeService`；汇总与交叉表对无当前归属/停用/空端口的记录归入 `历史已停用／未分配端口`；修复 `getCrossData()` 的 `whereNotNull('inquiry_id')` | 独立 SQL + `D-08~11` | 通过 | **已完全解决**；待浏览器核验控制面板展开与表格导出 |
| **ISS-008** | P1 | 两个统计入口的运营询盘汇总三连屏第 2/3 屏及 Excel 导出遗漏已停用/未分配端口历史数据 | `DataStatistics.php`, `Operator.php` | `getOperationInquiryStaffData()`, `getOperationInquiryPortData()`, `collectOperationInquiryExportData()`, 新增 `applyRegularOperatorInquiryScope()` | 第 2 屏仅遍历当前绑定运营人员，未绑定/已停用/空端口询盘无法在第 2 屏出现、无法下钻第 3 屏，Excel Sheet2/3/4 同步丢失 | 两入口同步新增虚拟分组 `历史已停用／未分配端口`，第 2 屏汇总呈现，点击可下钻第 3 屏查看原端口（带 `（已停用）` 或 `未指定端口` 标识），Excel Sheet1~4 同步补齐；后端强制权限校验防普通运营越权 | 两入口对比 + 导出数据核验 + 多角色越权测试 `D-01~07`, `K-02/03/05/06` | 通过 | **已完全解决**；待浏览器点击核验三连屏下钻交互 |
| **ISS-009** | P1 | 两个统计入口询盘状态口径不一致（`DataStatistics` 缺 `status=1`，混入公海） | `application/admin/controller/DataStatistics.php` | `buildInquirySummaryClientBaseQuery()` | `DataStatistics` 缺少 `l.status = 1`，把公海（`status=2`）及线索（`status=0`）计入业务/运营/产品询盘汇总，与 `Operator` 口径不一致 | `DataStatistics::buildInquirySummaryClientBaseQuery()` 补齐 `l.status = 1`，并逐一核验两入口所有独立询盘聚合查询均统一 `status = 1` 且保留原返单规则 | 独立 SQL + 两入口对拍 `E-01~05` | 通过 | **已完全解决**；无已知剩余风险 |
| **ISS-010** | P1 | 无回调 `array_filter($keyword)` 错误丢弃 `'0'` 和 `0` 筛选值 | `Order.php`, `PersonOrderService.php`, `CheckOrderService.php` | `filterOrderSearchKeyword()`, 6 个订单查询方法 + 2 个 Service `search()` | 传入 `customer_type_flag='0'`、`min_money='0'`、`max_money='0'` 等合法 0 值时被 PHP `array_filter()` 误删，导致条件失效退回全量 | 统一改用精确空值过滤（仅排除 `''` 与 `null`，数组递归过滤，完整保留 `'0'`/`0`） | 独立 SQL + `I-01~04` | 通过 | **已完全解决**；`OrderExportService::normalizeKeyword()` 原已正确保持未动 |
| **ISS-011** | P1 | 历史查询来源与运营端口下拉不完整（仍用废弃 `crm_client_status` 或仅显示启用项） | `CrmInquiry.php`, `CrmInquiryPort.php`, `Order.php`, `Operator.php`, `CheckOrderService.php` + 9 个视图模板 | `listAllForFilter()`, `getHistorySourceFilterOptions()`, 订单 7 子菜单 + 运营成交订单 + 检查订单 | 下拉来源仍查废弃 `crm_client_status` 或只查 `status=0`，导致历史已停用来源/端口无法被选中筛选 | 模型新增 `listAllForFilter()`（启用在前、停用在后、停用加 `（已停用）`、提交原值）；不改 `listEnabledNames()` 保障新建禁选；全部 9 个历史查询页面下拉适配 `{value, label}` | `C-01~08`, `L-04` | 通过 | **已完全解决**；待浏览器核验 9 页面下拉展示与回显 |
| **ISS-012** | P1 | 团队业绩 Excel 导出 Sheet2/Sheet3 未按 `BusinessPerformanceSplitService` 分摊协同人利润，与三连屏不一致 | `application/admin/controller/DataStatistics.php`（及 `Operator.php` 遗留同构导出） | `collectTeamPerformanceExportData()` | 三连屏已用 `BusinessPerformanceSplitService` 分摊利润，但 Excel 导出 Sheet2/Sheet3 直接按 `pr_user` 整单归属，导致协同人业绩丢失、页导不一致 | 重构 Sheet2 与 Sheet3 统一复用 `BusinessPerformanceSplitService::splitOrderProfit()`，严格保留 Sheet1/Sheet2/Sheet3 利润守恒、原有列结构与 `PhonePrivacyService` 脱敏 | 98 笔真实协同人订单对拍 `H-01~05` | 通过 | **已完全解决**；注：页面第二屏会补齐团队 0 业绩成员行，Excel Sheet2 输出有分摊业绩成员行，全部有业绩成员逐一误差 `0.00` 且总利润守恒 |
| **ISS-013** | P1 | 业务人员业绩表页脚合计与可见明细不一致（包含被隐藏考核名单的业绩） | `application/admin/controller/DataStatistics.php`（及 `Operator.php`） | `getPerformanceData()`, `collectBusinessPerformanceExportData()` | 明细行排除了 `getPerformanceExcludeUsernames()` 员工，但页脚汇总与 `raw_rows` 未排除，导致页脚大于可见明细之和 | 先执行考核排除名单过滤，再基于全部符合条件的可见行汇总 `total_profit`、`total_money`、`total_order_count`、`total_inquiry_count` 并重算比例；Excel 导出同步一致 | 独立对拍 `G-01~09` | 通过 | **已完全解决**；未改动排除名单成员，未扩散至其他看板 |
| **ISS-014** | P2 | 订单软删除后 `crm_leads.issuccess` 未自动回改 | 无（`OrderRecycleService.php` 未修改） | — | — | **按用户确认规则 Q6：明确保持现状，无需代码修改**，不自动修改客户成交身份、公海流转资格与客户等级 | `B-12` 验证未自动改动 | 通过 | **已确认业务规则，无需修改** |
| **ISS-015** | P2 | 订单列表、导出订单等页面点击「重置」后表单清空但列表与顶部统计未刷新，且 Layui 嵌套 `keyword` 残留旧值 | `order/index.html`, `exportindex.html`, `personindex.html`, `collabindex.html`, `pendingindex.html`, `failedindex.html`, `draftindex.html`（共 7 个订单模板） | `resetForm()` 及 `exportindex.html` 查询参数提交逻辑 | 点击重置仅重置 DOM 控件，未触发重载表格与顶部汇总；`exportindex.html` 跳过空值键导致 Layui 2.x `table.reload` 深合并残留旧 `where.keyword.*` | 统一完善 `resetForm()`：重置表单、恢复各页面自身默认时间范围、执行 `form.render('select')`、触发查询按钮回到第 1 页并同步刷新顶部统计；`exportindex.html` 提交保留空字符串键以覆盖旧嵌套 `keyword` | 模板代码核查 + `git diff` 审查 | 代码就绪 | **代码已完成，待本地浏览器人工点击验收** |
| **ISS-016** | P2 | 已停用来源/端口缺少 `（已停用）` 标注；有端口配置的渠道空端口历史询盘在 `getTotalInquiryStats()` 丢失及多端口重复计数风险 | `DataStatistics.php`, `Operator.php`, `CrmInquiry.php`, `CrmInquiryPort.php` | `getTotalInquiryStats()`, 业务/运营询盘统计及导出方法 | 1) 已停用来源与端口未统一加 `（已停用）` 标识；2) 某渠道配置端口后，该渠道 `port_id` 为空的询盘在 `getTotalInquiryStats()` 未计入端口明细；3) 逗号分隔多端口存在重复计数风险 | 1) 历史统计展示与导出统一调用 `getDisplayNameMapByIds()` 标注 `（已停用）`；2) `getTotalInquiryStats()` 对单条询盘多端口去重并新增 `未指定端口` 兜底项，使明细总数与渠道有效询盘总数一致 | 独立 SQL + `D-01`, `D-12` | 通过 | **已完全解决**；若一条询盘关联多个端口，端口明细按多归属拆项并在汇总侧按询盘主键去重，避免渠道总询盘量放大 |
| **ISS-017** | P2 | `Products.php` 依赖主表 `product_name` 文本 JOIN，存在多明细遗漏与同名不同供应商重复放大风险 | `application/admin/controller/Products.php` | `getOrderProdData()`, `productCategoryCount()`, `productCountryCount()` | 旧查询用 `o.product_name` 关联 `crm_products.product_name`，导致多产品订单只算主表文本、同名不同供应商产品被笛卡尔放大 | 与 ISS-004 联合改造：优先按 `crm_order_item` 明细主键 `oi.product_id = p.id` 关联，按 `SUM(qty)` 计实际销量；`NOT EXISTS` 兼容无明细历史订单；不重复累加主表金额/利润 | 独立 SQL + `J-01~04`（含多明细订单 `117/143/242` 与 33 条软删产品明细） | 通过 | **已完全解决**；详见第六章粒度与历史兜底说明 |
| **ISS-018** | P2 | `Operator.php` 遗留公开统计方法一致性核验 + `crm_leads(status, inquiry_id, at_time)` 可选索引 | `application/admin/controller/Operator.php` | `getPerformanceData()`, `collectTeamPerformanceExportData()` 等遗留方法 | 存在历史公开路由方法（路由仍可访问），其页脚合计与团队导出协同人分摊存在与 `DataStatistics` 相同的历史缺陷 | **第一部分**：经调用链核验后**保留全部原路由未删除**，对 `Operator::getPerformanceData()`（可见明细页脚）与 `collectTeamPerformanceExportData()`（协同人利润分摊）做了最小一致性修复（`G-09` 已验证）；**第二部分**：可选索引 `crm_leads(status, inquiry_id, at_time)` **明确未执行任何 DDL/ALTER TABLE** | `G-09` 自动化验证 + 全局 Grep 路由核查 | 部分已修复，索引未执行 | **遗留路由已保留并做最小修复；因外部直接 URL 调用无法 100% 穷举，登记为保留兼容风险；可选索引按要求未执行** |

---

## 第四章：两个统计入口及 36 个分屏检查位置改造登记

> 说明：两个入口（**入口一：控制面板 → 豫工数据统计**；**入口二：数据统计 → 数据统计管理**）各有 6 个按钮 × 3 屏 = **36 个登记位置**，其中两入口的「查看业务人员业绩表」均为单屏，故 **32 个为实际展示位置、4 个为已核实的不适用位置（N/A）**。

### 4.1 入口与后端接口映射关系

| 按钮 | 入口一（控制面板 → 豫工数据统计）后端接口 | 入口二（数据统计 → 数据统计管理）后端接口 | 共享/独立情况 |
|---|---|---|---|
| 1. 查看业务人员业绩表 | `DataStatistics::getPerformanceData` / `exportBusinessPerformance` | `DataStatistics::getPerformanceData` / `exportBusinessPerformance` | 两入口共享 `DataStatistics`（`Operator` 遗留接口亦同步最小修复） |
| 2. 查看团队业绩表 | `DataStatistics::getTeamPerformanceData` / `getTeamMemberPerformanceData` / `getMemberPerformanceDetail` / `exportTeamPerformanceSummary` | 同左 | 两入口共享 `DataStatistics` |
| 3. 查看业务询盘汇总表 | `Operator::getBusinessInquirySummaryData` / `getBusinessInquiryStaffData` / `getBusinessInquiryChannelData` / `exportBusinessInquirySummary` | `DataStatistics::getBusinessInquirySummaryData` / `getBusinessInquiryStaffData` / `getBusinessInquiryChannelData` / `exportBusinessInquirySummary` | **双独立实现，均已同步修复与对拍** |
| 4. 查看运营询盘汇总表 | `Operator::getOperationInquirySummaryData` / `getOperationInquiryStaffData` / `getOperationInquiryPortData` / `exportOperationInquirySummary` | `DataStatistics::getOperationInquirySummaryData` / `getOperationInquiryStaffData` / `getOperationInquiryPortData` / `exportOperationInquirySummary` | **双独立实现，均已同步修复与对拍** |
| 5. 查看订单产品汇总表 | `DataStatistics::getOrderProductSummaryData` / `getOrderProductTeamData` / `getOrderProductMemberData` / `exportOrderProductSummary` | 同左 | 两入口共享 `DataStatistics`（第一阶段已确认口径正确） |
| 6. 查看询盘产品汇总表 | `Operator::getInquiryProductSummaryData` / `getInquiryProductTeamData` / `getInquiryProductMemberData` / `exportInquiryProductSummary` | `DataStatistics::getInquiryProductSummaryData` / `getInquiryProductTeamData` / `getInquiryProductMemberData` / `exportInquiryProductSummary` | **双独立实现，已统一 `status=1` 并对拍** |

### 4.2 36 个分屏登记位置逐项状态表

| 序号 | 入口 | 报表按钮 | 分屏 | 改造状态 | 验证状态 | 说明 |
|---|---|---|---|---|---|---|
| 1 | 入口一 | 1. 业务人员业绩表 | 第1屏 | 已修改（ISS-013, Q3） | 后端自动化已验 + 待人工浏览器验 | 页脚与可见明细严格一致（19,921,309.00 / 24,490,000.00） |
| 2 | 入口一 | 1. 业务人员业绩表 | 第2屏 | 不适用（N/A） | — | 单屏报表 |
| 3 | 入口一 | 1. 业务人员业绩表 | 第3屏 | 不适用（N/A） | — | 单屏报表 |
| 4 | 入口一 | 2. 团队业绩表 | 第1屏 | 原有正确保持不变（关联导出已修） | 后端自动化已验 + 待人工浏览器验 | 团队分摊总利润与 Excel Sheet1 误差 0.00 |
| 5 | 入口一 | 2. 团队业绩表 | 第2屏 | 原有正确保持不变 | 后端自动化已验 + 待人工浏览器验 | 齐心聚力 5 名有业绩成员利润与 Sheet2 逐一相等 |
| 6 | 入口一 | 2. 团队业绩表 | 第3屏 | 原有正确保持不变（Excel Sheet3 已对齐） | 后端自动化已验 + 待人工浏览器验 | 成员成交订单分摊明细与 Sheet3 总利润一致 |
| 7 | 入口一 | 3. 业务询盘汇总表 | 第1屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 统一 `status=1` + 排返单，全量 94 条 |
| 8 | 入口一 | 3. 业务询盘汇总表 | 第2屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 团队下钻业务员询盘口径一致 |
| 9 | 入口一 | 3. 业务询盘汇总表 | 第3屏 | 已修改（ISS-016, Q4） | 后端自动化已验 + 待人工浏览器验 | 历史停用来源保留并加 `（已停用）` 标注 |
| 10 | 入口一 | 4. 运营询盘汇总表 | 第1屏 | 已修改（ISS-008/009/016, Q1/Q4） | 后端自动化已验 + 待人工浏览器验 | 统一 `status=1`（104 条），保留 `测试询盘来源（已停用）` |
| 11 | 入口一 | 4. 运营询盘汇总表 | 第2屏 | 已修改（ISS-008, Q8） | 后端自动化已验 + 待人工浏览器验 | 新增 `历史已停用／未分配端口` 虚拟分组 + 权限校验 |
| 12 | 入口一 | 4. 运营询盘汇总表 | 第3屏 | 已修改（ISS-008/016, Q8） | 后端自动化已验 + 待人工浏览器验 | 支持下钻虚拟分组，展示 `测试运营端口（已停用）` 与 `未指定端口` |
| 13 | 入口一 | 5. 订单产品汇总表 | 第1屏 | 原有正确保持不变 | 回归核查通过 + 待人工浏览器验 | 已限定 `check_status=2 & is_deleted=0` |
| 14 | 入口一 | 5. 订单产品汇总表 | 第2屏 | 原有正确保持不变 | 回归核查通过 + 待人工浏览器验 | 团队产品明细口径不变 |
| 15 | 入口一 | 5. 订单产品汇总表 | 第3屏 | 原有正确保持不变 | 回归核查通过 + 待人工浏览器验 | 业务员产品明细口径不变 |
| 16 | 入口一 | 6. 询盘产品汇总表 | 第1屏 | 已核验一致（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 与入口二总询盘数 94 条一致 |
| 17 | 入口一 | 6. 询盘产品汇总表 | 第2屏 | 已核验一致（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 团队下钻口径统一 |
| 18 | 入口一 | 6. 询盘产品汇总表 | 第3屏 | 已核验一致（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 业务员下钻口径统一 |
| 19 | 入口二 | 1. 业务人员业绩表 | 第1屏 | 已修改（ISS-013, Q3） | 后端自动化已验 + 待人工浏览器验 | 共享 `DataStatistics::getPerformanceData` |
| 20 | 入口二 | 1. 业务人员业绩表 | 第2屏 | 不适用（N/A） | — | 单屏报表 |
| 21 | 入口二 | 1. 业务人员业绩表 | 第3屏 | 不适用（N/A） | — | 单屏报表 |
| 22 | 入口二 | 2. 团队业绩表 | 第1屏 | 原有正确保持不变（导出已修） | 后端自动化已验 + 待人工浏览器验 | 共享 `DataStatistics` |
| 23 | 入口二 | 2. 团队业绩表 | 第2屏 | 原有正确保持不变 | 后端自动化已验 + 待人工浏览器验 | 共享 `DataStatistics` |
| 24 | 入口二 | 2. 团队业绩表 | 第3屏 | 原有正确保持不变（导出已修） | 后端自动化已验 + 待人工浏览器验 | 共享 `DataStatistics` |
| 25 | 入口二 | 3. 业务询盘汇总表 | 第1屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | `DataStatistics` 补齐 `status=1`，与入口一完全一致（94 条） |
| 26 | 入口二 | 3. 业务询盘汇总表 | 第2屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 与入口一口径一致 |
| 27 | 入口二 | 3. 业务询盘汇总表 | 第3屏 | 已修改（ISS-016, Q4） | 后端自动化已验 + 待人工浏览器验 | 已停用来源带 `（已停用）` 标注 |
| 28 | 入口二 | 4. 运营询盘汇总表 | 第1屏 | 已修改（ISS-008/009/016, Q1/Q4） | 后端自动化已验 + 待人工浏览器验 | 与入口一完全一致（104 条） |
| 29 | 入口二 | 4. 运营询盘汇总表 | 第2屏 | 已修改（ISS-008, Q8） | 后端自动化已验 + 待人工浏览器验 | 新增 `历史已停用／未分配端口` 虚拟分组 + 权限校验 |
| 30 | 入口二 | 4. 运营询盘汇总表 | 第3屏 | 已修改（ISS-008/016, Q8） | 后端自动化已验 + 待人工浏览器验 | 下钻返回 `测试运营端口（已停用）` / `未指定端口` |
| 31 | 入口二 | 5. 订单产品汇总表 | 第1屏 | 原有正确保持不变 | 回归核查通过 + 待人工浏览器验 | 共享 `DataStatistics` |
| 32 | 入口二 | 5. 订单产品汇总表 | 第2屏 | 原有正确保持不变 | 回归核查通过 + 待人工浏览器验 | 共享 `DataStatistics` |
| 33 | 入口二 | 5. 订单产品汇总表 | 第3屏 | 原有正确保持不变 | 回归核查通过 + 待人工浏览器验 | 共享 `DataStatistics` |
| 34 | 入口二 | 6. 询盘产品汇总表 | 第1屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | `DataStatistics` 补齐 `status=1`，与入口一完全一致（94 条） |
| 35 | 入口二 | 6. 询盘产品汇总表 | 第2屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 与入口一口径一致 |
| 36 | 入口二 | 6. 询盘产品汇总表 | 第3屏 | 已修改（ISS-009, Q1） | 后端自动化已验 + 待人工浏览器验 | 与入口一口径一致 |

---

## 第五章：业绩订单全部 8 个子菜单回归情况

| 子菜单 | 控制器/模板 | 审核与软删口径 | 本次修复项 | 顶部 6 项汇总口径核验 | 回归结论 |
|---|---|---|---|---|---|
| 1. 订单列表 | `Order::index` / `clientSearch` / `order/index.html` | `check_status=2`, `is_deleted=0` | ISS-005（删错 `oper_user`）、ISS-006（`inquiry_id` 映射）、ISS-010（保留 0 值）、ISS-011（历史停用来源下拉）、ISS-015（重置刷新） | 金额 `88,083,000.00`、利润 `50,066,806.00`、有效单数 `153`、询盘 `104`（含团队/来源精准过滤）、成单率与利润率一致 | 自动化全通过；待浏览器验重置 |
| 2. 我的订单 | `Order::personindex` / `personClientSearch` / `order/personindex.html` | `check_status=2`, `is_deleted=0` + 本人范围 | ISS-006、ISS-010、ISS-011、ISS-015 | 列表与本人顶部 6 项汇总范围完全一致 | 自动化通过；待浏览器验 |
| 3. 协同人订单 | `Order::collabIndex` / `collabSearch` / `order/collabindex.html` | `check_status=2`, `is_deleted=0` + 协同人范围 | ISS-010、ISS-011、ISS-015 | 保留原有协同人列表与汇总规则 | 语法与模板核查通过；待浏览器验 |
| 4. 导出订单 | `Order::exportindex` / 复用 `clientSearch` + `OrderExportService` / `order/exportindex.html` | `check_status=2`, `is_deleted=0` | ISS-005、ISS-006、ISS-010、ISS-011、ISS-015（含清除 Layui 嵌套 `keyword` 残留） | 页面列表、顶部 6 项与 `OrderExportService` 导出范围严格一致；保留异步/流式导出 | 自动化通过（含 `L-03`）；待浏览器验 |
| 5. 待审核订单 | `Order::pendingindex` / `pendingClientSearch` / `order/pendingindex.html` | **保持** `check_status=1`, `is_deleted=0` | ISS-006、ISS-010、ISS-011、ISS-015 | 保持待审核参考统计（本地 11 笔），不计入有效业绩 | `A-17` 通过；待浏览器验 |
| 6. 审核失败订单 | `Order::failedindex` / `failedClientSearch` / `order/failedindex.html` | **保持** `check_status=3`, `is_deleted=0` | ISS-006、ISS-010、ISS-011、ISS-015 | 保持审核失败参考统计（本地 18 笔），不计入有效业绩 | `A-18` 通过；待浏览器验 |
| 7. 订单草稿 | `Order::draftindex` / `draftClientSearch` / `order/draftindex.html` | **保持** 本人 `check_status=0`, `is_deleted=0` | ISS-006、ISS-010、ISS-011、ISS-015 | 保持本人草稿统计（`admin` 0 笔），保留防重复与草稿保护 | `A-19` + 52 项草稿测试通过 |
| 8. 订单回收 | `Order::recycleIndex` / `OrderRecycleService` | **保持** `is_deleted=1` 专用查询 | **未改动**（完整保留详情、恢复、永久删除、发货保护、脱敏与操作列布局） | 不新增回收业绩合计 | `L-01` + 158 项回收测试全通过 |

---

## 第六章：产品分析及明细统计专项说明（Q7 / ISS-004 / ISS-017）

1. **有效订单基础条件**：`Products.php` 中 `getOrderProdData()`、`productCategoryCount()`、`productCountryCount()` 的订单侧全部强制 `o.check_status = 2` 与 `o.is_deleted = 0`，彻底排除草稿、待审核、审核失败及已软删除订单。
2. **订单明细优先策略**：
   - 主查询以 `crm_client_order o INNER JOIN crm_order_item oi ON o.id = oi.order_id` 为主数据源；
   - 通过主键 `LEFT JOIN crm_products p ON oi.product_id = p.id` 与 `LEFT JOIN crm_product_category c ON p.category_id = c.id`（**不再添加 `p.is_deleted = 0` 或 `c.is_deleted = 0`**），彻底消除同名不同供应商产品 JOIN 导致的笛卡尔重复放大，同时确保已软删除产品（本地 33 条有效明细）及已软删除分类（本地 23 条有效明细）的历史业绩不丢失；
   - 产品名称优先取明细快照 `oi.product_name`，为空再回退 `p.product_name`，最后兜底 `'未识别历史产品'`；分类名称优先取 `c.category_name`，缺失兜底 `'未识别历史分类'`。
3. **无明细历史订单兼容策略**：
   - 通过独立补充查询 `WHERE NOT EXISTS (SELECT 1 FROM crm_order_item oi2 WHERE oi2.order_id = o.id)` 仅纳入**完全没有明细行**的历史有效订单，按 `o.product_name` 兜底（为空归入 `'未识别历史产品'`，分类归入 `'未识别历史分类'`），避免静默丢弃历史订单，也绝不重复统计已有明细的订单。
4. **统计粒度与防重**：
   - 产品明细维度销量严格按 `SUM(CASE WHEN oi.qty IS NOT NULL AND oi.qty > 0 THEN oi.qty ELSE 1 END)` 计算（本地实测 153 笔有效订单含 159 条明细、`SUM(qty)=159`，`getOrderProdData`、`productCategoryCount` 与 `productCountryCount` 均精确等于 `159`）；
   - 孤儿 `crm_order_item`（对应订单已删除或非审核通过）通过 `INNER JOIN crm_client_order o` 自动排除；
   - 不在 `Products.php` 重复累加订单主表 `money`/`profit`；订单利润分摊继续复用未改动的 `OrderProductProfitAllocationService` / `SupplyChainService`。
5. **权限双入口覆盖**：
   - 超级管理员（`admin_id=1`）与产品总监（`group_id=13`，如叶诗龙 `admin_id=392`）在「运营管理 → 产品分析」及「产品总监控制面板（同入口 `Products::main`）」均可正常查看全公司统计（`J-05` 实测 `159`，不再归零）；
   - 普通运营人员严格沿用 `OperatorInquiryScopeService`（`K-04` 实测刘彪 `317` 仅见整 C 端有效销量 `6`）。
6. **历史字段限制说明**：对于无 `crm_order_item` 且主表 `o.product_name` 为空或含“等”字泛称的极早期历史订单，系统按 `'未识别历史产品'` / `'未识别历史分类'` 兜底，未凭空重建明细或伪造供应商归属。

---

## 第七章：历史来源及运营端口统计专项说明（Q4 / Q8 / ISS-007 / 008 / 011 / 016）

1. **已停用标签与历史下拉（Q4）**：
   - `CrmInquiry::listEnabledNames()`、`CrmInquiryPort::listEnabledNames()` 保持原语义，**新建客户、新建订单、基础配置维护仍禁选停用项**（`C-01`、`C-05` 已验证）；
   - 新增 `listAllForFilter()`：按 `status ASC, id ASC` 排序（启用在前、停用在后），停用项展示名称附加 `（已停用）`（如 `测试询盘来源（已停用）`、`测试运营端口（已停用）`），但提交值 `value` 仍为原始名称，不污染 SQL 匹配；
   - 业务/运营询盘统计及 Excel 导出通过 `getDisplayNameMapByIds()` 统一标注历史已停用来源与端口。
2. **历史已停用／未分配端口虚拟分组（Q8）**：
   - 在 `DataStatistics.php` 与 `Operator.php` 定义统一常量 `VIRTUAL_UNASSIGNED_OPERATOR_GROUP = '历史已停用／未分配端口'`（与真实 `admin_id` / 真实员工姓名互斥）；
   - 当某渠道下的历史询盘关联的端口已停用、未绑定任何在职运营人员、端口关联缺失或 `port_id` 为空时，不再被丢弃，也不强行归入他人，而是归入第二屏 `历史已停用／未分配端口` 行；
   - 点击该虚拟分组下钻第三屏，可继续查看具体历史端口（如 `测试运营端口（已停用）`）及 `未指定端口` 兜底项；Excel 导出 Sheet2/Sheet3/Sheet4 完整同步。
3. **空端口兜底与多端口去重（ISS-016）**：
   - `Operator::getTotalInquiryStats()` 对单条询盘逗号分隔的多端口先做 `array_unique` 去重；对配置了运营端口的渠道中 `port_id` 为空或孤儿端口的历史询盘，新增 `'未指定端口'` 兜底，实测本地 `102` 条渠道有效询盘无遗漏（`D-12`）。
   - 渠道第一屏总询盘量按 `crm_leads.id` 主键去重统计（`104` 条），不因一条询盘关联多端口导致渠道总询盘量被放大。
4. **权限隔离保护**：
   - 两入口在运营询盘第 1/2/3 屏与导出后端均调用 `applyRegularOperatorInquiryScope()`，强制叠加 `OperatorInquiryScopeService` 数据范围；
   - 自动化验证 `K-02/03/05/06` 证实：刘彪（317）仅可见整 C 端（`inquiry_id=12`），请求未授权渠道 `id=24` 虚拟分组返回 `0`；普通运营丁振明（312）请求 `id=24` 虚拟分组或本渠道未分配虚拟分组均返回 `0`，无法借虚拟分组越权查看他人或公司全量数据。

---

## 第八章：实际 SQL 对照验证结果

> 注：下表所有数值均来自本地真实数据库 `crmneimao`（非模拟伪造数据）；涉及软删除/恢复与跨月验证的场景在单连接数据库事务内执行并强制 `ROLLBACK`，已明确标注「事务隔离测试」。

| 核验指标 | 数据范围 | 修改前（第一阶段实测） | 修改后（本次实测） | 独立标准 SQL | 最终差异 | 验证类型 |
|---|---|---|---|---|---|---|
| 订单列表有效订单数 | 全量（2020~2030） | 153 | **153** | 153 | `0` | 真实只读实测 |
| 订单列表有效成交金额 | 全量 | 88,083,000.00 | **88,083,000.00** | 88,083,000.00 | `0.00` | 真实只读实测 |
| 订单列表有效利润 | 全量 | 50,066,806.00 | **50,066,806.00** | 50,066,806.00 | `0.00` | 真实只读实测 |
| 运营成交订单有效笔数（ISS-003） | 全量 | 200（含 47 笔无效/软删单） | **153** | 153 | `0` | 真实只读实测 |
| 运营成交订单金额（ISS-003） | 全量 | 含草稿/待审/失败/软删膨胀 | **88,083,000.00** | 88,083,000.00 | `0.00` | 真实只读实测 |
| 团队筛选顶部询盘数（ISS-005） | 团队「自己的团队11」 | 0（错误 `oper_user` 归零） | **60** | 60 | `0` | 真实只读实测 |
| 来源筛选顶部询盘数（ISS-006） | 来源「竞价」 | 0 或错配（旧 `kh_status`） | **63** | 63 | `0` | 真实只读实测 |
| 业务询盘汇总总数（ISS-009, Q1） | 全量（排返单） | `DataStatistics` 含公海不一致 | 两入口均为 **94** | 94 | `0` | 真实只读实测 |
| 运营询盘汇总第一屏（ISS-009, Q1） | 全量 | `DataStatistics` 含公海 | 两入口均为 **104** | 104 | `0` | 真实只读实测 |
| 询盘产品汇总总数（ISS-009, Q1） | 全量 | 两入口不一致 | 两入口均为 **94** | 94 | `0` | 真实只读实测 |
| 产品分析有效总销量（ISS-004/017） | 全量有效明细 | 严重失真 / 产品总监归零 | **159**（超管 & 叶诗龙均 159） | 159 | `0` | 真实只读实测 |
| 业务人员业绩表页脚利润（ISS-013） | 本年（可见明细） | 页脚含隐藏考核名单 > 明细和 | 页脚 **19,921,309.00** = 明细和 | 19,921,309.00 | `0.00` | 真实只读实测 |
| 团队业绩 Sheet1/2/3 总利润（ISS-012） | 本年（98 笔协同人单） | Sheet2/3 未分摊与页面偏差 | Sheet1/2/3 均为 **19,921,309.00** | 19,921,309.00 | `0.00` | 真实只读实测 |
| `customer_type_flag='0'` 筛选（ISS-010） | 全量新客户订单 | 返回 153（0 值被丢弃） | **19** | 19 | `0` | 真实只读实测 |
| `max_money='0'` 筛选（ISS-010） | 运营订单/检查订单 | 返回 153（0 值被丢弃） | **0** | 0 | `0` | 真实只读实测 |
| 订单 `#250` 软删与恢复（场景 B） | 软删 1,000,000 元订单 | 运营/产品分析未同步减少 | 订单 153→152→153，销量 159→158→159 | 152 / 87,083,000.00 | `0` | **事务隔离测试（已回滚）** |
| 跨月订单 `#249` 按 `order_time` 归属（场景 F） | `create_time=2026-11`, `order_time=2026-12` | 按 `create_time` 错计入 11 月 | 精准归属 12 月（2026-12） | 归属 2026-12 | `0` | **事务隔离测试（已回滚）** |

---

## 第九章：Excel 导出回归验证

| 导出入口 | 关联代码 | 回归验证内容 | 结果 |
|---|---|---|---|
| 业务人员业绩表导出 | `DataStatistics::collectBusinessPerformanceExportData()` | 隐藏考核名单生效；导出总利润 `19,921,309.00`、总金额 `24,490,000.00` 与页面页脚误差 `0.00`（`G-07/08`） | 通过 |
| 团队业绩汇总 3 Sheet 导出 | `DataStatistics::collectTeamPerformanceExportData()` | Sheet1/Sheet2/Sheet3 全部复用 `BusinessPerformanceSplitService::splitOrderProfit()`，三表总利润严格守恒 `19,921,309.00`，齐心聚力 5 名有业绩成员与页面第二屏逐一相等（`H-01~05`）；保留手机号与客户名脱敏 | 通过 |
| 运营询盘汇总 4 Sheet 导出（两入口） | `DataStatistics` & `Operator::collectOperationInquiryExportData()` | 两入口均保留已停用来源 `测试询盘来源（已停用）`、虚拟分组 `历史已停用／未分配端口`、端口 `测试运营端口（已停用）`，Sheet2/3/4 完整且两入口一致（`D-06/07`） | 通过 |
| 业务询盘汇总导出（两入口） | `DataStatistics` & `Operator::collectBusinessInquiryExportData()` | 统一 `status=1` + 排返单 + 停用来源加 `（已停用）` | 通过 |
| 订单正常流式 Excel 导出 | `OrderExportService::normalizeKeyword()` | 未破坏原有 `OrderExportService`，`0` 值标准化与软删排除保持正常（`L-03` + `order_recycle_phase2_test`） | 通过 |
| 我的询盘异步导出 | `OperatorInquiryExportService` + `export_operator_worker.php` | 代码零改动，原有队列协议与权限逻辑完全保留 | 未回归 |

---

## 第十章：权限及脱敏回归验证

| 角色/测试账号 | 验证场景 | 实测结果 |
|---|---|---|
| 超级管理员 `admin` (`admin_id=1`) | 全量有效统计、已停用来源与虚拟分组下钻、订单回收/强删、完整手机号 | 全通过（`A~L` 全量） |
| 财务 `郭海波` (`admin_id=393`) | 订单软删/恢复/审核失败物理删权限、禁止强删、禁止完整手机号查看、回收站列表/详情/附件脱敏 | 全通过（`order_recycle_phase2_test` Group 3/4/5/7 全部通过） |
| 整 C 端运营 `刘彪` (`admin_id=317`) | `OperatorInquiryScopeService` 整 C 端（`inquiry_id=12`）不变；运营询盘仅见 C 端，请求非授权来源 `id=24` 虚拟分组返回 `0`；产品分析仅见整 C 端销量 `6` | 全通过（`K-01~04`） |
| 产品总监 `叶诗龙` (`admin_id=392`) | 控制面板/产品分析全局销量 `159`（不再归零）；禁止删除审核通过/失败订单、禁止访问回收站 | 全通过（`J-05` + `order_recycle_phase2_test`） |
| 普通运营 `丁振明` (`admin_id=312`) | 请求 `id=24` 虚拟分组返回 `0`；请求本渠道未分配虚拟分组返回 `0`，无法越权查看他人/未分配端口 | 全通过（`K-05/06`） |
| 普通业务员 `宋秀丽` / `325` | 查看他人订单手机号与客户名数字正确脱敏；筛选历史已停用来源不越权看他人订单；禁止软删本人已审订单 | 全通过（`K-08~10` + `order_recycle_phase2_test`） |

---

## 第十一章：自动化测试及语法检查结果

### 11.1 PHP 语法检查（`php -l`）

共检查 **10 个 PHP 文件**（9 个修改生产文件 + 1 个新增测试文件），全部通过（**10/10 PASS，0 错误**）：

- `application/admin/model/CrmInquiry.php` — No syntax errors
- `application/admin/model/CrmInquiryPort.php` — No syntax errors
- `application/admin/controller/Index.php` — No syntax errors
- `application/admin/controller/Order.php` — No syntax errors
- `application/admin/controller/Products.php` — No syntax errors
- `application/admin/controller/Operator.php` — No syntax errors
- `application/admin/controller/DataStatistics.php` — No syntax errors
- `application/admin/service/PersonOrderService.php` — No syntax errors
- `application/admin/service/CheckOrderService.php` — No syntax errors
- `tests/stats_soft_delete_regression_test.php` — No syntax errors

### 11.2 自动化测试套件真实执行结果

| 测试脚本 | 执行命令 | 通过数 | 失败数 | 跳过数 | 数据隔离校验 |
|---|---|---|---|---|---|
| 本次新增专项回归测试 | `php tests/stats_soft_delete_regression_test.php` | **102** | **0** | **0** | DB 指纹 & Redis DBSize 100% 一致（PASS） |
| 原有订单草稿防重复测试 | `php tests/order_add_draft_patch_test.php` | **52** | **0** | **0** | Local DB completely unchanged（PASS） |
| 原有订单软删与回收测试 | `php tests/order_recycle_phase2_test.php` | **158** | **0** | **0** | Local DB completely unchanged（PASS） |
| Git 补丁格式检查 | `git diff --check` | **退出码 0** | **0** | — | 无尾随空白/冲突标记 |
| **合计** | — | **312 项断言通过** | **0** | **0** | **全部安全隔离** |

### 11.3 尚未执行的测试及原因

- **本地真实浏览器登录页面验收**：当前通过 CLI 后端直调 + 模板代码审查完成验收，尚未通过真实浏览器逐页登录点击操作（如下拉 UI 视觉、Layui 重置按钮交互、三连屏点击跳转、实际下载 `.xlsx` 文件在 Excel 客户端打开查看）。上述项目明确标注为**「待人工浏览器验收」**，详见第十五章验收清单。

---

## 第十二章：实际新增及修改文件清单

### 12.1 数量汇总

| 类别 | 数量 |
|---|---|
| 新增生产文件 | **0** |
| 修改生产文件 | **18**（9 个 PHP 文件 + 9 个 HTML 视图模板） |
| 新增测试文件 | **1**（`tests/stats_soft_delete_regression_test.php`） |
| 修改原有测试文件 | **0** |
| 新增实施报告文件 | **1**（`内贸CRM_全站统计准确性与软删除适配_第二阶段实施报告.md`） |

### 12.2 完整实际改动文件明细

| 序号 | 相对路径 | 对应 ISS | 修改主要方法与功能 | 是否在原 13 文件预计内 |
|---|---|---|---|---|
| 1 | `application/admin/model/CrmInquiry.php` | ISS-006, 011, 016 | 保留 `listEnabledNames()`；新增 `listAllForFilter()`、`findIdsByName()`、`getDisplayNameMapByIds()` | 是 |
| 2 | `application/admin/model/CrmInquiryPort.php` | ISS-011, 016 | 保留 `listEnabledNames()`；新增 `listAllForFilter()`、`getDisplayNameMapByIds()` | 是 |
| 3 | `application/admin/controller/Index.php` | ISS-001, 002 | `main()` 切换有效订单 `check_status=2 & is_deleted=0` 与 `order_time`；删除重复排行循环改批量聚合 | 是 |
| 4 | `application/admin/controller/Order.php` | ISS-005, 006, 010, 011 | 删除 `clientSearch()` 错误 `oper_user`；新增历史来源下拉、精准 0 值过滤、`inquiry_id` 映射并覆盖全部订单子菜单 | 是 |
| 5 | `application/admin/service/PersonOrderService.php` | ISS-003, 006, 010 | `search()` 强制 `check_status=2 & is_deleted=0`；修复 0 值过滤与 `inquiry_id` 来源映射 | 是 |
| 6 | `application/admin/service/CheckOrderService.php` | ISS-006, 010, 011 | `getPageAssignData()` 接入历史来源/端口下拉；`search()` 修复 0 值过滤与 `inquiry_id` 来源映射 | 是 |
| 7 | `application/admin/controller/Products.php` | ISS-004, 017 | 强制有效订单口径、超管/产品总监解耦活跃运营白名单、去除 `LEFT JOIN` 后 `is_deleted=0`、明细优先 + 历史兜底 | 是 |
| 8 | `application/admin/controller/DataStatistics.php` | ISS-008, 009, 012, 013, 016 | 补 `status=1`、可见明细页脚一致、团队导出复用协同人利润分摊、运营询盘虚拟分组 + 权限校验 + 停用标注 | 是 |
| 9 | `application/admin/controller/Operator.php` | ISS-007, 008, 011, 016, 018 | 运营成交订单下拉、控制面板/交叉表解耦与虚拟分组、两入口运营询盘三连屏与导出对齐、空端口兜底与遗留方法一致性修复 | 是 |
| 10 | `application/admin/view/order/index.html` | ISS-011, 015 | 适配 `{value, label}` 历史来源下拉；修复 `resetForm()` 重载列表与顶部汇总 | 是 |
| 11 | `application/admin/view/order/exportindex.html` | ISS-011, 015 | 适配历史来源下拉；修复 `resetForm()` 及查询提交保留空键清除 Layui 嵌套 `keyword` 残留 | 是 |
| 12 | `application/admin/view/operator/order.html` | ISS-011 | 适配历史来源与运营端口 `{value, label}` 下拉展示 | 是 |
| 13 | `application/admin/view/client/check_order.html` | ISS-011 | 适配历史来源与运营端口 `{value, label}` 下拉展示 | 是 |
| 14 | `application/admin/view/order/personindex.html` | ISS-011, 015 | 适配 `Order.php` 共享的 `{value, label}` 历史来源下拉并修复 `resetForm()` | **超出预计（+1）** |
| 15 | `application/admin/view/order/collabindex.html` | ISS-011, 015 | 同上（协同人订单模板） | **超出预计（+2）** |
| 16 | `application/admin/view/order/pendingindex.html` | ISS-011, 015 | 同上（待审核订单模板） | **超出预计（+3）** |
| 17 | `application/admin/view/order/failedindex.html` | ISS-011, 015 | 同上（审核失败订单模板） | **超出预计（+4）** |
| 18 | `application/admin/view/order/draftindex.html` | ISS-011, 015 | 同上（订单草稿模板） | **超出预计（+5）** |
| 19 | `tests/stats_soft_delete_regression_test.php` | 全部 ISS | 新增第二阶段专项自动化回归测试脚本（102 项断言 + DB/Redis 指纹校验） | 新增测试文件 |

### 12.3 超出预计 13 个生产文件（实际 18 个，+5 个模板）的原因说明

第一阶段仅预估修改 `order/index.html` 与 `order/exportindex.html`，但第二阶段实际修改 `Order.php` 时核实：`personindex`、`collabindex`、`pendingindex`、`failedindex`、`draftindex` 5 个业绩订单子菜单**全部共享 `Order.php` 分配的 `sourceList` 变量**，且同样存在点击重置后不触发列表刷新问题。若不同步修改这 5 个模板，其页面来源下拉框会因读取新结构 `['value' => ..., 'label' => ...]` 而出现 PHP 模板数组转字符串报错或显示 `Array`。因此本次以最小改动（每个模板仅 11 行 diff）同步完成适配，确保全部 8 个订单子菜单一致可用。

---

## 第十三章：数据安全及测试隔离结果

| 检查项 | 测试前 | 测试后 | 结论 |
|---|---|---|---|
| `crm_client_order` 行数 / 软删数 / 有效金额 / 有效利润 | `200` / `1` / `88,083,000.00` / `50,066,806.00` | `200` / `1` / `88,083,000.00` / `50,066,806.00` | **0 永久变化** |
| `crm_order_item` / `crm_leads` / `crm_inquiry` / `crm_inquiry_port` | `413` / `114` / `8` / `73` | `413` / `114` / `8` / `73` | **0 永久变化** |
| `crm_leads.issuccess` 总和 / 停用来源数 / 停用端口数 | `71` / `1` / `3` | `71` / `1` / `3` | **0 永久变化** |
| `admin` / `crm_products` / `crm_product_category` / `crm_shipping_apply` | `98` / `218` / `116` / `11` | `98` / `218` / `116` / `11` | **0 永久变化** |
| `crm_operation_log` / `crm_order_notifications` | `332` / `545` | `332` / `545` | **0 永久变化** |
| 数据库 DDL / 索引变更 | 未执行任何 `ALTER/CREATE/DROP/TRUNCATE` | 无结构变化 | **0 DDL 变更** |
| Redis DB 1 (`127.0.0.1:26739`) | DBSize = `40` | DBSize = `40`（未执行 `FLUSHALL`/`FLUSHDB`，未破坏导出队列/Session） | **0 业务键变化** |
| 文件系统副作用 | 无测试临时导出文件残留 | 仅新增 1 个测试脚本与本报告 | **无业务文件污染** |

---

## 第十四章：核心变更 SQL 性能核验结果（EXPLAIN）

> 注：本地样本量仅 100~400 行，MySQL 5.7 优化器在极小表上会倾向全表扫描，以下同时结合索引结构评估线上大数据量场景的潜在风险。本次**未执行**任何索引变更。

| 查询场景 | 变更对比 | 本地 `EXPLAIN` 实测 | 线上大数据量评估与建议 |
|---|---|---|---|
| `Index::main()` 月度订单批量聚合 | 原：按业务员循环执行 N+1 次 `create_time` 统计；新：单次 `WHERE is_deleted=0 AND check_status=2 AND order_time BETWEEN ... GROUP BY pr_user` | `type=range`，命中复合索引 **`idx_deleted_check_ordertime`**，`rows=2`，`filtered=100` | **性能显著提升**：彻底消除 N+1，线上可直接走复合索引范围扫描 |
| `Products::getOrderProdData()` 明细主查询 | 原：`LEFT JOIN crm_products ON product_name`（非唯一文本）；新：`o INNER JOIN oi ON oi.order_id=o.id LEFT JOIN p ON oi.product_id=p.id` | `oi` 命中 **`idx_order`**（`type=ref, rows=1`），`p` 命中 **`PRIMARY`**（`type=eq_ref, rows=1`）；带 `order_time` 条件时 `o` 可命中 `idx_deleted_check_ordertime` | 消除非唯一文本 JOIN 笛卡尔风险；无时间范围全量查询会扫描全部有效订单，属正常全量聚合预期 |
| `Order::clientSearch()` 来源筛选询盘映射 | 原：`kh_status LIKE '%xxx%'`（无法走索引）；新：`status=1 AND inquiry_id IN (...) AND at_time BETWEEN ...` | `possible_keys=idx_status_success_id, idx_auto_candidate_base`，小表走 `ALL (rows=121)` | 摆脱低效前导 `%` `LIKE`；线上若 `crm_leads` 超十万行且频繁按来源+时间查统计，**仍建议后续独立窗口评估新增 `crm_leads(status, inquiry_id, at_time)` 复合索引**（本次未执行） |
| `DataStatistics` 运营询盘第一屏聚合 | 新增 `l.status = 1` 条件与 `GROUP BY l.inquiry_id` | 小表走 `ALL (rows=121)` + `Using temporary; Using filesort` | 若线上后续添加 `(status, inquiry_id, at_time)` 可直接转覆盖索引扫描；本次不作为强制依赖 |

---

## 第十五章：本地浏览器人工验收清单

请启动本地 phpstudy Web 服务后，按以下清单逐项人工点验：

| 序号 | 菜单路径 | 登录账号 | 操作步骤与筛选条件 | 预期页面与 Excel 结果 |
|---|---|---|---|---|
| 1 | 首页控制面板（业务员视角） | `admin` / 业务员账号 | 打开控制面板，核对顶部有效订单卡片与本月业绩排行 | 金额/单数按 `order_time` 且排除草稿/待审/失败/已软删订单（`id=239` 不计入） |
| 2 | 业绩订单 → 订单列表 / 导出订单 | `admin` | 1) 打开来源下拉检查 `测试询盘来源（已停用）` 排在末尾；2) 选团队「自己的团队11」查询；3) 选 `测试询盘来源（已停用）` 查询；4) 选新老客户=`新客户(0)` 查询；5) 点击「重置」 | 1) 启用在前停用在后；2) 顶部询盘=60 不再为 0；3) 查出历史单 `#248` 与询盘 `#121`；4) 查出 19 笔新客户订单；5) 点重置后表单、表格与顶部汇总同步恢复默认，无残留筛选 |
| 3 | 业绩订单 → 我的订单/协同人/待审核/审核失败/草稿/回收 | `admin` + 财务 `郭海波` | 逐个打开来源下拉与点击「重置」；打开订单回收核对操作列、恢复、详情脱敏 | 7 个菜单来源下拉正常显示、重置正常刷新；待审核(11)/失败(18)/回收(1) 各自状态不变，回收站按钮布局与脱敏无变化 |
| 4 | 运营管理 → 成交订单 | `admin` + `刘彪` | 打开页面核对列表总数与顶部汇总；测试来源与端口下拉及 `max_money=0` | `admin` 下有效单数=153、金额=`88,083,000.00`；来源与端口下拉含停用项；`刘彪` 仅见整 C 端 |
| 5 | 客户管理 → 检查订单 | `admin` | 打开来源与运营端口下拉；筛选「竞价」或 `测试询盘来源（已停用）` | 下拉包含停用项且排在末尾；顶部询盘与列表范围精准一致 |
| 6 | 运营管理 → 产品分析 & 产品总监控制面板 | `admin` + `叶诗龙(392)` + `刘彪(317)` | 分别登录两个账号打开「产品分析」与产品总监首页控制面板 | `admin` 与 `叶诗龙` 均正常展示产品/分类/地区图表（总销量 159，含已软删产品历史销量，不再归零）；`刘彪` 仅见整 C 端 |
| 7 | 控制面板 → 豫工数据统计（全部 6 按钮） | `admin` | 逐一点击 6 个按钮，核对三连屏 1→2→3 屏下钻、返回及对应 Excel 导出 | 1) 业务人员业绩表页脚=可见明细和且与 Excel 一致；2) 团队业绩表 3 屏与 Excel Sheet1/2/3 分摊利润完全一致；3) 业务询盘(94)/询盘产品(94) 排除公海；4) 运营询盘(104) 含 `测试询盘来源（已停用）`，第 2 屏见 `历史已停用／未分配端口`，可点进第 3 屏见 `测试运营端口（已停用）`，Excel 4 Sheet 完整 |
| 8 | 数据统计 → 数据统计管理（全部 6 按钮） | `admin` + `刘彪(317)` + `丁振明(312)` | 用 `admin` 对比入口一；再用 `刘彪`、`丁振明` 打开运营询盘汇总尝试下钻 | `admin` 下同条件数值与入口一完全一致；`刘彪` 仅见 C 端；`丁振明` 无法借虚拟分组看到未授权渠道或他人端口 |
| 9 | 控制面板运营询盘汇总 / Top10 / 交叉表 | `admin` | 打开运营数据控制面板，展开交叉表与点击「查看全部」 | 汇总与交叉表出现 `历史已停用／未分配端口`，无 SQL 报错，全量数据不遗漏 |
| 10 | 新建客户 / 新建订单表单 | 任意业务员 | 打开新建客户、新建订单的来源/端口下拉 | **不得出现** `测试询盘来源` 或 `测试运营端口`（新建继续禁选停用项） |

---

## 第十六章：上线前检查及发布建议（不自动执行任何线上操作）

1. **实际需要上传的生产文件（18 个）**：
   - PHP（9 个）：`CrmInquiry.php`、`CrmInquiryPort.php`、`Index.php`、`Order.php`、`Products.php`、`Operator.php`、`DataStatistics.php`、`PersonOrderService.php`、`CheckOrderService.php`
   - HTML 视图模板（9 个）：`order/{index,exportindex,personindex,collabindex,pendingindex,failedindex,draftindex}.html`、`operator/order.html`、`client/check_order.html`
2. **不需要上传到生产服务器的文件**：
   - `tests/stats_soft_delete_regression_test.php`
   - `内贸CRM_全站统计准确性与软删除适配_第一阶段只读分析报告.md`
   - `内贸CRM_全站统计准确性与软删除适配_第二阶段实施报告.md`
3. **模板缓存与 PHP-FPM / OPcache 刷新要求**：
   - 本次修改了 9 个 ThinkPHP 视图模板，上线后**必须清理** `runtime/temp/` 下的编译模板缓存，否则旧下拉模板与旧 `resetForm()` 会继续生效；
   - 本次修改了 9 个 PHP 控制器/服务/模型文件，若生产开启 OPcache（尤其 `validate_timestamps=0`），发布后**必须执行** PHP-FPM 平滑重载（`reload`）或清空 OPcache。
4. **长期运行 Worker 依赖核查结论**：
   - 已逐一核查根目录常驻脚本 `export_operator_worker.php`（依赖 `OperatorExportTaskService` → `OperatorInquiryExportService` → `OperatorInquiryScopeService`）与 `conflict_worker.php`（独立 Db/Redis 逻辑），**均未加载本次修改的 9 个 PHP 类**；
   - 因此无需强制中断正在执行的导出/查重 Worker，可按常规运维窗口选择性平滑重启。
5. **数据库与 Redis 变更要求**：本次**无任何数据库结构变更、无数据迁移脚本、无 Redis 键清理动作**。

---

## 第十七章：安全回退方案（仅方案，未执行）

1. **回退基线**：必须以本轮改造前的完整软删除基线提交 **`e3f9fbf1d36fd37b20f46534a1b8c3bbd634e381`**（`订单软删除与订单回收彻底完成`）为基础，**严禁回退到不支持订单软删除的更早期版本**。
2. **精准按文件回退原则**：严禁使用全量 `git reset --hard` 覆盖其他工作；如上线后出现异常，仅针对本次涉及的 18 个生产文件从基线提交或发布前备份包逐一还原，并同步清理 `runtime/temp/` 与重载 PHP-FPM OPcache。
3. **回退后保留的核心能力**：回退到基线 `e3f9fbf1d36fd37b20f46534a1b8c3bbd634e381` 后，已完成的订单软删除 `is_deleted` 过滤、订单回收、订单恢复、永久删除保护、发货关联保护、历史追溯及全站权限脱敏均 100% 完整保留。

---

## 第十八章：剩余问题及最终结论

| 分类 | 具体条目 | 说明 |
|---|---|---|
| **已完成代码修复并通过后端自动化验证** | ISS-001 ~ ISS-013、ISS-016、ISS-017（共 15 项）；ISS-015 代码就绪（共 1 项） | 312 项自动化断言 100% 通过，独立 SQL 对照 0 误差，DB/Redis 0 永久变更 |
| **明确保持现状 / 确认无需修改** | ISS-014（Q6：不自动修改 `crm_leads.issuccess`）；ISS-018 第二部分（可选索引暂不执行） | 严格遵循用户正式确认口径与 0 DDL 要求 |
| **保留兼容风险（已做最小修复）** | ISS-018 第一部分（`Operator.php` 遗留公开统计方法） | 原路由已保留并同步修复页脚与团队导出分摊逻辑，但因无法穷举外部收藏链接调用，仍登记为保留兼容观察项 |
| **待本地浏览器人工验收** | 第十五章所列 10 组真实页面操作（含 32 个分屏交互、9 个历史下拉回显、7 个订单子菜单重置刷新、实际 `.xlsx` 打开核对） | 自动化无法替代浏览器前端交互与 Excel 客户端视觉确认 |
| **阻断本地页面验收的问题** | **无** | 全部语法、核心查询、权限与回归测试已就绪 |
| **阻断直接无风险上线的问题** | **需先完成第十五章本地浏览器人工验收** | 在人工浏览器验证完成前，不得直接判定可无风险上线 |

**最终结论**：内贸CRM全站统计准确性与软删除适配第二阶段本地代码实施与自动化回归测试已全部完成，具备立即开展本地浏览器人工验收的条件；现已停止，等待用户审核本报告、实际改动文件并开展本地人工页面验收。
