# 内贸CRM_全站统计准确性与软删除适配_第一阶段只读分析报告

> **专项名称**：《内贸CRM_全站统计准确性与软删除适配专项改造》  
> **当前阶段**：第一阶段（全项目只读分析、本地数据库与 Redis 只读核验、统计链路梳理、问题定位、分析报告交付）  
> **分析基线时间**：2026-12-25  
> **执行约束**：严格只读，未修改任何生产/测试代码、配置、数据库结构、业务数据及 Redis 数据。

---

## 第一章：项目身份及 Git 基线

### 1.1 工作区与项目身份确认

| 核验项 | 实际核验结果 | 结论 |
|---|---|---|
| 实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | 符合预期 |
| 项目身份 | 河南豫工机械 **内贸版 CRM**（数据库 `crmneimao`、组织标识 `,豫工,`、Redis 前缀 `crm_in_`） | **已确认是内贸版 CRM**（非外贸版） |
| 当前 Git 分支 | `master`（与 `github3/master` 同步） | 正常 |
| 当前 Git HEAD 完整哈希 | `e3f9fbf1d36fd37b20f46534a1b8c3bbd634e381` | `e3f9fbf 订单软删除与订单回收彻底完成` |
| 分析前 `git status` | `nothing to commit, working tree clean` | 工作区干净，无未提交修改 |
| 历史备份副本识别 | `application/admin/controller/Order - 最重要的一次备份副本.php` | 非生产运行入口，已明确排除在修改清单外 |

### 1.2 本地运行环境与连接核验

| 组件 | 实际版本 / 连接信息 | 配置来源 | 连接与安全核验 |
|---|---|---|---|
| PHP | `PHP 7.4.3 (cli) (built: Feb 18 2020 17:29:57) (NTS Visual C++ 2017 x64)` | 本地 phpstudy_pro | 可正常执行只读脚本 |
| MySQL | `5.7.26`，`127.0.0.1:3306`，库名 `crmneimao`，账号 `crmneimao` | `config/database.php` | **确认连接本地库（127.0.0.1）**，非线上库；只读连通正常 |
| Redis | `3.0.504`，`127.0.0.1:26739`，DB `1`，前缀 `crm_in_`，`DBSize = 31` | `config/cache.php`、`config/queue.php` | **确认连接本地 Redis（127.0.0.1）**；仅执行 `INFO`/`SCAN`/`TYPE`/`TTL` 只读核验 |
| 数据库视图/存储过程 | Views = `0` 个；Routines = `1` 个自定义函数 `only_digits` | `information_schema` | 无统计型数据库视图或存储过程 |
| 预计算/快照表 | 无业绩统计预计算表；仅存在 `crm_shipping_apply_round_snapshot`（发货轮次快照）与 `crm_client_history_order`（历史订单手工导入归档表） | `SHOW TABLE STATUS` | 全站业绩与询盘统计均为 MySQL 实时聚合查询 |

---

## 第二章：现有三项软删除机制

### 2.1 两类软删除的本质区别与表结构核验

经本地数据库 `SHOW COLUMNS` / `SHOW INDEX` 与源码核验，系统现有三项软删除分为两类性质完全不同的机制：

| 类别 | 模块 | 实际数据表 | 软删除字段及语义 | 实际索引 | 本地真实数据分布 | 核心统计原则 |
|---|---|---|---|---|---|---|
| 第一类：基础配置软删除 | 询盘来源 | `crm_inquiry` | `status TINYINT(1) DEFAULT 0`（`0`=启用，`1`=停用/软删除） | `PRIMARY(id)` | 启用 7 条（10 竞价、11 抖音、12 C端、13 返单、16 闲鱼、19 B2B、25 验收停用父来源_20261127）；**停用 1 条（`id=24 测试询盘来源`）** | **不得影响历史询盘与历史业绩**；仅禁用于新建选择与基础配置默认启用列表；历史统计必须保留数据与原名称识别 |
| 第一类：基础配置软删除 | 运营端口 | `crm_inquiry_port` | `status TINYINT(1) DEFAULT 0`（`0`=启用，`1`=停用/软删除） | `PRIMARY(id)` | 启用 70 条；**停用 3 条（`id=87 测试运营端口`、`88`、`89`，均属 `inquiry_id=24`）** | **不得影响历史询盘与历史业绩**；停用端口前业务规则要求先解绑活跃 `admin.port_id`，因此历史统计**绝不能依赖当前活跃 `admin` 绑定反查** |
| 第二类：业务订单软删除 | 审核通过订单 | `crm_client_order` | `is_deleted TINYINT(1) NOT NULL DEFAULT 0`、`deleted_by INT(11)`、`deleted_at DATETIME`、`delete_reason VARCHAR(500)` | `idx_is_deleted_deleted_at(is_deleted, deleted_at)`、`idx_deleted_check_ordertime(is_deleted, check_status, order_time)` 等 9 个索引 | 总计 200 笔：草稿(`0`) 17 笔、待审(`1`) 11 笔、审核失败(`3`) 18 笔、**审核通过未删(`2, is_deleted=0`) 153 笔（¥88,083,000.00 / 利润 ¥50,066,806.00）**、**审核通过已软删(`2, is_deleted=1`) 1 笔（`id=239`，¥100,000.00 / 利润 ¥49,960.00）** | **正常有效业绩必须排除 `is_deleted = 1` 且限定 `check_status = 2`**；恢复后自动还原；订单回收/发货历史追溯/合同附件共享引用保护**不得盲目加 `is_deleted = 0`** |

### 2.2 关键业务关联与历史字段特征（本地实证）

1. **审核状态与旧 `status` 字段严重冲突（100% 实证）**：本地 `crm_client_order` 中全部 154 笔 `check_status = 2`（审核通过）订单，其旧文本字段 `status` **全部为 `'待审核'`**，`status = '审核通过'` 的记录数为 **0**。任何使用 `status = '审核通过'` 的统计代码都会返回 **0**。
2. **询盘主表（`crm_leads`）来源关联演进（100% 实证）**：本地 104 条 `status = 1` 正常客户记录中，`crm_leads.kh_status` **100% 为空**、`crm_leads.oper_user` **100% 为空**；实际渠道/端口关联存储在 `crm_leads.inquiry_id`（关联 `crm_inquiry.id`）和 `crm_leads.port_id`（逗号分隔 `crm_inquiry_port.id`）。订单主表 `crm_client_order` 则保存渠道/端口名称快照字段 `source`（对应 `crm_inquiry.inquiry_name`）与 `source_port`（对应 `crm_inquiry_port.port_name`）。
3. **已有软删除适配盘点（保留正确实现，禁止重复乱改）**：
   - **已正确适配（状态 A）**：`ClientOrder` Model 默认只查有效订单/辅助方法、`Order` 8 子菜单基础查询与 `OrderExportService`、`DataStatistics` 订单业绩与订单产品汇总、`WangchunAchievementService`、`AutumnBattleService`、`OrderProfitAchievementService`、`SupplyChainService`、`OrderProductProfitAllocationService`、`SuccessClientOrderService`、`ClientOrderService`、`ClientFollowService`、`Client` Model、`ShippingApplyService`（新建禁选软删订单、历史发货详情不盲排软删订单）、`Operator::getTotalInquiryStats`（加载全部来源/端口并标 `（已停用）`）、`Client.php` 客户列表/详情映射与 `InquiryChannelStatusService::mergeDisabledCurrent`。
   - **尚未适配或存在错误（状态 B/C/D）**：集中在 `Index::main()`、`PersonOrderService`、`Products.php`、`Order::clientSearch()` 顶部询盘/来源/参数过滤、控制面板与运营询盘三连屏第二/三屏及导出依赖活跃 `admin` 绑定、`DataStatistics` 与 `Operator` 询盘基础查询分叉、以及历史筛选下拉遗漏已停用来源/端口。

---

## 第三章：全站统计功能总清单

本次全站扫描覆盖 `application/admin/` 下全部有效生产代码（已剔除 `Order - 最重要的一次备份副本.php`、`vendor/`、测试脚本与旧报告）。

- **共发现实际统计入口**：**24 个**（页面/菜单级入口）
- **共发现独立统计接口及方法**：**56 个**（含页面渲染查询、AJAX 统计接口、Service 统计方法及独立导出方法）
- **共核查生产有效文件**：**48 个**（Controller 15、Service 16、Model 5、View 11、JS 1）

| # | 菜单路径 | 页面名称 | 路由 | 前端文件 | Controller / Service / Model | 缓存 | 导出 | 统计业务含义 | 受三项软删除影响 | 综合状态 |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 控制面板（业务员） | 业务员首页工作台 | `Index/main` | `view/index/main.html` | `Index::main` | 无 | 无 | 顶部订单/客户/线索卡片、绩效月排行 | 受订单软删与审核状态影响 | **B (P0)** |
| 2 | 控制面板（超管/运营） | 运营数据工作台 | `Operator/main` | `view/operator/op_main.html`、`main_content.html`、`public/static/admin/js/export.js` | `Operator::main` / `getPanelData` / `getTotalInquiryStats` / `getCrossData` / `getProdAll` / `getDetail` | 无 | 有（选中表格前端导出） | 我的询盘/业绩、本月利润、总询盘汇总、业务/运营/订单/询盘产品汇总 + 6 统计按钮 | 受全部三项软删除影响 | **B (P1)** |
| 3 | 数据统计 → 数据统计管理 | 数据统计管理页 | `DataStatistics/index` | `view/data_statistics/index.html` + 6 子模板 | `DataStatistics::*`、`BusinessPerformanceSplitService`、`OrderProductProfitAllocationService` | 无 | 有（5 项后端 Excel） | 6 个统计按钮入口（业务业绩、团队业绩、业务询盘、运营询盘、订单产品、询盘产品） | 受全部三项软删除影响 | **B/D (P1)** |
| 4 | 业绩订单 → 订单列表 | 订单列表 | `Order/index` | `view/order/index.html` | `Order::index` / `clientSearch` / `getSum` | 无 | 无（导出在导出订单） | 审核通过有效订单列表 + 顶部 6 项汇总栏 | 受订单软删、来源筛选影响 | **B (P0)** |
| 5 | 业绩订单 → 我的订单 | 我的订单 | `Order/personindex` | `view/order/personindex.html` | `Order::personindex` / `personClientSearch` | 无 | 无 | 当前用户负责有效订单 + 顶部 6 项汇总栏 | 受订单软删、来源筛选影响 | **B (P0)** |
| 6 | 业绩订单 → 协同人订单 | 协同人订单 | `Order/collabIndex` | `view/order/collab_index.html` | `Order::collabIndex` / `collaboratorClientSearch` | 无 | 无 | 当前用户作为协同人的有效订单 + 顶部汇总 | 受订单软删、参数过滤影响 | **B (P1)** |
| 7 | 业绩订单 → 导出订单 | 导出订单 | `Order/exportindex` | `view/order/exportindex.html` | `Order::exportindex` / `clientSearch` / `OrderExportService` | 无（Redis 仅作队列） | 有（流式 XLSX 导出） | 有效订单列表、顶部 6 项汇总 + 全量 Excel 导出 | 页面与导出 `0` 值参数不一致 | **B (P0/P1)** |
| 8 | 业绩订单 → 待审核订单 | 待审核订单 | `Order/pendingindex` | `view/order/pendingindex.html` | `Order::pendingindex` / `pendingClientSearch` | 无 | 无 | `check_status=1` 订单列表与顶部参考汇总 | 来源筛选询盘统计错误 | **B (P0)** |
| 9 | 业绩订单 → 审核失败订单 | 审核失败订单 | `Order/failedindex` | `view/order/failedindex.html` | `Order::failedindex` / `failedClientSearch` | 无 | 无 | `check_status=3` 订单列表与顶部参考汇总 | 来源筛选询盘统计错误 | **B (P0)** |
| 10 | 业绩订单 → 订单草稿 | 订单草稿 | `Order/draftindex` | `view/order/draftindex.html` | `Order::draftindex` / `draftClientSearch` | 无 | 无 | `check_status=0` 草稿列表（无业绩统计义务） | 来源筛选询盘统计错误（草稿统计非核心） | **E/B (P2)** |
| 11 | 业绩订单 → 订单回收 | 订单回收 | `Order/recycleindex` | `view/order/recycleindex.html` | `Order::recycleindex` / `recycleSearch` / `OrderRecycleService` | 无 | 无 | 专查 `is_deleted=1` 回收订单与恢复/永删 | 专属查询 `is_deleted=1` | **A** |
| 12 | 豫工业绩看板 → 旺春（团队） | 旺春业绩看板 | `Achievement/temporaryAchievement` | `view/achievement/temporary_achievement.html` | `Achievement` / `WangchunAchievementService` | 无（stamp 实时轮询） | 无 | 团队阶段业绩、目标完成率、利润榜 | 已正确过滤 `check_status=2, is_deleted=0` | **A** |
| 13 | 豫工业绩看板 → 常规（团队） | 常规业绩看板 | `Achievement/permanentAchievement` | `view/achievement/permanent_achievement.html` | `Achievement` / `OrderProfitAchievementService` | 无 | 无 | 日/月/年/自定义团队与公司业绩、利润、排行 | 已正确过滤 `check_status=2, is_deleted=0` | **A** |
| 14 | 豫工业绩看板 → 秋季战役（团队） | 秋季战役看板 | `Achievement/autumnAchievement` | `view/achievement/autumn_achievement.html` | `Achievement` / `AutumnBattleService` | 无 | 无 | 专项战役团队业绩、目标进度、排名 | 已正确过滤 `check_status=2, is_deleted=0` | **A** |
| 15 | 豫工业绩看板 → 旺春（个人） | 旺春个人榜 | `Achievement/temporaryAchievementPerson` | `view/achievement/temporary_achievement_person.html` | `Achievement` / `WangchunAchievementService` | 无 | 无 | 个人阶段业绩与排名 | 已正确过滤 `check_status=2, is_deleted=0` | **A** |
| 16 | 豫工业绩看板 → 常规（个人） | 常规个人榜 | `Achievement/permanentAchievementPerson` | `view/achievement/permanent_achievement_person.html` | `Achievement` / `OrderProfitAchievementService` | 无 | 无 | 个人日/月/年业绩、利润、排名 | 已正确过滤 `check_status=2, is_deleted=0` | **A** |
| 17 | 豫工业绩看板 → 秋季战役（个人） | 秋季个人榜 | `Achievement/autumnAchievementPerson` | `view/achievement/autumn_achievement_person.html` | `Achievement` / `AutumnBattleService` | 无 | 无 | 专项战役个人业绩与排名 | 已正确过滤 `check_status=2, is_deleted=0` | **A** |
| 18 | 运营管理 → 我的询盘 | 运营我的询盘 | `Operator/perList` | `view/operator/per_list.html` | `Operator::perList` / `perSearch` / `OperatorInquiryScopeService` / `OperatorInquiryExportService` | 无（Redis 仅异步队列） | 有（异步流式 XLSX） | 本人端口（及刘彪整 C 端）询盘列表与导出 | 权限与导出均保持正确 | **A** |
| 19 | 运营管理 → 成交订单 | 运营成交订单 | `Operator/order` | `view/operator/order.html` | `Operator::order` / `PersonOrderService::search` | 无 | 无 | 运营维度成交订单列表与顶部 6 项汇总 | **严重缺失 `check_status=2`**、下拉隐藏停用渠道/端口 | **B (P0)** |
| 20 | 运营管理 → 我的数据 | 运营我的数据 | `Operator/perPanel` | `view/operator/per_panel.html` | `Operator::perPanel` / `getPerPanelData` | 无 | 无 | 运营个人工作台数据统计 | 复用运营面板统计，受活跃端口口径影响 | **B (P1)** |
| 21 | 运营管理 → 产品分析 | 产品分析看板 | `Products/main` | `view/products/main.html` | `Products::main` / `getOrderProdData` / `productCategoryCount` / `productCountryCount` | 无 | 无 | 产品询盘/成交/分类/地区分析（同时为产品总监首页） | **缺失 `check_status=2`、活跃端口过滤、LEFT JOIN 退化** | **B (P0)** |
| 22 | 客户管理 → 成交客户 / 检查订单 | 客户成交汇总与检查订单 | `Client/successCliList`、`Client/checkOrder` | `view/client/success_cli_list.html`、`check_order.html` | `Client` / `SuccessClientOrderService` / `ClientOrderService` / `CheckOrderService` / `ClientFollowService` | 无 | 有（检查客户导出） | 客户累计有效成交额/次数、检查订单顶部 6 项汇总 | 订单聚合已适配；检查订单来源询盘/下拉待修；客户 `issuccess` 需确认 | **B/D (P0/P2)** |
| 23 | 供应链管理 → 供应链分析 | 供应链排行与详情 | `SupplyChain/index`（含 `productRank`/`supplierRank`/`productSupplierDetail`） | `view/supply_chain/*.html` | `SupplyChain` / `SupplyChainService` | 无 | 有（3 个后端 XLSX 导出） | 产品排行、供应商排行、产品-供应商下钻及联合导出 | 已正确过滤 `check_status=2, is_deleted=0`，不排软删产品 | **A** |
| 24 | 历史订单 → 历史订单管理 | 历史订单档案 | `HistoryOrder/index` | `view/history_order/index.html` | `HistoryOrder` | 无 | 仅模板下载 | 独立归档表 `crm_client_history_order`，从源订单导入时校验 `is_deleted=0` | 独立归档表，不参与实时业绩统计 | **A/E** |

> **其他已核查但与本次软删除统计无关（状态 E）的模块**：公海管理（`Liberum`）、线索管理（`Clues`）、客户跟进（`ClientFollow`，订单校验已用 `ClientFollowService` 正确过滤 `check_status=2, is_deleted=0`）、成交客户审核（`SuccessClientApply`）、发货管理（`Ship` / `ShippingApplyService`：新建申请拦截 `is_deleted=1` 订单，历史发货追溯不排除原软删订单，符合保留要求）、草稿定时清理（`public/cron/clear_order_drafts.php` 仅清理 `check_status=0` 物理草稿）。

---

## 第四章：两个统计入口的 36 个分屏专项分析

### 4.1 实际页面结构与代码证据差异说明

经逐行核查 `application/admin/view/operator/main_content.html`（入口一：控制面板 → 豫工数据统计）与 `application/admin/view/data_statistics/*.html`（入口二：数据统计 → 数据统计管理），确认以下结构事实：

1. **按钮 1（查看业务人员业绩表）实际为单屏**（无第二/第三分屏）：
   - 入口一通过 `#performanceModal` 弹窗（`main_content.html` L876–957）展示单表，调用 `DataStatistics/getPerformanceData` 与 `DataStatistics/exportBusinessPerformance`；
   - 入口二通过 `view/data_statistics/performance_table.html` 展示单表，调用 `DataStatistics/getPerformanceData`（**无导出按钮**）。
   - 下表仍按要求完整登记第 1/2/3 分屏槽位，将第 2/3 分屏标注为“不适用（实际为单屏）”。
2. **按钮 2（查看团队业绩表）为双入口共享的真三连屏**：入口一与入口二的前端均直接请求 `DataStatistics/getTeamPerformanceData`、`getTeamMemberPerformanceData`、`getMemberPerformanceDetail` 及 `exportTeamPerformanceSummary`。
3. **按钮 3、4、5、6 为并行实现的真三连屏（未共享接口）**：入口一全部请求 `Operator/*`，入口二全部请求 `DataStatistics/*`，两者存在多套并行复制代码，导致**按钮 3/4/6 出现基础查询口径分叉（`DataStatistics` 漏 `l.status=1` 且不限权限）**。

### 4.2 36 个检查位置完整登记表

| 序号 | 入口 | 按钮名称 | 分屏序号 | 实际分屏名称 | 前端模板 | 实际接口 | 后端方法 | 主要统计数据表 | 订单软删处理 | 询盘来源软删处理 | 运营端口软删处理 | 缓存及导出 | 当前结论 | 状态 / 是否修改 |
|---:|---|---|---:|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 入口一（控制面板） | 1. 查看业务人员业绩表 | 第1屏 | 业务人员业绩表（单屏弹窗） | `operator/main_content.html` (`#performanceModal`) | `DataStatistics/getPerformanceData` | `DataStatistics::getPerformanceData` | `crm_client_order`、`crm_leads`、`admin` | 正确（`check_status=2, is_deleted=0`） | 正确（排除返单按名） | 不涉及端口过滤 | 无缓存；支持导出 `DataStatistics/exportBusinessPerformance` | 页脚总利润/成交额含排除名单用户（`ISS-013`）；基础询盘查询漏 `l.status=1`（`ISS-009`） | **D / 确认后修改** |
| 2 | 入口一（控制面板） | 1. 查看业务人员业绩表 | 第2屏 | 不适用（实际为单屏弹窗） | `operator/main_content.html` | 无 | 无 | 无 | 不适用 | 不适用 | 不适用 | 无 | 代码核实无第二分屏 | **E / 否** |
| 3 | 入口一（控制面板） | 1. 查看业务人员业绩表 | 第3屏 | 不适用（实际为单屏弹窗） | `operator/main_content.html` | 无 | 无 | 无 | 不适用 | 不适用 | 不适用 | 无 | 代码核实无第三分屏 | **E / 否** |
| 4 | 入口一（控制面板） | 2. 查看团队业绩表 | 第1屏 | 团队列表（团队业绩汇总） | `operator/main_content.html`（共享三连屏） | `DataStatistics/getTeamPerformanceData` | `DataStatistics::getTeamPerformanceData` | `crm_client_order`、`crm_leads`、`admin` | 正确（`check_status=2, is_deleted=0`） | 正确（排除返单） | 不涉及 | 无缓存；支持导出 `DataStatistics/exportTeamPerformanceSummary` | 团队询盘走 `DataStatistics` 口径漏 `l.status=1`（`ISS-009`）；团队利润分摊正确 | **D / 确认后修改** |
| 5 | 入口一（控制面板） | 2. 查看团队业绩表 | 第2屏 | 团队成员业绩列表 | `operator/main_content.html` | `DataStatistics/getTeamMemberPerformanceData` | `DataStatistics::getTeamMemberPerformanceData` | `crm_client_order`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；导出 Sheet2 **未做协同人分摊**（`ISS-012`） | 页面分摊正确；**导出 Sheet2 与页面不一致** | **B / 仅改导出** |
| 6 | 入口一（控制面板） | 2. 查看团队业绩表 | 第3屏 | 成员成交订单明细 | `operator/main_content.html` | `DataStatistics/getMemberPerformanceDetail` | `DataStatistics::getMemberPerformanceDetail` | `crm_client_order`、`crm_order_item`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；导出 Sheet3 **未做协同人分摊**（`ISS-012`） | 页面与脱敏正确；**导出 Sheet3 与页面不一致** | **B / 仅改导出** |
| 7 | 入口一（控制面板） | 3. 查看业务询盘汇总表 | 第1屏 | 团队询盘汇总 | `operator/main_content.html` | `Operator/getInquiryTeamSummaryData` | `Operator::getInquiryTeamSummaryData` | `crm_leads`、`admin`、`crm_inquiry` | 不涉及（询盘不受订单软删影响） | 正确（保留停用来源历史询盘，仅排除返单） | 正确（不过滤停用端口） | 无缓存；导出 `Operator/exportInquirySummary` | 走 `Client::buildClientSearchAllBaseQuery`（含 `l.status=1` 及权限）；与入口二口径分叉（`ISS-009`） | **A / 口径对齐待确认** |
| 8 | 入口一（控制面板） | 3. 查看业务询盘汇总表 | 第2屏 | 团队成员询盘明细 | `operator/main_content.html` | `Operator/getInquiryTeamMemberData` | `Operator::getInquiryTeamMemberData` | `crm_leads`、`admin` | 不涉及 | 正确 | 正确 | 无缓存；同上导出 | 同第 7 项 | **A / 口径对齐待确认** |
| 9 | 入口一（控制面板） | 3. 查看业务询盘汇总表 | 第3屏 | 成员询盘渠道明细 | `operator/main_content.html` | `Operator/getInquiryMemberChannelData` | `Operator::getInquiryMemberChannelData` | `crm_leads`、`crm_inquiry` | 不涉及 | 保留停用来源原名；未标注`（已停用）`（`ISS-016`） | 不涉及 | 无缓存；同上导出 | 历史数据完整；建议统一停用标识（P2） | **B (P2) / 建议优化** |
| 10 | 入口一（控制面板） | 4. 查看运营询盘汇总表 | 第1屏 | 询盘来源汇总 | `operator/main_content.html` | `Operator/getOperationInquirySourceData` | `Operator::getOperationInquirySourceData` | `crm_leads`、`crm_inquiry` | 不涉及 | 保留停用来源（实测 `id=24` 计 1 条）；未标`（已停用）` | 不涉及 | 无缓存；导出 `Operator/exportOperationInquirySummary` | 数据保留正确；与入口二存在 `l.status=1` 分叉（`ISS-009`） | **B/D (P1/P2)** |
| 11 | 入口一（控制面板） | 4. 查看运营询盘汇总表 | 第2屏 | 运营人员汇总 | `operator/main_content.html` | `Operator/getOperationInquiryStaffData` | `Operator::getOperationInquiryStaffData` | `crm_leads`、`admin`、`crm_inquiry_port` | 不涉及 | **缺陷**：停用来源解绑运营后返回 0 人 | **缺陷**：依赖当前 `admin.port_id`（`ISS-008`） | 无缓存；导出 Sheet2 同缺陷 | 点击停用来源 `测试询盘来源` 下钻为空，历史归属中断 | **B (P1) / 是** |
| 12 | 入口一（控制面板） | 4. 查看运营询盘汇总表 | 第3屏 | 运营端口明细 | `operator/main_content.html` | `Operator/getOperationInquiryPortData` | `Operator::getOperationInquiryPortData` | `crm_leads`、`admin`、`crm_inquiry_port` | 不涉及 | 同上 | **缺陷**：仅遍历当前运营绑定端口，停用端口 `id=87` 不可达（`ISS-008`） | 无缓存；导出 Sheet3 同缺陷 | 停用端口历史询盘无法在三连屏第 3 屏及导出呈现 | **B (P1) / 是** |
| 13 | 入口一（控制面板） | 5. 查看订单产品汇总表 | 第1屏 | 公司产品销量/利润汇总 | `operator/main_content.html` | `Operator/getOrderProductCompanySummaryData` | `Operator::getOrderProductCompanySummaryData` | `crm_order_item`、`crm_client_order` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；导出 `Operator/exportOrderProductSummary` | 已用 `OrderProductProfitAllocationService` 按订单实收利润分摊，防重且排除软删 | **A / 否** |
| 14 | 入口一（控制面板） | 5. 查看订单产品汇总表 | 第2屏 | 团队订单产品汇总 | `operator/main_content.html` | `Operator/getOrderProductTeamSummaryData` | `Operator::getOrderProductTeamSummaryData` | `crm_order_item`、`crm_client_order`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；同上导出 | 同第 13 项，组织范围限制合理 | **A / 否** |
| 15 | 入口一（控制面板） | 5. 查看订单产品汇总表 | 第3屏 | 成员订单产品明细 | `operator/main_content.html` | `Operator/getOrderProductMemberDetailData` | `Operator::getOrderProductMemberDetailData` | `crm_order_item`、`crm_client_order`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；同上导出 | 同第 13 项，导出明细一致性良好 | **A / 否** |
| 16 | 入口一（控制面板） | 6. 查看询盘产品汇总表 | 第1屏 | 公司询盘产品汇总 | `operator/main_content.html` | `Operator/getInquiryProductCompanySummaryData` | `Operator::getInquiryProductCompanySummaryData` | `crm_leads`、`crm_products` | 不涉及 | 正确（保留停用来源） | 正确（不过滤停用端口） | 无缓存；导出 `Operator/exportInquiryProductSummary` | 不排软删产品（`LEFT JOIN` 无 `WHERE p.is_deleted=0`）；与入口二存在 `l.status=1` 分叉（`ISS-009`） | **A / 口径对齐待确认** |
| 17 | 入口一（控制面板） | 6. 查看询盘产品汇总表 | 第2屏 | 团队询盘产品汇总 | `operator/main_content.html` | `Operator/getInquiryProductTeamSummaryData` | `Operator::getInquiryProductTeamSummaryData` | `crm_leads`、`admin` | 不涉及 | 正确 | 正确 | 无缓存；同上导出 | 同第 16 项 | **A / 口径对齐待确认** |
| 18 | 入口一（控制面板） | 6. 查看询盘产品汇总表 | 第3屏 | 成员询盘产品明细 | `operator/main_content.html` | `Operator/getInquiryProductMemberDetailData` | `Operator::getInquiryProductMemberDetailData` | `crm_leads`、`crm_products` | 不涉及 | 正确 | 正确 | 无缓存；同上导出 | 同第 16 项 | **A / 口径对齐待确认** |
| 19 | 入口二（数据统计管理） | 1. 查看业务人员业绩表 | 第1屏 | 业务人员业绩表（单屏页） | `data_statistics/performance_table.html` | `DataStatistics/getPerformanceData` | `DataStatistics::getPerformanceData`（与位置1共享） | `crm_client_order`、`crm_leads`、`admin` | 正确（`check_status=2, is_deleted=0`） | 正确（排除返单） | 不涉及 | 无缓存；页面无导出按钮 | 共享位置 1：`ISS-013` 页脚含排除名单用户、`ISS-009` 询盘含公海 | **D / 确认后修改** |
| 20 | 入口二（数据统计管理） | 1. 查看业务人员业绩表 | 第2屏 | 不适用（实际为单屏页） | `data_statistics/performance_table.html` | 无 | 无 | 无 | 不适用 | 不适用 | 不适用 | 无 | 代码核实无第二分屏 | **E / 否** |
| 21 | 入口二（数据统计管理） | 1. 查看业务人员业绩表 | 第3屏 | 不适用（实际为单屏页） | `data_statistics/performance_table.html` | 无 | 无 | 无 | 不适用 | 不适用 | 不适用 | 无 | 代码核实无第三分屏 | **E / 否** |
| 22 | 入口二（数据统计管理） | 2. 查看团队业绩表 | 第1屏 | 团队列表（团队业绩汇总） | `data_statistics/team_performance_table.html` | `DataStatistics/getTeamPerformanceData`（与位置4共享） | `DataStatistics::getTeamPerformanceData` | `crm_client_order`、`crm_leads`、`admin` | 正确（`check_status=2, is_deleted=0`） | 正确 | 不涉及 | 无缓存；支持导出（与位置4共享） | 共享位置 4：`ISS-009` 询盘未限 `l.status=1` | **D / 确认后修改** |
| 23 | 入口二（数据统计管理） | 2. 查看团队业绩表 | 第2屏 | 团队成员业绩列表 | `data_statistics/team_performance_table.html` | `DataStatistics/getTeamMemberPerformanceData`（与位置5共享） | `DataStatistics::getTeamMemberPerformanceData` | `crm_client_order`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；导出 Sheet2 同位置 5 缺陷（`ISS-012`） | 页面正确；**导出 Sheet2 未分摊协同人利润** | **B / 仅改导出** |
| 24 | 入口二（数据统计管理） | 2. 查看团队业绩表 | 第3屏 | 成员成交订单明细 | `data_statistics/team_performance_table.html` | `DataStatistics/getMemberPerformanceDetail`（与位置6共享） | `DataStatistics::getMemberPerformanceDetail` | `crm_client_order`、`crm_order_item`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；导出 Sheet3 同位置 6 缺陷（`ISS-012`） | 页面正确；**导出 Sheet3 未分摊协同人利润** | **B / 仅改导出** |
| 25 | 入口二（数据统计管理） | 3. 查看业务询盘汇总表 | 第1屏 | 团队询盘汇总 | `data_statistics/inquiry_summary_table.html` | `DataStatistics/getInquiryTeamSummaryData` | `DataStatistics::getInquiryTeamSummaryData` | `crm_leads`、`admin`、`crm_inquiry` | 不涉及 | 正确 | 正确 | 无缓存；导出 `DataStatistics/exportInquirySummary` | **漏 `l.status=1` 把 10 条公海线索计入**（`ISS-009`），与入口一不一致 | **D / 确认后修改** |
| 26 | 入口二（数据统计管理） | 3. 查看业务询盘汇总表 | 第2屏 | 团队成员询盘明细 | `data_statistics/inquiry_summary_table.html` | `DataStatistics/getInquiryTeamMemberData` | `DataStatistics::getInquiryTeamMemberData` | `crm_leads`、`admin` | 不涉及 | 正确 | 正确 | 无缓存；同上导出 | 同第 25 项（`ISS-009`） | **D / 确认后修改** |
| 27 | 入口二（数据统计管理） | 3. 查看业务询盘汇总表 | 第3屏 | 成员询盘渠道明细 | `data_statistics/inquiry_summary_table.html` | `DataStatistics/getInquiryMemberChannelData` | `DataStatistics::getInquiryMemberChannelData` | `crm_leads`、`crm_inquiry` | 不涉及 | 保留停用来源原名，未标`（已停用）`（`ISS-016`） | 不涉及 | 无缓存；同上导出 | 同第 25 项 + 停用标识优化 | **B/D (P1/P2)** |
| 28 | 入口二（数据统计管理） | 4. 查看运营询盘汇总表 | 第1屏 | 询盘来源汇总 | `data_statistics/operation_inquiry_summary_table.html` | `DataStatistics/getOperationInquirySourceData` | `DataStatistics::getOperationInquirySourceData` | `crm_leads`、`crm_inquiry` | 不涉及 | 保留停用来源，未标`（已停用）` | 不涉及 | 无缓存；导出 `DataStatistics/exportOperationInquirySummary` | 漏 `l.status=1`（`ISS-009`），实测比入口一多算 10 条公海线索 | **D / 确认后修改** |
| 29 | 入口二（数据统计管理） | 4. 查看运营询盘汇总表 | 第2屏 | 运营人员汇总 | `data_statistics/operation_inquiry_summary_table.html` | `DataStatistics/getOperationInquiryStaffData` | `DataStatistics::getOperationInquiryStaffData` | `crm_leads`、`admin`、`crm_inquiry_port` | 不涉及 | **缺陷**：停用来源解绑后返回 0 人 | **缺陷**：依赖当前 `admin.port_id`（`ISS-008`） | 无缓存；导出 Sheet2 同缺陷 | 与位置 11 同缺陷 + `ISS-009` | **B (P1) / 是** |
| 30 | 入口二（数据统计管理） | 4. 查看运营询盘汇总表 | 第3屏 | 运营端口明细 | `data_statistics/operation_inquiry_summary_table.html` | `DataStatistics/getOperationInquiryPortData` | `DataStatistics::getOperationInquiryPortData` | `crm_leads`、`admin`、`crm_inquiry_port` | 不涉及 | 同上 | **缺陷**：无法下钻停用端口 `id=87`（`ISS-008`） | 无缓存；导出 Sheet3 同缺陷 | 与位置 12 同缺陷 + `ISS-009` | **B (P1) / 是** |
| 31 | 入口二（数据统计管理） | 5. 查看订单产品汇总表 | 第1屏 | 公司产品销量/利润汇总 | `data_statistics/order_product_summary_table.html` | `DataStatistics/getOrderProductCompanySummaryData` | `DataStatistics::getOrderProductCompanySummaryData` | `crm_order_item`、`crm_client_order` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；导出 `DataStatistics/exportOrderProductSummary` | 正确适配（注：与入口一仅差 `orgUsernames` 组织过滤，属有意权限差异，保留） | **A / 否** |
| 32 | 入口二（数据统计管理） | 5. 查看订单产品汇总表 | 第2屏 | 团队订单产品汇总 | `data_statistics/order_product_summary_table.html` | `DataStatistics/getOrderProductTeamSummaryData` | `DataStatistics::getOrderProductTeamSummaryData` | `crm_order_item`、`crm_client_order`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；同上导出 | 同第 31 项 | **A / 否** |
| 33 | 入口二（数据统计管理） | 5. 查看订单产品汇总表 | 第3屏 | 成员订单产品明细 | `data_statistics/order_product_summary_table.html` | `DataStatistics/getOrderProductMemberDetailData` | `DataStatistics::getOrderProductMemberDetailData` | `crm_order_item`、`crm_client_order`、`admin` | 正确（`check_status=2, is_deleted=0`） | 不涉及 | 不涉及 | 无缓存；同上导出 | 同第 31 项 | **A / 否** |
| 34 | 入口二（数据统计管理） | 6. 查看询盘产品汇总表 | 第1屏 | 公司询盘产品汇总 | `data_statistics/inquiry_product_summary_table.html` | `DataStatistics/getInquiryProductCompanySummaryData` | `DataStatistics::getInquiryProductCompanySummaryData` | `crm_leads`、`crm_products` | 不涉及 | 正确 | 正确 | 无缓存；导出 `DataStatistics/exportInquiryProductSummary` | 漏 `l.status=1`（`ISS-009`），多计公海线索产品 | **D / 确认后修改** |
| 35 | 入口二（数据统计管理） | 6. 查看询盘产品汇总表 | 第2屏 | 团队询盘产品汇总 | `data_statistics/inquiry_product_summary_table.html` | `DataStatistics/getInquiryProductTeamSummaryData` | `DataStatistics::getInquiryProductTeamSummaryData` | `crm_leads`、`admin` | 不涉及 | 正确 | 正确 | 无缓存；同上导出 | 同第 34 项（`ISS-009`） | **D / 确认后修改** |
| 36 | 入口二（数据统计管理） | 6. 查看询盘产品汇总表 | 第3屏 | 成员询盘产品明细 | `data_statistics/inquiry_product_summary_table.html` | `DataStatistics/getInquiryProductMemberDetailData` | `DataStatistics::getInquiryProductMemberDetailData` | `crm_leads`、`crm_products` | 不涉及 | 正确 | 正确 | 无缓存；同上导出 | 同第 34 项（`ISS-009`） | **D / 确认后修改** |

### 4.3 两入口一致性差异总结

1. **同名报表使用不同后端方法**：按钮 3、4、5、6 两入口分别走 `Operator` 与 `DataStatistics` 两套代码（仅按钮 1、2 共用 `DataStatistics`）。
2. **数据范围与权限差异**：入口一（`Operator`）在业务询盘/运营询盘/询盘产品/订单产品中按当前登录人组织（`orgUsernames`）与 `Client::buildClientSearchAllBaseQuery`（含 `l.status=1`）过滤；入口二（`DataStatistics`）按全公司查库且漏掉 `l.status=1`。其中全公司 vs 本组织权限差异属于管理视角设计，**但 `l.status=1` 公海线索是否计入询盘总量必须统一口径（待用户确认）**。
3. **默认时间范围与软删除**：两入口三连屏默认均为 `month`（本月），订单软删除 `is_deleted=0` 与 `check_status=2` 均一致生效。

---

## 第五章：控制面板统计专项分析

`Index::index()`（`application/admin/controller/Index.php` L83–89）按角色分流至三个首页：

### 5.1 业务员控制面板（`Index::main()` + `view/index/main.html`）

1. **顶部统计卡片（L97–142）**：
   - 客户数、今日跟进、线索数等与订单软删除无关（状态 E，保持原样）。
   - **确认 P0 缺陷（`ISS-002`）**：L105 `$whereOrder = [['is_deleted', '=', 0]];` **缺失 `check_status = 2`**，导致 `orderCount`、`myOrderCount`、`clientCount_cj`（成交客户订单计数）全部混入草稿/待审核/审核失败订单（本地库 199 vs 153）。
2. **绩效月排行（L146–210）**：
   - **确认 P0 缺陷（`ISS-001`）**：L153–154、L177–178 使用 `$wheretoday['status'] = '审核通过'` 而非 `check_status = 2`。因本地库全部审核通过订单 `status = '待审核'`，导致全员月成交额、月订单数、月转化率**全部返回 0**！且 L146–171 与 L173–210 逻辑重复（前一段结果被后一段覆盖）。

### 5.2 超管/运营控制面板（`Operator::main()` + `view/operator/op_main.html` + `main_content.html`）

逐项追踪页面全部模块：
1. **我的询盘 / 我的业绩 / 月度业绩 / 时间范围查询**：
   - 本月利润卡片调用 `Operator::getPanelMonthProfitByOrderListRule()`（L962–982），已正确过滤 `check_status = 2` 与 `is_deleted = 0` 且按 `order_time` 本月聚合（**状态 A**）。
   - 顶部时间范围查询（`timebucket` / 自定义 `at_time`）驱动 `getPanelData()` 刷新全部卡片与表格。
2. **总询盘汇总卡片（`Operator::getTotalInquiryStats()`，L1787–1915）**：
   - 已加载全量 `crm_inquiry` 与 `crm_inquiry_port`（不加 `status = 0`）并对 `status = 1` 标注 `（已停用）`，历史数据不丢失（**状态 A**）。
   - 发现一处低风险边界（`ISS-016`，P2）：L1844 渠道总计统计了该渠道全部询盘，但 L1870 端口循环仅遍历 `port_id` 非空并命中端口列表的记录，若渠道已配端口但存在空端口历史询盘，端口子项之和会小于渠道总数。
3. **业务询盘汇总（`getPanelData()` 业务汇总）**：按 `crm_leads`（`status=1` 排除返单）及业务员/团队汇总，不受基础配置软删除及订单软删除错误影响（**状态 A**）。
4. **运营询盘汇总、询盘产品 Top10、询盘产品“查看全部”、展开后交叉统计表（`getYyLeadsSubQuery` L766–870、`oper_prod` L1170–1273、`getProdAll(type='oper')` L1296–1388、`getCrossData` L1449–1612）**：
   - **确认 P1 缺陷（`ISS-007`）**：四处均以当前启用 `admin` 且 `inquiry_id != ''` 且 `port_id != ''` 的运营账号白名单反查 `crm_leads`。一旦运营端口停用解绑（如 `port_id=87 测试运营端口`），对应历史询盘（`lead.id=121`）及所有未绑定活跃运营的端口历史询盘（本地实测共丢失 **37/104 条，35.6%**）以及刘彪 C 端空端口询盘全部消失。
5. **订单产品汇总 Top10 & 查看全部（`order_prod` L873–892、`getProdAll(type='order')` L1389–1413）**：复用 `buildOrderProductSummaryProductSalesQuery`，已严格限定 `o.check_status = 2` 且 `o.is_deleted = 0`（**状态 A**）。
6. **导出选中表格（`public/static/admin/js/export.js`）**：前端勾选 `.export` 表格后按 `data-url` 请求同源后端接口或直接导出当前 DOM 表格，其数据准确性完全继承对应后端接口（修复 `ISS-007` 后同步受益）。
7. **6 个统计按钮**：详见第四章 1–18 号位置。

### 5.3 产品总监控制面板（`Products::main()`）

由 `Index::index()` L87 自动路由进入，与“运营管理 → 产品分析”共用同一控制器方法，存在严重 P0 缺陷（`ISS-004`），详见第八章。

---

## 第六章：业绩订单全部子菜单专项分析

### 6.1 全部 8 个实际子菜单核查总览

经查 `auth_rule`（父节点 `id=307 业绩订单`），实际包含以下 8 个子菜单：

| # | 子菜单 | 真实路由 | 后端核心方法 | `check_status` | `is_deleted` | 顶部6项统计 | 导出 | 结论与问题 |
|---|---|---|---|---|---|---|---|---|
| 1 | 订单列表 | `Order/index` | `Order::clientSearch` / `getSum` | `= 2` | `= 0` | 有 | 无 | `is_deleted=0` 与多明细 `EXISTS` 防重正确；存在 **`ISS-005`（oper_user 致询盘=0）、`ISS-006`（source 查 kh_status 致询盘=0）、`ISS-010`（`'0'` 值丢失）、`ISS-011`（来源下拉读旧表）、`ISS-015`（重置未刷新）** |
| 2 | 我的订单 | `Order/personindex` | `Order::personClientSearch` | `= 2` | `= 0` | 有 | 无 | 本人权限与 `is_deleted=0` 正确；存在 **`ISS-006`、`ISS-010`、`ISS-011`** |
| 3 | 协同人订单 | `Order/collabIndex` | `Order::collaboratorClientSearch` | `= 2` | `= 0` | 有 | 无 | 协同人过滤与 `is_deleted=0` 正确；存在 **`ISS-010`、`ISS-011`** |
| 4 | 导出订单 | `Order/exportindex` | `Order::clientSearch` + `OrderExportService` | `= 2` | `= 0` | 有 | 有（异步/流式 XLSX） | 导出本身 `is_deleted=0`、`check_status=2`、脱敏、多明细完整导出均正确；但**页面 `clientSearch` 丢 `'0'` 而导出保留 `'0'`（`ISS-010`）**，且含 `ISS-005`/`006`/`011`/`015` |
| 5 | 待审核订单 | `Order/pendingindex` | `Order::pendingClientSearch` | `= 1` | `= 0` | 有（参考） | 无 | 列表与 `is_deleted=0` 正确；存在 **`ISS-006`、`ISS-011`** |
| 6 | 审核失败订单 | `Order/failedindex` | `Order::failedClientSearch` | `= 3` | `= 0` | 有（参考） | 无 | 列表与 `is_deleted=0` 正确；存在 **`ISS-006`、`ISS-011`** |
| 7 | 订单草稿 | `Order/draftindex` | `Order::draftClientSearch` | `= 0` | `= 0` | 有（参考） | 无 | 草稿物理删除机制保留；存在 `ISS-006`/`011`（非业绩核心，按现有定位不新增统计） |
| 8 | 订单回收 | `Order/recycleindex` | `Order::recycleSearch` / `OrderRecycleService` | `= 2` | `= 1` | 不适用 | 无 | 专用回收权限（admin_id=1、393）与发货关联保护完好（**状态 A**） |

### 6.2 订单页面顶部 6 项统计指标完整链路分析（以 `Order/index` 为核心）

前端展示位于 `application/admin/view/order/index.html` 紫色汇总栏（`#total-money`、`#total-profit`、`#total-inquiries`、`#success-rate`、`#profit-rate`、`#total-count`），由 `Order::clientSearch()`（`Order.php` L4490–4675）同一次 POST 返回 `summary` 对象：

| 指标 | 返回字段 | 实际计算公式与 SQL 链路 | 审核/软删过滤 | 零值/NULL/精度处理 | 核查结论 |
|---|---|---|---|---|---|
| 1. 成交金额总计 | `summary.totalMoney` | `SUM(money)` on `crm_client_order`（与列表共用 `$where` + `applyOrderItemSnapshotSearch` 的 `EXISTS` 子查询，不直接 `JOIN crm_order_item`） | `check_status=2, is_deleted=0` | `floatval` + `number_format(..., 2)`；保留负数 | **金额与防重正确**；受 `ISS-010`（`'0'`筛选丢弃）影响 |
| 2. 利润总计 | `summary.totalProfit` | `SUM(profit)` on `crm_client_order`（同上） | `check_status=2, is_deleted=0` | 同上 | **利润与防重正确**；受 `ISS-010` 影响 |
| 3. 询盘数量 | `summary.totalInquiries` | `Db::table('crm_leads')->where($client_where)->count()`（基础 `status = 1`；订单软删除**不会**减少此值） | 不受订单软删影响 | 整数 `int` | **严重缺陷**：`ISS-005`（团队/组织范围误加 `oper_user IN` 致归零）、`ISS-006`（来源筛选查 `kh_status LIKE` 致归零） |
| 4. 成单率 | `summary.successRate` | `$totalInquiries > 0 ? round(($totalCount / $totalInquiries) * 100, 2) : 0`（分子为有效订单数，分母为询盘数） | 继承分子分母 | 零询盘保护为 `0`；保留 2 位小数 | **被 `ISS-005`/`006` 连带拉归 0%**；另：按供应商/金额/利润筛选时，分子缩小但分母未变，需确认口径（见第二十章） |
| 5. 利润率 | `summary.profitRate` | `$totalMoney > 0 ? round(($totalProfit / $totalMoney) * 100, 2) : 0` | 继承分子分母 | 零成交金额保护为 `0`；保留 2 位小数 | **公式正确（总利润/总成交额，非订单利润率均值）** |
| 6. 成单数量 | `summary.totalCount` | 当前筛选条件下的订单主表记录数 `COUNT(*)`（即总分页 `count`，**非当前页数量**） | `check_status=2, is_deleted=0` | 整数 `int` | **粒度明确为有效订单笔数（非客户去重数），未发生分页截断或明细重复** |

### 6.3 高级查询与顶部统计、分页、导出一致性核查

- **是否只统计当前分页**：否，顶部 6 项均基于全量筛选条件计算，不受 `page`/`limit` 截断。
- **产品名称 / 供应商多明细防重**：`Order::applyOrderItemSnapshotSearch()` 与 `OrderExportService::buildBaseQuery()` 均使用 `EXISTS (SELECT 1 FROM crm_order_item oi WHERE oi.order_id = o.id AND ...)`，经本地 3 笔多明细订单（`id=117` 5 条明细、`id=143` 2 条、`id=242` 2 条）核验，**不会导致金额/利润/订单数重复累加**。
- **确认不一致点**：
  1. `customer_type_flag = '0'`（公司）与数值 `'0'` 区间被 `array_filter($keyword)` 丢弃，而 `OrderExportService::normalizeKeyword()` 保留 `'0'`（`ISS-010`）。
  2. 订单维度的 `product_name` / `supplier_name` / `min_money` / `min_profit` / `min_margin_rate` / `customer_type` / `customer_type_flag` 仅作用于订单侧，不作用于 `crm_leads` 询盘分母（符合客观数据模型，但当仅按供应商或金额范围筛选时，成单率分母仍为全量询盘，已列入第二十章请用户确认保持现状或增加提示）。
  3. 重置按钮 `resetForm()` 未触发重新查询（`ISS-015`）。

---

## 第七章：豫工业绩看板专项分析

检查全部 6 个业绩看板页面（`Achievement/temporaryAchievement`、`permanentAchievement`、`autumnAchievement` 及对应 3 个 `Person` 个人榜）及 3 个核心 Service：

| Service | 覆盖模块 | 审核状态过滤 | 订单软删过滤 | 询盘来源/端口过滤 | 缓存/刷新机制 | 结论 |
|---|---|---|---|---|---|---|
| `WangchunAchievementService` | 旺春团队/个人业绩、目标完成率、排行 | `check_status = 2` | `is_deleted = 0` | 不依赖基础配置 `status=0` | MySQL 实时聚合 + `stamp` 心跳变更检测，无 Redis 统计缓存 | **状态 A（无需修改）** |
| `OrderProfitAchievementService` | 常规日/月/年/自定义公司/团队/个人业绩与利润 | `check_status = 2` | `is_deleted = 0` | 不依赖基础配置 `status=0` | 同上 | **状态 A（无需修改）** |
| `AutumnBattleService` | 秋季战役团队/个人业绩、目标、进度与排行 | `check_status = 2` | `is_deleted = 0` | 不依赖基础配置 `status=0` | 同上 | **状态 A（无需修改）** |

**核验结论**：豫工业绩看板在前期订单软删除改造中已完整适配 `check_status = 2` 与 `is_deleted = 0`，软删除订单即时从看板剔除、恢复后即时还原，且不受询盘来源/运营端口软删除误杀。**建议保持原样。**

---

## 第八章：运营管理及渠道、端口统计专项分析

### 8.1 运营管理全部 4 个子菜单核查

1. **我的询盘（`Operator/perList` + `perSearch` + `OperatorInquiryScopeService` + `OperatorInquiryExportService`）**：
   - **刘彪（`admin_id = 317`，`group_id = 12`，`inquiry_id = 12`，`port_id = ''`）整 C 端权限**：`OperatorInquiryScopeService::isCEndWholeChannelManager()` 严格校验 4 项数据库字段（不依赖姓名），放行整个 C 端渠道（含已分配、未分配及空端口），其他空端口运营账号 fail-closed 返回 `1=0`。
   - **异步队列与流式 Excel 导出**：`OperatorInquiryExportService` 复用同一 `OperatorInquiryScopeService`、`applyInquirySummaryExcludeRepeatLead` 与 `PhonePrivacyService` 脱敏，队列与导出链路完整。
   - **结论**：**状态 A（保持原样，禁止破坏）**。
2. **成交订单（`Operator/order` + `PersonOrderService::search()`）**：
   - **P0 严重缺陷（`ISS-003`）**：`PersonOrderService::search()`（L35–191）**完全未加 `check_status = 2`**！本地库实测：全量多算 **+46 单 / +¥27,312,200.00 / +¥25,933,730.00**；刘彪个人视图多算 1 笔非通过订单（7 单 ¥10,600,000 vs 有效 6 单 ¥10,500,000）；丁振明多算 2 笔非通过订单（4 单 ¥11,011,000 vs 有效 2 单 ¥11,000）。
   - **P0/P1 连带缺陷**：顶部询盘统计来源过滤误查 `kh_status LIKE`（`ISS-006`）；`array_filter($keyword)` 丢弃 `'0'`（`ISS-010`）；`Operator::order()` L543–556 构造 `channelList`/`portList` 下拉加了 `where('status', 0)`，导致无法筛选已停用的历史来源与端口（`ISS-011`）。
3. **我的数据（`Operator/perPanel`）**：个人视角运营统计，复用运营询盘/端口逻辑；若运营本人名下曾有历史端口被停用解绑，受 `ISS-007` 同类逻辑影响（按当前 `admin.port_id` 权限口径，普通运营看本人当前授权端口属既定权限，而超管全览统计则应保留历史已停用端口）。
4. **产品分析（`Products/main` + `getOrderProdData` + `productCategoryCount` + `productCountryCount`）**：
   - **P0 复合严重缺陷（`ISS-004`）**：
     1. 全部 8 处订单查询均**缺失 `o.check_status = 2`**（仅加了 `o.is_deleted = 0`）；
     2. 全部 4 个方法使用当前活跃 `admin` 非空 `inquiry_id + port_id` 白名单过滤询盘与订单，本地实测丢失 **143/153 笔有效订单（87.9% 业绩，含停用渠道 `order.id=248` ¥10,000,000）** 及 **37/104 条有效询盘（35.6%，含停用端口 `lead.id=121`）**，且遗漏刘彪 C 端空端口数据；
     3. 8 处 `LEFT JOIN crm_products p ... WHERE p.is_deleted = 0` / `LEFT JOIN crm_product_category c ... WHERE c.is_deleted = 0` 退化为 `INNER JOIN`，本地实测直接丢失 **11/104 条**历史产品询盘；
     4. 多产品订单与同名产品 `JOIN` 统计失真（`ISS-017`：本地多明细订单 `id=117` 主表 `product_name='划线机 等'`，5 条明细全部漏算）。

---

## 第九章：客户、供应链、产品、利润分配及专项业绩统计

### 9.1 客户管理

- **客户有效成交汇总（`SuccessClientOrderService`、`ClientOrderService`、`Client` Model）**：
  - 客户累计有效成交金额、有效成交次数、最近成交时间（`deal_time` `EXISTS`）均已正确过滤 `check_status = 2` 与 `is_deleted = 0`（**状态 A**）。
  - 客户列表/详情/导出（`Client.php` L320, 371–372, 437–438, 581, 766–767, 928, 1372–1373, 1503, 1720–1721, 5119–5120, 5488–5489）加载渠道/端口名称映射时均**未加 `status = 0`**，已停用来源与端口的历史客户名称可正常显示；编辑页通过 `InquiryChannelStatusService::mergeDisabledCurrent` 兜底（**状态 A**）。
- **检查订单（`Client/checkOrder` → `CheckOrderService`）**：
  - 订单主查询已正确加 `o.check_status = 2` 与 `o.is_deleted = 0`（**状态 A**）。
  - 但 `CheckOrderService::search()` L173 来源筛选询盘仍用 `kh_status LIKE`（`ISS-006`），L89 存在 `array_filter($keyword)` 丢 `'0'`（`ISS-010`），L43–44 `getFilterOptions()` 下拉使用 `listEnabledNames()` 屏蔽已停用历史来源/端口（`ISS-011`）。
- **客户成交状态字段（`crm_leads.issuccess`）与订单软删除的业务边界（`ISS-014`，状态 D）**：
  - 本地库实证：已软删除订单 `id=239` 关联客户 `crm_leads.id=105`（`contact=78461561521`）目前无任何其他有效审核通过订单，但 `crm_leads.issuccess` 仍为 `1`（全库共 21 条 `issuccess=1` 客户无有效审核通过订单）。客户仍停留在“成交客户”列表且显示 0 单 / ¥0.00，禁止移入公海。由于不改动客户物理删除机制且不擅自批量修改客户记录，**需由用户确认软删除客户最后一笔有效订单时是否保持 `issuccess=1` 不变，或后续手工/联动处理**。

### 9.2 供应链管理（`SupplyChain` + `SupplyChainService`）

- `SupplyChainService::fetchRows()`、`findMatchedSupplierIds()` 均以 `crm_order_item oi INNER JOIN crm_client_order o ON oi.order_id = o.id` 为基础，强制限定 `o.check_status = 2` 且 `o.is_deleted = 0`。
- 不按 `crm_products.is_deleted = 0` 或 `crm_product_category.is_deleted = 0` 排除历史明细，使用快照名称展示，按销售金额占比分摊 `o.profit`（避免明细直接累加与主表利润不一致）。
- 3 个 Excel 导出（`exportProductRank`、`exportSupplierRank`、`exportSupplierProductDetailRank`）全部复用同一 `SupplyChainService`，包含完整性校验与行上限保护。
- **结论**：**状态 A（已完整正确适配，保持原样）**。

### 9.3 产品与利润分配统计

- **订单产品利润分摊（`OrderProductProfitAllocationService`）**：`buildBaseQuery()` 强制 `o.check_status = 2` 与 `o.is_deleted = 0`，严格按实收 `o.profit` 按 `total_price` 占比分摊到产品（**状态 A**）。
- **协同人业绩与利润分摊（`BusinessPerformanceSplitService`）**：纯内存计算引擎，无 SQL 查询，保持现有 `owner_profit_rate` / `collaborator_profit_rate` 规则（**状态 A**）；但 `DataStatistics::collectTeamPerformanceExportData()` 的 Sheet 2/3 未调用该服务（`ISS-012`）。

### 9.4 专项业绩统计

- `WangchunAchievementService` 与 `AutumnBattleService` 均已完整过滤 `check_status = 2` 且 `is_deleted = 0`，目标完成率、排名与实时轮询均准确（**状态 A**）。

### 9.5 历史订单及历史追溯边界

1. **历史日期有效业绩统计**：查询历史月份/年份当前有效业绩时，应排除 `is_deleted = 1` 且保留停用来源/端口数据。
2. **历史订单档案（`HistoryOrder` → `crm_client_history_order`）**：独立历史归档表（本地 16 条），不并入实时业绩；仅在“从现订单导入历史订单”时正确拦截 `is_deleted = 1`（**状态 A/E**）。
3. **发货管理历史追溯（`ShippingApplyService`）**：
   - 新建/提交发货申请与替代授权均正确拦截 `is_deleted = 1` 订单（L205, 1431, 2769）；
   - 既有发货申请详情与历史发货记录读取原订单快照时不强制排除 `is_deleted = 1`（本地实测 `crm_shipping_apply` 中 11 条记录里有 **1 条**关联已软删除订单 `id=239`，追溯链路完好，**状态 A**）。

---

## 第十章：全项目其他统计入口及遗漏检查

对 `application/` 下全部 `Controller`/`Service`/`Model`/`Command`/`Job`/`Cron`/`Worker` 进行了 `COUNT`/`SUM`/`AVG`/`GROUP BY`/`JOIN`/`crm_client_order`/`crm_order_item`/`crm_inquiry` 全量扫描，确认：
- **后台 Worker**：`export_operator_worker.php`（仅消费 `OperatorInquiryExportService` 队列）、`conflict_worker.php`（查重任务），均无独立业绩统计写入。
- **定时脚本**：`public/cron/clear_order_drafts.php` 仅清理过期草稿（`check_status = 0`），无业绩统计逻辑。
- **遗留公开方法风险（`ISS-018`，状态 C）**：`Operator.php` 中仍保留 `getPerformanceData`（L1958）、`getTeamPerformanceData`、`getTeamMemberPerformanceData`、`getMemberPerformanceDetail`、`exportBusinessPerformance`、`exportTeamPerformanceSummary` 等旧版并行 `public` 方法，虽前端入口一已切换至 `DataStatistics/*`，但旧方法尚未实现协同人利润分摊与成单率，建议在第二阶段核实无外部脚本调用后统一收口委托至 `DataStatistics` 或标注废弃，避免维护分裂。
- **备份副本排除**：`application/admin/controller/Order - 最重要的一次备份副本.php` 确认非路由加载文件，严禁修改。

---

## 第十一章：Redis 缓存及刷新机制

经查阅 `config/cache.php`、`config/queue.php`、全项目 `Cache::`/`Redis` 调用及本地 Redis（`127.0.0.1:26739`, DB `1`）全量 `SCAN` 只读核验：

| 核验维度 | 实际现状 |
|---|---|
| Redis 当前 Key 总数 | `31` 个（全量 `SCAN` 核实，未用阻塞 `KEYS`） |
| 实际存在的 Key 分类 | 1. ThinkPHP 元数据缓存：`crm_in_AuthRule`、`crm_in_Category`、`crm_in_System`、`crm_in_sourceList`、`crm_in_*_Field`、`crm_in_Module`、`crm_in_Mod`、`crm_in_Posid`、`crm_in_cm`；2. PHP Session 键 |
| 业绩/询盘/统计类 Redis 缓存 | **0 个（不存在任何跨请求统计数据 Redis 缓存）** |
| Redis 队列用途 | 仅用于“我的询盘”异步导出任务（`OperatorExportTaskService` / `export_operator_worker.php`）、Excel 导入（`ExcelImport`）及查重任务 |
| 看板实时刷新机制 | 豫工业绩看板通过轻量 SQL `stamp` 签名（订单数+最大更新时间+金额和）检测变化后重新执行 MySQL 实时查询 |
| 软删除/恢复后的缓存一致性结论 | **无统计缓存过期风险**；审核通过订单软删除、恢复、永久删除以及来源/端口软删除后，所有统计页面刷新即可直接反映数据库最新状态。`crm_in_sourceList` 仅缓存旧 `crm_client_status` 列表，若后续 `Order` 页面来源下拉改读 `crm_inquiry`，无需依赖旧缓存。 |

---

## 第十二章：Excel 导出一致性

全站 12 类统计相关导出核查结果如下：

| # | 导出入口 | 实现位置 | 订单软删 | 来源/端口软删 | 多明细防重 | 隐私脱敏 | 与页面一致性结论 |
|---|---|---|---|---|---|---|---|
| 1 | 控制面板导出选中表格 | `public/static/admin/js/export.js` | 继承后端 | 受 `ISS-007` 影响 | 正常 | 继承后端 | 修复 `ISS-007` 后完全一致 |
| 2 | 业务人员业绩表导出（控制面板） | `DataStatistics::exportBusinessPerformance` | 正确 | 正确 | 无明细 JOIN | 正常 | 存在 `ISS-013`（总计与明细不一致）及 `ISS-009` |
| 3 | 团队业绩表导出（双入口共用） | `DataStatistics::exportTeamPerformanceSummary` | 正确 | 正确 | 无明细 JOIN | 已调用 `maskOrderList` | **不一致（`ISS-012`）**：Sheet 2/3 未分摊协同人利润，页面已分摊 |
| 4 | 业务询盘汇总表导出（入口一/二） | `Operator`/`DataStatistics::exportInquirySummary` | 不涉及 | 保留停用来源 | 不涉及 | 正常 | 两入口本身存在 `ISS-009`（`l.status=1`）分叉 |
| 5 | 运营询盘汇总表导出（入口一/二） | `Operator`/`DataStatistics::exportOperationInquirySummary` | 不涉及 | **遗漏停用端口（`ISS-008`）** | 不涉及 | 正常 | Sheet 2/3 与页面第 2/3 屏同样遗漏解绑后的停用端口 |
| 6 | 订单产品汇总表导出（入口一/二） | `Operator`/`DataStatistics::exportOrderProductSummary` | 正确 | 不涉及 | 按明细 qty 与利润分摊，无重复 | 正常 | **完全一致（状态 A）** |
| 7 | 询盘产品汇总表导出（入口一/二） | `Operator`/`DataStatistics::exportInquiryProductSummary` | 不涉及 | 正确 | 不涉及 | 正常 | 两入口间存在 `ISS-009` 分叉；各自页与导出一致 |
| 8 | 业绩订单导出（导出订单） | `OrderExportService` | 正确 | 正确（按 `o.source`） | `EXISTS` 筛选+完整产品明细行 | `PhonePrivacyService` 完整 | **不一致（`ISS-010`）**：页面丢 `'0'`，导出保留 `'0'`；其余分页/流式/锁释放/完整性校验均完好 |
| 9 | 运营管理-我的询盘异步导出 | `OperatorInquiryExportService` | 不涉及 | 正确 | 不涉及 | 完整 | **完全一致（状态 A）**，保留刘彪权限与流式异步队列 |
| 10 | 供应链 3 项导出 | `SupplyChain::exportProductRank` / `exportSupplierRank` / `exportSupplierProductDetailRank` | 正确 | 不涉及 | 利润分摊防重 | 不涉及 | **完全一致（状态 A）** |
| 11 | 客户管理-检查客户导出 | `Client::exportCheckClientExcel` | 不涉及 | 保留停用来源/端口 | 不涉及 | 完整 | **完全一致（状态 A）** |
| 12 | 专项业绩导出 | 无独立导出入口 | 不适用 | 不适用 | 不适用 | 不适用 | 不适用（状态 E） |

---

## 第十三章：审核状态、JOIN 重复统计及历史关联风险

### 13.1 审核状态口径风险

| 位置 | 当前使用的审核条件 | 风险定性 |
|---|---|---|
| `Index::main()` 绩效月排行 | `status = '审核通过'` | **P0 失效**（100% 返回 0，因 `check_status=2` 历史/现存记录 `status` 均为 `'待审核'`） |
| `Index::main()` 顶部卡片 | 仅 `is_deleted = 0`（无 `check_status`） | **P0 混入**草稿/待审/失败订单 |
| `PersonOrderService::search()` | 仅 `is_deleted = 0`（无 `check_status`） | **P0 混入**草稿/待审/失败订单（+46 单） |
| `Products.php` 全部 8 处订单查询 | 仅 `is_deleted = 0`（无 `check_status`） | **P0 混入**草稿/待审/失败订单 |
| `Order` / `DataStatistics` / `SupplyChain` / `Achievement` / `SuccessClientOrderService` | `check_status = 2 AND is_deleted = 0` | **正确基准**（未混用删除权限中的从严遗留 `status` 保护逻辑） |

### 13.2 一对多 JOIN 重复统计风险

- **已安全防护的模块**：`Order::clientSearch()`（`EXISTS`）、`OrderExportService`（`EXISTS`）、`SupplyChainService` & `OrderProductProfitAllocationService`（主表 `o.profit` 按 `oi.total_price` 比例分摊，明细级 `qty` 聚合，不直接对主表 `o.money`/`o.profit` 重复 `SUM`）。
- **存在风险的模块**：`Products.php`（`ISS-017`）：主表 `o.product_name` 与 `crm_products.product_name` 文本 `LEFT JOIN`，一旦跨供应商存在同名产品将放大 `COUNT(*)`；且 `o.product_name` 含 `' 等'` 后缀的多明细订单（如本地 `id=117`/`143`/`242`）无法匹配产品表并遗漏后续明细。

### 13.3 历史孤儿与关联数据核查（只读发现，禁止清理）

- `crm_order_item` 存在 **223 条**孤儿记录（原订单已被物理删除），当前所有正确统计均采用 `INNER JOIN crm_client_order o ON o.id = oi.order_id WHERE o.check_status=2 AND o.is_deleted=0`，天然免疫孤儿污染。
- `crm_leads`（`status=1`）存在 **2 条** `inquiry_id` 为空、**2 条** `port_id` 为空记录，统计需做好空值兜底（归入“未填写/空端口”），不得用 `INNER JOIN` 丢弃。
- `crm_products` 有 **14 条** `is_deleted=1`、`crm_product_category` 有 **8 条** `is_deleted=1`，历史统计不得在 `LEFT JOIN` 后的 `WHERE` 中限制其 `is_deleted=0`。

---

## 第十四章：本地数据库只读实测及 SQL 对照结果

以下全部数据均通过本地 `crmneimao` 只读 SQL 实测取得（标注“实测”者均为真实库表结果，未写入任何数据）。

### 14.1 关键真实样本档案

1. **真实软删除有效订单样本**：`crm_client_order.id = 239`（`order_no = 202607291700405100`，`pr_user = 郭志华`，`team_name = 自己的团队11`，`money = 100,000.00`，`profit = 49,960.00`，`check_status = 2`，`status = '待审核'`，`is_deleted = 1`，`deleted_by = 1`，`deleted_at = 2026-12-25 11:02:30`）；关联 `crm_order_item.id = 774`（划线机 / 广东创科）、关联历史 `crm_shipping_apply` **1 条**、关联客户 `crm_leads.id = 105`（`issuccess = 1` 且已无其他有效通过订单）。
2. **真实已停用来源与端口样本**：`crm_inquiry.id = 24`（`测试询盘来源`，`status = 1`）、`crm_inquiry_port.id = 87`（`测试运营端口`，`status = 1`）；关联历史询盘 `crm_leads.id = 121`（`status = 1, pr_user = 郭志华`）及历史有效订单 `crm_client_order.id = 248`（`check_status = 2, is_deleted = 0, money = 10,000,000.00, profit = 9,899,790.00, order_time = 2026-11-01`）。

### 14.2 13 项核心统计指标独立 SQL 对照表（全量时间范围 / 特定场景实测）

| # | 验证指标 | 查询范围 / 条件 | 原有程序口径（实测值） | 独立对照标准 SQL 口径（实测值） | 差异值 | 差异原因 | 证据类型 | 需用户确认 |
|---|---|---|---|---|---|---|---|---|
| 1 | 有效订单总成交金额 | 全量、超管 | `Order/DataStatistics`: **¥88,083,000.00**；`PersonOrderService`: **¥115,395,200.00**；`Index::main`: **¥0.00** | `check_status=2 AND is_deleted=0`: **¥88,083,000.00**（含软删为 ¥88,183,000.00） | `PersonOrderSvc` **+¥27,312,200.00**；`Index::main` **-¥88,083,000.00** | `ISS-003` 漏 `check_status=2`；`ISS-001` 误用 `status='审核通过'` | 真实数据实测 | 否（明确缺陷） |
| 2 | 有效订单总利润 | 全量、超管 | `Order/DataStatistics`: **¥50,066,806.00**；`PersonOrderService`: **¥76,000,536.00** | `check_status=2 AND is_deleted=0`: **¥50,066,806.00**（含软删为 ¥50,116,766.00） | `PersonOrderSvc` **+¥25,933,730.00** | `ISS-003` 混入草稿/待审/失败订单 | 真实数据实测 | 否 |
| 3 | 有效成单数量 | 全量、超管 | `Order`: **153 单**；`PersonOrderService` / `Index::main` 卡片: **199 单** | `check_status=2 AND is_deleted=0`: **153 单**（含软删 154 单） | **+46 单** | `ISS-002` / `ISS-003` 缺失 `check_status=2` | 真实数据实测 | 否 |
| 4 | 询盘数量 | 全量、按组织/团队筛选 | `Order::clientSearch`(带 `org`/`team_name`): **0 条**；`DataStatistics`(非返单): **104 条**；`Operator`(非返单): **94 条** | `crm_leads WHERE status=1`: **104 条**（非返单 **94 条**） | `Order` **-104 条**；`DataStatistics` **+10 条公海** | `ISS-005` 误加 `oper_user IN`；`ISS-009` 漏 `l.status=1` | 真实数据实测 | `ISS-009` 需确认 |
| 5 | 成单率 | 全量、带 `org` 或 `source='竞价'` | `Order::clientSearch`: **0.00%**（分母=0） | 全量 `153/104 = 147.12%`；竞价 `4/63 = 6.35%` | **-6.35% / 归零** | `ISS-005` / `ISS-006` 导致分母归零 | 真实数据实测 | 否 |
| 6 | 利润率 | 全量、超管 | `Order`: **56.84%**；`PersonOrderService`: **65.86%** | `50,066,806 / 88,083,000 = 56.84%` | `PersonOrderSvc` **+9.02%** | `ISS-003` 混入高毛利待审/失败订单 | 真实数据实测 | 否 |
| 7 | 单个销售员业绩 | `pr_user = 郭志华`（含 1 笔软删单） | `Order`: **117 单 / ¥63,593,000 / 利润 ¥30,150,947**；`Index::main`: **0** | `check_status=2 AND is_deleted=0`: **117 单 / ¥63,593,000 / ¥30,150,947**（软删单 1 笔 ¥100,000 已剔除） | `Order` **0**；`Index::main` **-¥63,593,000** | `Order` 适配正确；`Index::main` 为 `ISS-001` | 真实数据实测 | 否 |
| 8 | 单个团队业绩 | `team_name = 齐心聚力` | `DataStatistics` 团队第1屏: **11 单 / ¥14,610,000 / 利润 ¥13,400,730** | `check_status=2 AND is_deleted=0`: **11 单 / ¥14,610,000 / ¥13,400,730**（未分摊基数） | **0（基础过滤一致）** | 订单软删适配正确；导出 Sheet2/3 存在协同分摊偏差（`ISS-012`） | 真实数据实测 | 否 |
| 9 | 单个已停用询盘来源历史询盘与业绩 | `id=24 测试询盘来源` (`status=1`) | `Order` 来源筛选询盘: **0 条**；`Products.php` 订单: **0 笔**；`DataStatistics` 运营第1屏: **1 条** | 历史询盘 **1 条**（`lead.id=121`）；历史有效订单 **1 笔 / ¥10,000,000 / 利润 ¥9,899,790**（`order.id=248`） | `Order` **-1 条**；`Products` **-¥10,000,000** | `ISS-006` / `ISS-004` / `ISS-011` | 真实数据实测 | 否 |
| 10 | 单个已停用运营端口历史询盘与业绩 | `id=87 测试运营端口` (`status=1`) | 控制面板运营汇总 & 三连屏第2/3屏 & `Products.php`: **0 条 / ¥0** | 历史询盘 **1 条**（`lead.id=121`）；历史有效订单 **1 笔 / ¥10,000,000**（`order.id=248`） | **-1 条 / -¥10,000,000（100% 丢失）** | `ISS-007` / `ISS-008` / `ISS-004` 依赖活跃 `admin` 端口白名单 | 真实数据实测 | 否 |
| 11 | 运营人员成交贡献 | 刘彪（`admin_id=317` 整 C 端）& 丁振明（`admin_id=312` 竞价） | `PersonOrderService`: 刘彪 **7 单 / ¥10,600,000**；丁振明 **4 单 / ¥11,011,000** | `check_status=2 AND is_deleted=0`: 刘彪 **6 单 / ¥10,500,000 / 利润 ¥1,127,440**；丁振明 **2 单 / ¥11,000 / 利润 ¥4,820** | 刘彪 **+1 单 / +¥100,000**；丁振明 **+2 单 / +¥11,000,000** | `ISS-003` 缺失 `check_status=2` | 真实数据实测 | 否 |
| 12 | 产品销售统计 | Top1 `划线机`（软删单 `id=239` 含 1 件划线机） | `SupplyChain`/`DataStatistics`: **销量 48 / 销售额 ¥34,621,000**；`Products.php`: 受白名单与 `check_status` 失真 | `crm_order_item JOIN valid order`: **销量 48 / ¥34,621,000**（软删单 1 件 ¥100,000 已正确剔除） | `SupplyChain` **0**；`Products.php` 严重失真 | `SupplyChain` 适配正确；`Products.php` 为 `ISS-004`/`017` | 真实数据实测 | 否 |
| 13 | 供应商销售统计 | Top1 `广东创科 (id=90)`（软删单 `id=239` 含 1 笔） | `SupplyChain`: **销量 48 / 销售额 ¥34,621,000** | `crm_order_item JOIN valid order`: **销量 48 / ¥34,621,000**（软删单 1 笔 ¥100,000 已正确剔除） | **0** | `SupplyChainService` 适配正确 | 真实数据实测 | 否 |
| 14 | 附：用户属性=`公司('0')` 页面 vs 导出 | `Order/exportindex`, `customer_type_flag='0'` | 页面 `clientSearch`: **153 单 / ¥88,083,000**；导出 `OrderExportService`: **19 单 / ¥12,621,000** | `customer_type_flag='0' AND check_status=2 AND is_deleted=0`: **19 单 / ¥12,621,000 / 利润 ¥2,701,981** | 页面多显 **+134 单 / +¥75,462,000** | `ISS-010` 页面 `array_filter` 误删 `'0'` | 真实数据实测 | 否 |

### 14.3 核心统计 SQL `EXPLAIN` 执行计划核验

| SQL 场景 | 命中索引 | `type` | 扫描行数 | 评估 |
|---|---|---|---|---|
| `Order::clientSearch`（`is_deleted=0, check_status=2, order_time BETWEEN`） | `idx_deleted_check_ordertime` | `range` | 2 | **优秀**，已有复合索引完全命中 |
| `SupplyChain::fetchRows`（`o` JOIN `oi`） | `o`: `idx_deleted_check_ordertime` (`Using index`)；`oi`: `idx_order` (`Using index`) | `range` + `ref` | 2 × 1 | **优秀**，覆盖索引直出 |
| `crm_leads`（`status=1 AND inquiry_id='24' AND FIND_IN_SET('87', port_id)`） | `NULL`（无可用索引） | `ALL` | 121 | 本地小表无感；线上数据增长后建议新增 `(status, inquiry_id, at_time)` 复合索引（P2 可选） |

---

## 第十五章：问题清单及严重程度分级

共定位 **18 个问题**（**P0：6 个、P1：7 个、P2：5 个**；按状态：**B 确认需改 13 个、C 需验证 2 个、D 需确认口径 3 个**）。以下逐项提供完整 16 要素：

### P0 级问题（6 个）

#### `ISS-001`（P0 / 状态 B）：业务员控制面板绩效月排行误用旧 `status = '审核通过'` 导致业绩全为 0
1. **问题编号**：`ISS-001`
2. **所属模块**：控制面板（业务员工作台）
3. **用户看到的页面**：登录后业务员控制面板 → 绩效月排行
4. **具体文件相对路径**：`application/admin/controller/Index.php`
5. **函数或方法名称**：`main()`
6. **准确代码行号**：L146–210（核心错误 L153、L177）
7. **实际错误代码片段**：
   ```php
   $wheretoday['status'] = '审核通过';
   $wheretoday['is_deleted'] = 0;
   ```
8. **产生错误的原因**：前期仅追加了 `is_deleted = 0`，未将废弃文本字段 `status = '审核通过'` 替换为 `check_status = 2`（且 L146–171 与 L173–210 存在冗余重复循环）。
9. **涉及的软删除类型**：审核通过订单软删除 + 审核状态口径分离
10. **影响的统计指标**：业务员月成交金额、月成交订单数、月成单转化率
11. **是否有本地数据实证**：**有**（`status='审核通过'` 命中 **0 单**；`check_status=2, is_deleted=0` 命中 **153 单 / ¥88,083,000**）
12. **对照 SQL 证据**：见第十四章 14.2 指标 #1、#7
13. **推荐修改方案**：移除 L146–171 重复循环，将 L177 改为 `$wheretoday['check_status'] = 2; $wheretoday['is_deleted'] = 0;`（时间字段是否由 `create_time` 统一为 `order_time` 见第二十章确认项）。
14. **修改可能影响的其他功能**：仅影响非超管/非运营/非产品总监用户的首页月排行。
15. **建议验证方式**：以普通业务员账号登录首页，对照当月有效订单核验排行金额与订单数。
16. **是否需要用户确认**：修复 `check_status = 2` 无需争议；时间基准（`order_time` vs `create_time`）建议一并确认。

#### `ISS-002`（P0 / 状态 B）：业务员控制面板顶部订单/成交客户卡片缺失 `check_status = 2`
1. **问题编号**：`ISS-002`
2. **所属模块**：控制面板（业务员工作台）
3. **用户看到的页面**：业务员控制面板顶部卡片（订单数、我的订单、成交客户）
4. **具体文件相对路径**：`application/admin/controller/Index.php`
5. **函数或方法名称**：`main()`
6. **准确代码行号**：L105、L110–111、L140
7. **实际错误代码片段**：
   ```php
   $whereOrder = [['is_deleted', '=', 0]];
   ```
8. **产生错误的原因**：仅排除软删订单，未限定 `check_status = 2`，导致草稿/待审核/审核失败订单均被计入。
9. **涉及的软删除类型**：审核通过订单软删除 + 审核状态分离
10. **影响的统计指标**：`orderCount`、`myOrderCount`、`clientCount_cj`
11. **是否有本地数据实证**：**有**（全量 199 单 vs 有效 153 单，多计 +46 单）
12. **对照 SQL 证据**：见第十四章 14.2 指标 #3
13. **推荐修改方案**：`$whereOrder` 增加 `['check_status', '=', 2]`。
14. **修改可能影响的其他功能**：仅影响业务员首页顶部 3 个数字卡片。
15. **建议验证方式**：对比业务员首页卡片数值与 `Order/personindex` 有效订单总数。
16. **是否需要用户确认**：否（明确缺陷）。

#### `ISS-003`（P0 / 状态 B）：运营管理 → 成交订单完全缺失 `check_status = 2` 过滤
1. **问题编号**：`ISS-003`
2. **所属模块**：运营管理
3. **用户看到的页面**：运营管理 → 成交订单（`Operator/order`）
4. **具体文件相对路径**：`application/admin/service/PersonOrderService.php`
5. **函数或方法名称**：`search()`
6. **准确代码行号**：L35–191（核心查询 L127–148）
7. **实际错误代码片段**：
   ```php
   $list = ClientOrder::where($where)->... // 仅隐含 is_deleted=0，未限定 check_status=2
   ```
8. **产生错误的原因**：查询直接依赖 `ClientOrder` 默认条件，遗漏了有效成交订单必须具备的 `check_status = 2`。
9. **涉及的软删除类型**：审核通过订单软删除 + 审核状态分离
10. **影响的统计指标**：运营成交订单列表、成交金额总计、利润总计、成单数量、成单率、利润率、运营人员成交贡献
11. **是否有本地数据实证**：**有**（全量多算 **+46 单 / +¥27,312,200 / +¥25,933,730**；丁振明多算 +2 单 / +¥11,000,000；刘彪多算 +1 单 / +¥100,000）
12. **对照 SQL 证据**：见第十四章 14.2 指标 #1、#2、#3、#6、#11
13. **推荐修改方案**：在 `PersonOrderService::search()` 中对 `$where` 强制追加 `['check_status', '=', 2]` 与显式 `['is_deleted', '=', 0]`（严格保留 `OperatorInquiryScopeService` 对刘彪 `admin_id=317` 的整 C 端权限）。
14. **修改可能影响的其他功能**：仅影响 `Operator/order` 页面列表与顶部汇总。
15. **建议验证方式**：分别使用超管、刘彪（317）、丁振明（312）登录 `Operator/order` 核对列表与顶部 6 项汇总。
16. **是否需要用户确认**：否（明确缺陷）。

#### `ISS-004`（P0 / 状态 B）：运营管理 → 产品分析（及产品总监首页）三重统计失真
1. **问题编号**：`ISS-004`
2. **所属模块**：运营管理 / 产品总监控制面板
3. **用户看到的页面**：运营管理 → 产品分析（`/admin/products/main`）
4. **具体文件相对路径**：`application/admin/controller/Products.php`
5. **函数或方法名称**：`main()`、`getOrderProdData()`、`productCategoryCount()`、`productCountryCount()`
6. **准确代码行号**：L612–660、L748–782、L900–984、L1100–1325
7. **实际错误代码片段**：
   ```php
   // 1) 8 处订单查询仅 where('o.is_deleted', 0)，缺失 where('o.check_status', 2)
   // 2) 全部方法强制按当前启用 admin 非空 inquiry_id + port_id 白名单过滤 leads 与 order
   // 3) LEFT JOIN crm_products p ON ... ->where('p.is_deleted', 0)->where('c.is_deleted', 0)
   ```
8. **产生错误的原因**：(a) 漏 `check_status = 2`；(b) 以当前运营绑定关系代替历史业务数据归属，导致停用端口与非活跃运营端口历史数据丢失；(c) 在 `LEFT JOIN` 后 `WHERE` 过滤维表软删字段导致历史数据被丢弃。
9. **涉及的软删除类型**：询盘来源软删除 + 运营端口软删除 + 审核通过订单软删除（+ 产品/分类软删除）
10. **影响的统计指标**：产品询盘量、产品成交量、产品分类统计、产品地区统计
11. **是否有本地数据实证**：**有**（有效订单丢失 **143/153 笔 / ¥77,422,000 [87.9%]**，含停用端口 `order.id=248`；同时混入 **+3 笔非通过订单 / +¥11,099,000**；有效询盘丢失 **37/104 条 [35.6%]** + `p.is_deleted=0` 另丢失 **11/104 条**）
12. **对照 SQL 证据**：见第十四章 14.2 指标 #9、#10、#12
13. **推荐修改方案**：(a) 全部 8 处订单查询统一加 `o.check_status = 2` 与 `o.is_deleted = 0`；(b) 仅普通运营账号按 `OperatorInquiryScopeService` 限定本人权限（保留刘彪整 C 端），超管/产品总监视角不再按当前活跃 `admin` 端口白名单过滤历史数据；(c) 移除 `WHERE p.is_deleted = 0` 与 `WHERE c.is_deleted = 0`（或移至仅新建下拉）。
14. **修改可能影响的其他功能**：同步修复产品总监（`group_id=13`）首页看板数据。
15. **建议验证方式**：以超管、产品总监（392）、刘彪（317）、普通运营分别访问 `/admin/products/main` 对照 SQL 验证。
16. **是否需要用户确认**：建议确认产品分析统计是否统一优先按 `crm_order_item` 明细表统计产品销量（联动 `ISS-017`）。

#### `ISS-005`（P0 / 状态 B）：订单列表/导出订单顶部询盘统计在组织/团队筛选时误加 `oper_user IN` 导致询盘归零
1. **问题编号**：`ISS-005`
2. **所属模块**：业绩订单（订单列表、导出订单）
3. **用户看到的页面**：业绩订单 → 订单列表 / 导出订单 → 顶部紫色汇总栏（询盘数量、成单率）
4. **具体文件相对路径**：`application/admin/controller/Order.php`
5. **函数或方法名称**：`clientSearch()`
6. **准确代码行号**：L4576–4585
7. **实际错误代码片段**：
   ```php
   $client_where[] = ['pr_user', 'in', $usernames];
   $client_where[] = ['oper_user', 'in', $usernames];
   ```
8. **产生错误的原因**：把业务员姓名集合 `$usernames` 同时施加到了 `crm_leads.oper_user` 上，而 `crm_leads.oper_user` 现网数据为空（且即便有值也属于运营人员而非业务团队成员）。
9. **涉及的软删除类型**：无直接软删除字段，但严重破坏核心顶部 6 项统计准确性
10. **影响的统计指标**：顶部“询盘数量”、“成单率”
11. **是否有本地数据实证**：**有**（`pr_user IN org` = **104**；`pr_user IN org AND oper_user IN org` = **0**，降幅 100%）
12. **对照 SQL 证据**：见第十四章 14.2 指标 #4、#5
13. **推荐修改方案**：删除 `$client_where[] = ['oper_user', 'in', $usernames];`，仅保留 `['pr_user', 'in', $usernames]`。
14. **修改可能影响的其他功能**：同步修复 `Order/index` 与 `Order/exportindex` 顶部汇总栏。
15. **建议验证方式**：选择任意团队或组织筛选，或以团队主管账号登录，验证顶部询盘数与成单率非零且与 SQL 一致。
16. **是否需要用户确认**：否（明确缺陷）。

#### `ISS-006`（P0 / 状态 B）：订单各子菜单及检查订单按来源筛选询盘误查已废弃字段 `kh_status`
1. **问题编号**：`ISS-006`
2. **所属模块**：业绩订单（6 个子菜单）、运营管理（成交订单）、客户管理（检查订单）
3. **用户看到的页面**：订单列表、我的订单、导出订单、待审核、审核失败、草稿、运营成交订单、检查订单 → 顶部汇总栏
4. **具体文件相对路径**：`application/admin/controller/Order.php`、`application/admin/service/PersonOrderService.php`、`application/admin/service/CheckOrderService.php`
5. **函数或方法名称**：`clientSearch()`、`personClientSearch()`、`draftClientSearch()`、`pendingClientSearch()`、`failedClientSearch()`、`PersonOrderService::search()`、`CheckOrderService::search()`
6. **准确代码行号**：`Order.php` L4587–4592、L4942–4947、L5169–5174、L6352–6357、L6576–6581；`PersonOrderService.php` L155–156；`CheckOrderService.php` L173
7. **实际错误代码片段**：
   ```php
   $kh_source = strtolower($keyword['source']);
   $client_where[] = ['kh_status', 'like', "%$kh_source%"];
   ```
8. **产生错误的原因**：渠道改造后 `crm_leads` 改存 `inquiry_id`（`crm_inquiry.id`），旧 `kh_status` 字段已全为空，但 7 处询盘汇总仍按 `kh_status LIKE` 查询。
9. **涉及的软删除类型**：询盘来源软删除（须支持按名称反查全量 `crm_inquiry`，**含 `status=1` 已停用来源**）
10. **影响的统计指标**：按来源筛选后的顶部“询盘数量”、“成单率”
11. **是否有本地数据实证**：**有**（全部 7 个来源 `kh_status LIKE` 均为 **0**；按 `inquiry_id` 反查为：竞价 63、抖音 12、C端 4、返单 10、闲鱼 3、B2B 9、已停用`测试询盘来源` 1）
12. **对照 SQL 证据**：见第十四章 14.2 指标 #5、#9
13. **推荐修改方案**：新增公共查询辅助（不加 `status=0`），按 `crm_inquiry.inquiry_name = $source` 反查 `id` 集合后以 `['inquiry_id', 'in', $inquiryIds]` 过滤 `crm_leads`（若需兼容极早期老数据可用 `inquiry_id IN (...) OR kh_status LIKE ...`）。
14. **修改可能影响的其他功能**：全部 8 个订单相关筛选页顶部询盘与成单率。
15. **建议验证方式**：在订单列表分别按“竞价”“C端”“测试询盘来源（已停用）”筛选，核对顶部询盘数量与 SQL 一致。
16. **是否需要用户确认**：否（明确缺陷）。

---

### P1 级问题（7 个）

#### `ISS-007`（P1 / 状态 B）：控制面板运营询盘汇总、询盘产品汇总与交叉明细依赖当前活跃运营端口白名单
- **位置**：`application/admin/controller/Operator.php` → `getYyLeadsSubQuery()` (L766–870)、`getPanelData()` `oper_prod` (L1170–1273)、`getProdAll()` (L1296–1388)、`getCrossData()` (L1449–1612)
- **原因与影响**：强依赖当前启用 `admin` 非空 `inquiry_id + port_id`，导致停用端口（`id=87`）历史询盘 `lead.id=121` 与未绑定活跃运营的端口历史询盘全部丢失（本地实测丢 **37/104 条，35.6%**），且遗漏刘彪 C 端空端口。
- **推荐方案**：超管/全局运营汇总直接以 `crm_leads`（`status=1`，排除返单）为主表，左连接全量 `crm_inquiry`/`crm_inquiry_port`（不加 `status=0`），对无当前绑定运营的已停用/历史端口归类至“已停用/历史未分配端口”分组并保留原端口名称；普通运营账号沿用 `OperatorInquiryScopeService` 权限。

#### `ISS-008`（P1 / 状态 B）：两个统计入口“运营询盘汇总表”第二/三屏及导出无法下钻展示已停用端口历史数据
- **位置**：`application/admin/controller/DataStatistics.php` (L2833–2968, L3530–3611) & `application/admin/controller/Operator.php` (L6389–6535, L5737–5819) → `getOperationInquiryStaffData()`、`getOperationInquiryPortData()`、`collectOperationInquiryExportData()`
- **原因与影响**：第一屏能正确统计停用来源（`测试询盘来源 = 1`），但第二屏（运营人员）与第三屏（端口明细）仅遍历当前 `admin.inquiry_id / port_id`；因停用端口须先解绑运营账号，点击停用来源后第二屏返回 0 条、无法下钻第三屏查看 `测试运营端口 (id=87)` 历史数据，导出 Sheet 2/3 同口径遗漏。
- **推荐方案**：第二屏若某来源存在无当前活跃运营承接的历史询盘，追加虚拟分组行“历史已停用/未分配端口”（保留全部历史询盘计数），点击该行可在第三屏直接按 `crm_leads.port_id` 关联全量 `crm_inquiry_port` 展示已停用端口原名及历史询盘数（标注 `（已停用）`），导出同步对齐。

#### `ISS-009`（P1 / 状态 D）：`DataStatistics` 与 `Operator` 询盘三连屏基础查询口径分叉（公海 `status=2` 线索是否计入）
- **位置**：`application/admin/controller/DataStatistics.php` `buildInquirySummaryClientBaseQuery()` (L1992–2016) vs `application/admin/controller/Operator.php` `buildInquirySummaryClientBaseQuery()` (L3983–4035)
- **原因与影响**：`DataStatistics` 检查 `crm_leads` 不存在的 `is_delete` 列且**未过滤 `l.status = 1`**，把本地 **10 条公海线索（`status = 2`）**计入询盘汇总（非返单总量 104 vs `Operator` 94，差 +10 条），影响业务员业绩表、团队业绩表、业务询盘、运营询盘、询盘产品全部 5 张报表。
- **推荐方案**：需用户确认业务口径（详见第二十章）：公海客户（`status=2`）历史产生的询盘是否应计入询盘总数？确认后统一两侧 `buildInquirySummaryClientBaseQuery()` 口径（仅保留有意设计的组织权限范围差异）。

#### `ISS-010`（P1 / 状态 B）：无回调 `array_filter($keyword)` 静默丢弃 `'0'` 筛选值，导致页面与导出严重不一致
- **位置**：`application/admin/controller/Order.php` (L4494, L4901, L6147)、`application/admin/service/PersonOrderService.php` (L51)、`application/admin/service/CheckOrderService.php` (L89)
- **原因与影响**：`customer_type_flag = '0'`（公司）及 `min_money/min_profit/min_margin_rate = '0'` 被 PHP `array_filter` 误判 falsy 剔除；而 `OrderExportService::normalizeKeyword()` (L368) 正确保留 `'0'`。本地实测：筛选“公司”时，页面展示 **153 单 / ¥88,083,000**，导出的 Excel 仅 **19 单 / ¥12,621,000**（相差 134 单 / ¥75,462,000）。
- **推荐方案**：将 `array_filter($keyword)` 替换为 `array_filter($keyword, function ($v) { return $v !== '' && $v !== null; })`。

#### `ISS-011`（P1 / 状态 B）：业绩订单、运营成交订单、检查订单的历史筛选下拉遗漏现有渠道及已停用渠道/端口
- **位置**：`application/admin/controller/Order.php` (L496 等 7 处)、`application/admin/controller/Operator.php` `order()` (L543–556)、`application/admin/service/CheckOrderService.php` `getFilterOptions()` (L43–44)
- **原因与影响**：(a) `Order` 7 页面来源下拉读废弃表 `crm_client_status`（缺 `闲鱼` 50 单 ¥25,260,000、`B2B` 38 单 ¥31,441,000、`测试询盘来源` 1 单 ¥10,000,000）；(b) `Operator/order` 与 `CheckOrderService` 仅查 `status = 0`，历史筛选无法选中已停用来源/端口。
- **推荐方案**：在 `CrmInquiry`、`CrmInquiryPort` Model 新增 `listAllForFilter()`（启用排前、已停用排后并展示 `名称（已停用）`，提交值仍为原 `inquiry_name` / `port_name` 以精准匹配 `o.source` / `o.source_port`），不改动新建表单的 `listEnabledNames()`（新建仍禁止选停用项）。

#### `ISS-012`（P1 / 状态 B）：团队业绩表 Excel 导出 Sheet 2/3 未分摊协同人利润，与三连屏页面不一致
- **位置**：`application/admin/controller/DataStatistics.php` `collectTeamPerformanceExportData()` (L1280–1345)
- **原因与影响**：页面第 2/3 屏及导出 Sheet 1 均调用 `BusinessPerformanceSplitService` 分摊协同人利润，但导出 Sheet 2（团队成员）与 Sheet 3（成员明细）直接 `SUM(profit) GROUP BY team_name, pr_user`；本地有 **98 笔**有效协同人订单，导出数字与页面展示不符。
- **推荐方案**：导出 Sheet 2/3 复用 `BusinessPerformanceSplitService` 聚合逻辑，确保与三连屏页面逐行一致。

#### `ISS-013`（P1 / 状态 D）：业务人员业绩表页脚总计包含排除名单用户，与明细行之和不平
- **位置**：`application/admin/controller/DataStatistics.php` `getPerformanceData()` (L128–130, L170–175, L250–252)
- **原因与影响**：`summary.total_profit / total_money` 在剔除 `getPerformanceExcludeUsernames()`（含 `郭志华` 等）之前统计，而列表行与 `summary.total_order_count / total_inquiry_count` 在剔除之后汇总，导致页脚利润总额与上方行相加不等（本地差 ¥30,150,947.00）。
- **推荐方案**：列入第二十章请用户确认：页脚合计应仅汇总“当前可见明细行”，还是特意保留“公司全量口径（含隐藏账号）”？

---

### P2 级问题（5 个）

- **`ISS-014`（P2 / 状态 D）**：`OrderRecycleService::deleteOrder()` 软删除订单后不改变 `crm_leads.issuccess`。本地实测 `crm_leads.id=105`（关联软删订单 `id=239`）已无有效通过订单但仍显示在“成交客户”列表中（0 单 / ¥0.00，全库共 21 条此类客户）。需用户确认是否保持原样（不自动改写客户表）。
- **`ISS-015`（P2 / 状态 B）**：`application/admin/view/order/index.html` (L953–959) 与 `exportindex.html` (L1468–1470) 的 `resetForm()` 仅清空表单值，未重新加载表格和顶部 6 项汇总（`exportindex.html` 且缺 `layui.form.render('select')`），易导致界面残留旧统计。
- **`ISS-016`（P2 / 状态 B）**：(1) 三连屏询盘来源/端口明细及导出对 `status=1` 渠道/端口未统一标注 `（已停用）`（建议与 `getTotalInquiryStats` 对齐）；(2) `Operator::getTotalInquiryStats()` (L1844 vs L1870) 当渠道有配置端口时，空 `port_id` 历史询盘计入渠道总数但未列入端口子项（建议追加“未指定端口”子项）。
- **`ISS-017`（P2 / 状态 C）**：`Products.php` (L753–782, L937–984, L1163–1325) 仅在 `o.product_name` 为空时读取 `crm_order_item`，导致本地多明细订单 `id=117`（主表 `'划线机 等'`，5 条明细）全部漏算，且同名产品 `LEFT JOIN` 存在重复计数风险。建议第二阶段在确认 `ISS-004` 改造方案时一并切换为以 `crm_order_item` 明细为主统计源。
- **`ISS-018`（P2 / 状态 C）**：(1) `Operator.php` 中遗留的 `public` 并行方法（`getPerformanceData` L1958 等）已不再被当前前端调用，建议核实后委托给 `DataStatistics` 防止误调；(2) `crm_leads` 在按 `(status, inquiry_id, at_time)` 聚合时为全表扫描（`type=ALL`），可作为非阻断索引优化建议供用户评估。

---

## 第十六章：第二阶段建议修改方案（坚持最小改动原则）

1. **不新造统计框架**：完全复用现有 `Order`、`DataStatistics`、`Operator`、`SupplyChainService`、`OrderProductProfitAllocationService`、`BusinessPerformanceSplitService`、`OperatorInquiryScopeService`。
2. **分批精准修复**：
   - **批次 1（P0 止血）**：
     - `Index.php`：`main()` 顶部卡片与绩效月排行统一改为 `check_status = 2 AND is_deleted = 0`，删除重复死循环。
     - `PersonOrderService.php`：`search()` 强制 `check_status = 2 AND is_deleted = 0`，修复 `array_filter` 与来源询盘 `inquiry_id` 查询（原封保留刘彪整 C 端权限）。
     - `Order.php` + `CheckOrderService.php`：移除 `clientSearch()` 中错误的 `oper_user IN`；7 处来源询盘统计统一改按全量 `crm_inquiry.id` 匹配 `crm_leads.inquiry_id`；修复 `array_filter` 保留 `'0'`。
     - `Products.php`：8 处订单查询全部补 `o.check_status = 2`；超管/产品总监视角解除活跃 `admin` 端口白名单限制（普通运营走 `OperatorInquiryScopeService`）；移除 `WHERE p.is_deleted=0 / c.is_deleted=0`；按用户确认口径统一优先统计 `crm_order_item`。
   - **批次 2（P1 历史基础配置软删完整适配 & 导出一致性）**：
     - `CrmInquiry.php` / `CrmInquiryPort.php`：新增 `listAllForFilter()`（启用在前，停用在后并带 `（已停用）` 标签，原名作 `value`），供 `Order` 7 页面、`Operator/order`、`CheckOrderService` 历史筛选下拉使用（新建表单保持 `listEnabledNames()` 不变）。
     - `Operator.php` & `DataStatistics.php`：修复控制面板运营询盘/产品/交叉表与两入口“运营询盘汇总表”第 2/3 屏及导出，确保已停用解绑端口的历史询盘可下钻、可展示（标 `（已停用）`）、可导出；修复 `DataStatistics::collectTeamPerformanceExportData()` Sheet 2/3 协同人利润分摊。
     - 按用户确认结果，统一 `DataStatistics` 与 `Operator` 询盘 `l.status = 1` 口径（`ISS-009`）及业务员业绩表页脚汇总口径（`ISS-013`）。
   - **批次 3（P2 体验与边界收口）**：
     - `view/order/index.html`、`exportindex.html` 修复 `resetForm()` 自动重载；三连屏及导出统一 `（已停用）` 展示；`getTotalInquiryStats` 补充空端口兜底项。

---

## 第十七章：第二阶段预计修改文件清单

严格遵循最小改动原则：

| 统计项 | 预计数量 | 明细说明 |
|---|---:|---|
| 新增生产文件 | **0 个** | 不新建独立统计框架，方法下沉至现有 Model / Service |
| 修改生产文件 | **13 个** | 见下表 |
| 新增测试文件 | **1 个** | `tests/stats_soft_delete_regression_test.php`（第二阶段本地自动化验收脚本） |
| 修改测试文件 | **0 个** | 不改动现有历史测试脚本 |
| 数据库结构调整 | **不需要** | 三项软删除字段均已就位 |
| 数据库索引调整 | **可选 1 条（P2 非阻断）** | 仅提供待审核 SQL，由用户自行决定是否手动执行 |
| Redis 缓存策略调整 | **不需要** | 无统计业务 Redis 缓存 |
| 重启 Worker | **不需要** | `export_operator_worker.php` 与 `conflict_worker.php` 无改动 |
| 清理模板缓存 / OPcache | **建议执行** | 上线后清理 `runtime/temp/` 模板缓存并重载 PHP-FPM/OPcache |

**预计修改的 13 个生产文件明细**：
1. `application/admin/controller/Index.php`（`main()`：`ISS-001`、`ISS-002`）
2. `application/admin/controller/Order.php`（`clientSearch`/`personClientSearch`/`collaboratorClientSearch`/`pendingClientSearch`/`failedClientSearch`/`draftClientSearch` + 7 处下拉：`ISS-005`、`ISS-006`、`ISS-010`、`ISS-011`）
3. `application/admin/service/PersonOrderService.php`（`search()`：`ISS-003`、`ISS-006`、`ISS-010`）
4. `application/admin/service/CheckOrderService.php`（`getFilterOptions()`、`search()`：`ISS-006`、`ISS-010`、`ISS-011`）
5. `application/admin/controller/Products.php`（`main`/`getOrderProdData`/`productCategoryCount`/`productCountryCount`：`ISS-004`、`ISS-017`）
6. `application/admin/controller/Operator.php`（`order()` 下拉、`getYyLeadsSubQuery`/`oper_prod`/`getProdAll`/`getCrossData`、运营询盘第 2/3 屏与导出、`getTotalInquiryStats`：`ISS-007`、`ISS-008`、`ISS-011`、`ISS-016`）
7. `application/admin/controller/DataStatistics.php`（运营询盘第 2/3 屏与导出、团队业绩导出 Sheet 2/3、按确认调整 `buildInquirySummaryClientBaseQuery` 与 `getPerformanceData` 页脚：`ISS-008`、`ISS-009`、`ISS-012`、`ISS-013`、`ISS-016`）
8. `application/admin/model/CrmInquiry.php`（新增 `listAllForFilter()` 及 `findIdsByName()`：`ISS-006`、`ISS-011`）
9. `application/admin/model/CrmInquiryPort.php`（新增 `listAllForFilter()`：`ISS-011`）
10. `application/admin/view/order/index.html`（`resetForm()` + 来源停用标签展示：`ISS-011`、`ISS-015`）
11. `application/admin/view/order/exportindex.html`（`resetForm()` + `layui.form.render('select')` + 来源停用标签展示：`ISS-011`、`ISS-015`）
12. `application/admin/view/operator/order.html`（历史筛选下拉支持展示 `（已停用）`：`ISS-011`）
13. `application/admin/view/client/check_order.html`（历史筛选下拉支持展示 `（已停用）`：`ISS-011`）

**明确保持原样、不修改的核心文件**：`OrderRecycleService.php`、`OrderExportService.php`、`OperatorInquiryScopeService.php`、`OperatorInquiryExportService.php`、`SupplyChain.php`、`SupplyChainService.php`、`WangchunAchievementService.php`、`AutumnBattleService.php`、`OrderProfitAchievementService.php`、`OrderProductProfitAllocationService.php`、`BusinessPerformanceSplitService.php`、`SuccessClientOrderService.php`、`ClientOrderService.php`、`ClientFollowService.php`、`ShippingApplyService.php`、`HistoryOrder.php`、`InquiryChannelStatusService.php`、`Order - 最重要的一次备份副本.php`。

**可选 P2 待审核索引 SQL（第一阶段严禁执行，供用户评估后手动执行）**：
```sql
-- 可选优化：消除 crm_leads 按状态+来源+时间聚合的全表扫描（仅建议，非阻断）
ALTER TABLE `crm_leads` ADD INDEX `idx_status_inquiry_attime` (`status`, `inquiry_id`, `at_time`);
```

---

## 第十八章：第二阶段测试及验收方案（仅设计，本阶段未执行）

| 场景 | 测试前置与操作 | 强制验收断言 |
|---|---|---|
| **场景 A：审核通过订单软删除** | 选取 1 笔有效订单（如 ¥100,000 / 利润 ¥20,000，含多条明细），由超管/郭海波执行软删除 | 1. 订单列表/运营成交订单/产品分析/业绩看板/控制面板/两入口三连屏/供应链：成交金额 -¥100,000、利润 -¥20,000、成单数 -1；2. 询盘数量**不变**；3. 成单率、利润率按公式重算；4. 正常 Excel 导出不含该单；5. 订单回收可见该单；6. 历史发货申请详情仍可正常追溯。 |
| **场景 B：回收订单恢复** | 在订单回收页面恢复场景 A 订单 | 所有页面（含 36 分屏、看板、订单列表、运营成交订单、产品分析、供应链）及 Excel 导出数值**100% 恢复至软删除前**（验证无残留缓存）。 |
| **场景 C：询盘来源软删除** | 选取存在历史询盘与有效订单的来源执行停用（`status=1`） | 1. 新建客户/订单不可选该来源；2. 订单列表/控制面板/两入口三连屏/产品分析中历史询盘数与有效成交额**不变**；3. 历史报表与导出正确显示原名称并标`（已停用）`；4. 历史筛选器仍可按该来源筛选。 |
| **场景 D：运营端口软删除** | 解绑并停用存在历史询盘与有效订单的运营端口（`status=1`） | 1. 新建业务不可选该端口；2. 控制面板运营汇总、两入口运营询盘第 1/2/3 屏、产品分析、导出中历史询盘与有效业绩**100% 保留**且可下钻识别原端口名；3. 普通运营与刘彪权限无回归。 |
| **场景 E：一单多产品明细** | 使用 2 条/5 条明细的有效订单（如本地 `id=117`/`143`/`242`） | 订单主表维度金额/利润/笔数**不重复累加**；产品明细维度销量合计=5、分摊利润之和等于订单主表实收 `profit`；`Products/main` 不漏算后续明细。 |
| **场景 F：多角色权限与脱敏** | 分别使用 `admin(1)`、财务郭海波`(393)`、普通业务员、团队主管、产品经理、产品总监叶诗龙`(392)`、普通运营丁振明`(312)`、刘彪`(317)`、扩展检查权限账号 | 1. 数据范围严格符合各自权限；2. 刘彪可见整个 C 端（含空端口），普通运营空端口仍返回空；3. 手机号与客户名数字脱敏在页面与导出均无回归；4. 订单回收权限仅限原授权账号。 |
| **场景 G：时间范围与查询筛选** | 遍历今天/昨天/本周/本月/本年/跨月/跨年自定义 + 业务员/团队/来源/端口/产品/供应商/`customer_type_flag='0'` + 重置 + 翻页 + 导出 | 页面列表、顶部 6 项汇总与 Excel 导出数据**完全一致**；点击重置后列表与汇总同步恢复默认。 |
| **场景 H：零值与异常历史数据** | 无询盘时间段、无订单时间段、0 金额、NULL 字段、空 `inquiry_id`/`port_id`、已删产品/分类、孤儿明细、历史 `status='待审核'` | 无除零异常、无 PHP Notice/Warning、无 SQL 报错、历史有效数据不被误杀。 |

---

## 第十九章：上线顺序、风险及安全回退方案

1. **推荐上线顺序**：
   - 第一步：本地按第二阶段修改清单实施改动，跑通 8 大场景（A–H）回归测试与独立 SQL 对照（误差必须为 `0.00`）。
   - 第二步：线上发布前备份修改涉及的 13 个文件（Git tag/分支快照），业务低峰期发布代码。
   - 第三步：清理 `runtime/temp/` 模板缓存并重载 PHP-FPM/OPcache（无需停 MySQL/Redis/Worker）。
   - 第四步：以只读方式在生产抽检核心 6 个页面（控制面板、数据统计管理、订单列表、运营成交订单、产品分析、供应链）与 SQL 基线比对。
2. **主要风险及缓解**：
   - `Products.php` 改为全量统计并补 `check_status=2` 后，页面数值变化幅度大（修复历史严重漏算与误算），上线前需提前通知产品总监与运营负责人。
   - `Index::main()` 修复后业务员首页排行从 0 恢复为真实数字，需提前知会业务团队。
3. **安全回退方案**：本次改造**不修改数据库表结构与历史业务数据、不改 Redis 协议**，若发现任何异常，仅需 `git revert` 对应代码提交并清理 `runtime/temp/` 即可在 1 分钟内无损回退。

---

## 第二十章：必须由用户确认的业务口径

在进入第二阶段代码修改前，请用户明确确认以下 **6 项业务口径**：

| 序号 | 待确认问题 | 现状差异 | 建议方案（推荐） |
|---|---|---|---|
| **Q1** | **公海客户（`crm_leads.status = 2`）是否计入“业务/运营/产品询盘汇总”及“业绩表成单率分母”？**（`ISS-009`） | 入口一（`Operator`）排除了公海（`status = 1`，94 条）；入口二（`DataStatistics`）包含公海（104 条，多 10 条） | **建议统一为 `status = 1`（或明确业务上“历史曾进来的询盘即使掉入公海也算询盘”则两边统一包含 `status IN (1, 2)`）**，请拍板以消除两入口不一致 |
| **Q2** | **业务员控制面板（`Index::main()`）绩效月排行的时间基准字段**（`ISS-001`） | 旧代码按 `create_time` 统计本月；全站其他业绩报表（`Order`/`DataStatistics`/`Achievement`）均按 `order_time`（成交时间）统计 | **建议统一按 `order_time`（成交时间）**，与全站业绩看板口径一致 |
| **Q3** | **业务人员业绩表页脚合计是否应排除“隐藏考核名单（`范文清/郭志华/付淑雅`等）”？**（`ISS-013`） | 当前页脚总利润/成交额**包含**隐藏名单，但明细行与订单/询盘合计**排除**隐藏名单，导致表格上下不平 | **建议页脚合计与可见明细行保持一致（均排除隐藏名单）**；若管理层需要看公司全量总额，可单独标注“全公司含排除账号” |
| **Q4** | **历史统计筛选下拉（订单列表/运营成交订单/检查订单）如何展示已停用的询盘来源与运营端口？**（`ISS-011`、`ISS-016`） | 当前订单页读旧表缺渠道，运营/检查订单仅显启用项 | **建议：所有“历史统计/查询筛选”下拉展示全部来源/端口，启用项排前、已停用项排后并标注 `（已停用）`；所有“新建客户/新建订单”表单继续禁止选择已停用项** |
| **Q5** | **订单列表高级查询中按订单专属维度（供应商、成交金额/利润范围、客户性质/用户属性）筛选时，顶部“询盘数量”与“成单率”分母如何处理？** | 现有逻辑保持询盘按时间+业务员+团队+组织+来源筛选，不受供应商/金额范围影响 | **建议保持现有分母规则不变**（避免无业务意义的硬关联），可按需在前端加简短提示说明 |
| **Q6** | **审核通过订单被软删除后，若该客户已无任何其他有效审核通过订单，客户主表 `crm_leads.issuccess` 是否保持现状不自动联动改回 `-1`？**（`ISS-014`） | 本地已软删订单 `id=239` 对应客户 `id=105` 仍为 `issuccess=1`（显示 0 单/¥0） | **建议本专项保持现状不自动回写 `crm_leads.issuccess`**（避免误影响公海流转规则），后续如需联动可另行评估；且严格不批量修改现有 21 条历史客户 |

---

## 第二十一章：第一阶段执行边界及最终结论

### 21.1 第一阶段执行边界自查

- [x] 全程仅执行代码读取、全项目只读检索、Git 只读检查、本地 MySQL 只读查询与 `EXPLAIN`、本地 Redis `INFO`/`SCAN`/`TYPE`/`TTL` 只读核验。
- [x] 未修改任何现有 PHP / HTML / JS / CSS / 配置 / 测试脚本 / 已有分析报告。
- [x] 未执行任何数据库写操作（`INSERT`/`UPDATE`/`DELETE`/`ALTER` 等），未修改任何 Redis 数据，未连接或操作线上环境。
- [x] 未执行任何破坏性 Git 命令或提交/推送操作。
- [x] 唯一新增文件为本报告：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\内贸CRM_全站统计准确性与软删除适配_第一阶段只读分析报告.md`。

### 21.2 最终结论

本次全站只读核查表明：前期订单软删除改造在**业绩看板（旺春/常规/秋季战役）、供应链分析、订单列表主查询、订单导出、产品利润分摊、客户有效成交汇总及历史发货追溯**等核心模块已正确落地（**24 项核心链路状态 A，无需改动**）；但全站仍存在 **18 项统计准确性与软删除适配问题（P0 6 项、P1 7 项、P2 5 项）**，尤其集中在 **业务员控制面板、运营成交订单、产品分析看板、订单顶部询盘/来源筛选、`array_filter` 丢 `'0'` 致页导不一致、以及已停用运营端口历史询盘丢失**。

第二阶段仅需修改 **13 个现有生产文件**（新增生产文件 0 个、无需表结构变更）即可在最小改动范围内彻底闭环全部问题。现第一阶段工作已全部结束，等待用户审核本报告并确认第二十章业务口径后再行启动第二阶段代码修改。
