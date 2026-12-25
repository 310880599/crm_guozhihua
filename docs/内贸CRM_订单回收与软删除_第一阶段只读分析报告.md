# 内贸 CRM「业绩订单 → 订单回收」软删除与回收站功能 — 第一阶段只读分析报告

> **分析范围与约束声明**  
> 本阶段严格遵循只读原则：未修改任何现有代码、配置文件、数据库结构或业务数据；未执行任何 `ALTER / UPDATE / DELETE / INSERT`；未执行任何提交、推送或部署操作。报告内容基于工作区源码静态审计与本地 MySQL 只读元数据/聚合核查，不含任何数据库密码、真实手机号或客户隐私信息。

---

## 1. 环境与仓库基线核实

| 核查项 | 核实结果 |
|---|---|
| 工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 当前 Git 分支 | `master`（跟踪 `github3/master`） |
| 当前 `HEAD` 提交 | `21660d1fc52d35f76946ff5fec9b7d9da4c16af7`（`运营管理的我的数据和产品分析，刘彪数据的单独处理`） |
| 远程仓库 | `github`（`yugong-crm-guonei.git`）、`github3`（`crm_guozhihua.git`）、`origin`（`final-version-of-crm.git`） |
| 项目归属确认 | **内贸版豫工 CRM**（`application/admin/controller/Common.php:13-18` `ORG` 含 `豫工`；数据库名 `crmneimao`） |
| 本地 MySQL 版本与模式 | MySQL `5.7.26`，`sql_mode = STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION` |
| 本地 PHP CLI 版本 | PHP `7.4.3nts` |

---

## 2. 订单删除入口全量审计

经全仓库检索 `crm_client_order` / `crm_order_item`、`->delete(`、`DELETE FROM`、`Order/del`、`deleteDraft`、定时任务及所有订单视图模板，现存订单删除入口清点如下。

### 2.1 后端与脚本级删除执行入口（共 3 处生产有效入口 + 1 处备份副本）

| 编号 | 文件路径 | 函数 / 位置 | 行号 | 当前行为 | 权限校验现状 | 风险与绕过点 |
|---|---|---|---|---|---|---|
| **B1** | `application/admin/controller/Order.php` | `Order::del()` | `3707-3763` | 事务内先物理删除 `crm_order_item`（L3747），再物理删除 `crm_client_order`（L3749） | 仅调用 `OrderService::canManageAllOrders()`（L3714）或校验 `pr_user`/`at_user == session('username')`（L3722-3732） | **极高危（详见 2.3）**：未校验 `check_status`/`status`；放行 `gid=13/15`；普通员工可直接 POST 删自己已审核通过订单；无 `isPost()` 校验；无 `auth_rule` 拦截；无发货关联阻断；无操作日志 |
| **B2** | `application/admin/controller/Order.php` | `Order::deleteDraft()` | `5845-5875` | 事务内物理删除草稿的 `crm_order_item`（L5867）和 `crm_client_order`（L5868） | 校验登录态 `aid > 0`、`check_status === 0` 且 `pr_user_id === $aid`（L5862） | 未校验 `isPost()`；若草稿也纳入软删除，此入口目前直接物理删除会绕过回收站；若草稿不进回收站，则需明确口径并补审计/防误删 |
| **B3** | `public/cron/clear_order_drafts.php` | 宝塔定时任务主循环 | `39-63` | 每批 500 条物理删除 `check_status = 0` 且 `COALESCE(ut_time, create_time) < cutoff` 的草稿及明细（L53-54） | 命令行脚本（无登录态） | **绕过软删除高危点**：脚本未过滤 `is_deleted = 0`，若后续将草稿软删除保留在主表，定时任务会把回收站中的已软删除草稿直接物理清除 |
| *（非运行）* | `application/admin/controller/Order - 最重要的一次备份副本.php` | 旧版 `del()` | `1734-1765` | 旧版物理删除代码 | 历史备份文件 | 文件名含中文与空格，不被 ThinkPHP 路由直接调度，仅需知晓存在、避免误改或误判 |

> **核实说明**：
> - 全项目**不存在**订单批量删除接口（`delAll`/`delBatch`）、Model 层软/硬删除或直接 `DELETE FROM crm_client_order` 原生 SQL。
> - `Order::add()`（L1631）、`Order::edit()`（L2924）、`Order::autosaveDraft()`（L5830）中对 `crm_order_item` 的 `delete()` 属于“先删后插”重建订单明细，并非删除订单；但必须确保**对已软删除（`is_deleted=1`）订单禁止执行 `edit` / `autosaveDraft` / `submitDraft` / `add(草稿转正)`**。

### 2.2 前端触发删除入口（共 7 处触发点，分布在 6 个模板）

| 编号 | 模板文件路径 | 按钮 / 弹窗位置 | 前端显隐条件 | 请求接口与方式 |
|---|---|---|---|---|
| **F1** | `application/admin/view/order/index.html` | L593（行操作 `lay-event="del"`） | L591：`session('aid') eq 1 OR session('gid') eq 13 OR session('gid') eq 15` | L779：`$.post("{:url('del')}", { id })` |
| **F2** | `application/admin/view/order/exportindex.html` | L646（底部浮层 `data-action="del"`） | L644：`session('aid') eq 1 OR session('gid') eq 13 OR session('gid') eq 15` | L677：`$.post("{:url('del')}", { id })` |
| **F3** | `application/admin/view/order/exportindex.html` | L656（行操作 `lay-event="del"`） | L654：`session('aid') eq 1 OR session('gid') eq 13 OR session('gid') eq 15` | L677：`$.post("{:url('del')}", { id })` |
| **F4** | `application/admin/view/order/personindex.html` | L609（行操作 `lay-event="del"`） | L608：`session('aid') eq 1` | L915：`$.post("{:url('del')}", { id })` |
| **F5** | `application/admin/view/order/collabindex.html` | L555（行操作 `lay-event="del"`） | L554：`session('aid') eq 1` | L688：`$.post("{:url('del')}", { id })` |
| **F6** | `application/admin/view/order/failedindex.html` | L508（行操作 `lay-event="del"`） | L507：`session('aid') eq 1 OR session('gid') eq 15` | L594：`$.post("{:url('del')}", { id })` |
| **F7** | `application/admin/view/order/draftindex.html` & `application/admin/view/order/add.html` | `draftindex.html:556`（行操作 `删除草稿`）与 `add.html:1529`（新建页草稿三选一弹窗 `删除草稿`） | 本人草稿可见（无角色限制） | `draftindex.html:706` / `add.html:1541`：`$.post("{:url('deleteDraft')}", { id })` |

> 另核实：`pendingindex.html`（待审核订单）、`operator/order.html`（运营成交订单）、`client/check_order.html`（检查订单）均无订单删除按钮。

### 2.3 现行删除链路的权限绕过与安全缺陷汇总

1. **`Order::del()` 完全没有检查订单审核状态**：L3715-3718 仅查询了 `id, pr_user, at_user`，既没查 `check_status` 也没查 `status`。任何普通业务员只要构造 POST/GET `/admin/order/del?id=xxx`，即可**直接绕过前端隐藏按钮，物理删除自己负责或创建的“已审核通过”订单**。
2. **`OrderService::canManageAllOrders()` 权限过宽**（`application/admin/service/OrderService.php:27-40`）：
   - 现行代码：`return $aid === 1 || $username === 'admin' || in_array($gid, [13, 15], true);`
   - 导致 **产品总监（`group_id = 13`，叶诗龙 `admin_id = 392`）** 以及 **财务专员整组（`group_id = 15`）** 均拥有全量删单权限，违反“已审核通过订单仅 admin 和郭海波可删、不得按财务整组放权”的规则。
3. **`Common::initialize()` 未拦截 `Order/del` 与 `Order/deleteDraft`**（`application/admin/controller/Common.php:55-66`）：`auth_rule` 中不存在这两条路由记录，`$this->HrefId` 为空时直接跳过节点鉴权，因此所有权限控制必须完全依靠服务端业务代码自闭环校验。
4. **缺少 `isPost()` 校验与事务行锁**：`Order::del()` 和 `Order::deleteDraft()` 均接受 GET 参数，且未对目标订单加 `FOR UPDATE` 行锁，并发删除或重复删除时缺少幂等与状态一致性保护。

---

## 3. 权限身份核验与“已审核通过”判定口径

### 3.1 本地数据库关键账号与角色组核对结果

通过只读查询 `admin` 与 `auth_group` 表核实：

| `admin_id` | `username` | `group_id` | 角色组名称（`auth_group.title`） | `is_open` | `org` | 权限核查结论 |
|---|---|---|---|---|---|---|
| `1` | `admin` | `1` | 超级管理员 | `1` | `,豫工,` | 确认：超级管理员，拥有已审核单软删、回收站管理与永久删除权限 |
| `393` | `郭海波` | `15` | 财务专员 | `1` | `,豫工,` | **已确认**：本地库中确为 `admin_id = 393`、`group_id = 15`、启用状态 `is_open = 1`；且是 `group_id = 15` 目前唯一账号 |
| `392` | `叶诗龙` | `13` | 产品总监 | `1` | `,豫工,` | **需回收删单权限**：目前通过 `gid = 13` 拥有 `Order/index` 与 `Order/exportindex` 删除按钮和 `Order::del()` 权限，二阶段必须收回其对已审核订单的删除权 |

> **关键约束与上线前强核对项**：
> - 虽然本地库中 `group_id = 15` 当前只有郭海波 1 人，但**禁止**使用 `group_id === 15` 作为“可删除已审核订单”的判定条件（防止线上已存在或未来新增其他财务专员时越权）。服务端必须严格按 **`admin_id` 白名单** 判定，并实时校验 `admin.is_open === 1`（参考 `PhonePrivacyService::currentIdentity()` 模式）。
> - **上线前阻断核对项**：必须在**生产数据库**只读核验 `SELECT admin_id, username, group_id, is_open FROM admin WHERE username = '郭海波' OR admin_id = 393`，确认生产环境郭海波的 `admin_id` 与本地导出一致为 `393`（若生产 ID 不同，以生产库实际 ID 为准或支持配置化白名单）。

### 3.2 “已审核通过”的准确判定条件（`check_status` vs `status` 实测重大发现）

对本地 `crm_client_order`（共 199 条记录）按 `(check_status, status)` 分组统计，结果如下：

| `check_status` | `status` | 订单数 | 最早 `create_time` | 最晚 `create_time` | 说明 |
|---|---|---|---|---|---|
| `0` | `草稿` | 18 | `2026-02-04 15:53:05` | `2026-12-18 14:17:36` | 订单草稿 |
| `1` | `待审核` | 10 | `2025-12-19 14:36:19` | `2026-11-02 16:16:23` | 待审核订单 |
| **`2`** | **`待审核`** | **153** | `2025-12-29 09:24:52` | `2026-12-14 14:41:33` | **全部 153 条已审核通过订单的 `status` 均停留在 `待审核`！** |
| `3` | `待审核` | 18 | `2026-03-12 14:53:32` | `2026-11-02 16:16:27` | 全部审核失败订单的 `status` 也停留在 `待审核` |

**代码根因定位**：
1. `Order::doPassOrder()`（`application/admin/controller/Order.php:3907-3915`）审核通过时仅 `update(['check_status' => 2, 'audit_user_id' => ..., 'audit_time' => ..., 'audit_remark' => '审核通过'])`，**未更新 `status` 列**。
2. `OrderService::rejectPendingOrder()`（`application/admin/service/OrderService.php:2076-2084`）审核拒绝时仅 `update(['check_status' => 3, ...])`，**未更新 `status` 列**。
3. 全站核心订单列表（`clientSearch`、`personClientSearch`、`collaboratorClientSearch`）、导出（`OrderExportService`）、检查订单（`CheckOrderService`）、发货申请（`ShippingApplyService`）、数据统计与战报（`DataStatistics`、`Operator`、`SupplyChainService`、`OrderProfitAchievementService`、`OrderProductProfitAllocationService`、`AutumnBattleService`、`WangchunAchievementService`）**全部统一使用 `check_status = 2`** 判断已审核通过。
4. 仅有两处历史遗留代码仍使用 `status = '审核通过'`：
   - 遗留审核方法 `Order::shenhe()`（`Order.php:4239`）：只改 `status = '审核通过'`，不改 `check_status`（且前端按钮已被注释）。
   - 首页看板 `Index::main()`（`Index.php:140, 176`）：统计月成交金额与单数时仍用 `$wheretoday['status'] = '审核通过'`（导致在纯 `check_status=2` 口径下统计为 0，属既有历史债，本次只补 `is_deleted = 0` 不擅自改其既有统计口径，以免扩大变更面）。

**最终判定规则建议**：
- **业务查询/展示口径**：权威字段为 `check_status`（`0=草稿、1=待审核、2=审核通过、3=审核失败`）。
- **删除权限防御口径（从严并集，防历史脏数据绕过）**：
  ```php
  // 只要满足任一“已审核通过”特征，即视为已审核通过订单，仅允许 admin(1) 与 郭海波(393) 删除
  isApprovedOrder($order) :=
      ((int)($order['check_status'] ?? 0) === 2)
      || (trim((string)($order['status'] ?? '')) === '审核通过')
      || (trim((string)($order['status'] ?? '')) === '3');
  ```

### 3.3 未审核订单（`check_status` ∈ `{0, 1, 3}`）现行删除规则与收口方案

| 订单状态 | 前端现状 | 后端现状 | 第二阶段建议（严格不扩大权限） |
|---|---|---|---|
| **草稿（`check_status = 0`）** | `draftindex.html:556`、`add.html:1529` 调 `Order/deleteDraft`，仅对本人草稿可见 | `Order::deleteDraft()`（L5862）仅允许 `check_status === 0 && pr_user_id === $aid` | 保持原规则：**仅本人（`pr_user_id === $aid`）与超管 `admin(1)` 可删**；需业务确认草稿是否进回收站（详见第 10 节待确认事项） |
| **待审核（`check_status = 1`）** | `pendingindex.html` **无删除按钮** | `Order::del()` 未拦截 `check_status = 1`，实际放行 `canManageAllOrders` 与 `pr_user`/`at_user` | 不在待审核页新增按钮；后端收紧为**仅超管 `admin(1)`、郭海波（`393`）**，或按业务确认是否保留原 `pr_user`/`at_user` 撤回删除权限；明确移除 `gid=13`（叶诗龙）和整组 `gid=15` |
| **审核失败（`check_status = 3`）** | `failedindex.html:507-509` 仅对 `aid==1 OR gid==15` 显示删除按钮 | `Order::del()` 实际放行 `canManageAllOrders` 与 `pr_user`/`at_user` | 前端改为仅 `aid==1` 与 `aid==393`（郭海波）可见；后端同步收口，**不放行 `gid=13` 及财务整组**；是否保留 `pr_user`/`at_user` 通过接口删本人失败单需在实施前确认（默认保持与按钮一致的最小权限最稳妥） |
| **已审核通过（`check_status = 2` 或遗留 `status='审核通过'/'3'`）** | `index.html:591` / `exportindex.html:644,654` 放行 `aid==1/gid==13/gid==15`；`personindex.html:608` / `collabindex.html:554` 仅放行 `aid==1` | `Order::del()` 未检状态，放行 `aid==1/admin/gid==13/15` 及 `pr_user`/`at_user` | **前后端统一收口为仅 `admin(admin_id=1)` 与 `郭海波(admin_id=393)` 可执行软删除**；`index.html`、`exportindex.html` 立即移除 `gid==13` 和整组 `gid==15` 的删除按钮显示 |

---

## 4. 订单全部读取入口清单与软删除过滤策略

经全仓库逐文件核查，共梳理出 **29 个文件 / 50+ 处** 读取 `crm_client_order` 或通过 `crm_order_item` 关联订单的入口，逐项判定策略如下。

### 4.1 必须排除已软删除订单（追加 `is_deleted = 0`）的入口

| 业务模块 | 文件路径 | 方法 / 位置 | 行号 | 处理说明 |
|---|---|---|---|---|
| 业绩订单列表 & 汇总 | `application/admin/controller/Order.php` | `clientSearch()` / `getSum()` | `4368`, `4489` | 列表及合计金额/利润/成单数必须加 `is_deleted = 0` |
| 订单筛选历史下拉 | `application/admin/controller/Order.php` | `index()` 查 `crm_order_item` 产品/供应商去重 | `516`, `541` | 建议 `JOIN crm_client_order o` 并加 `o.is_deleted = 0`（或作为次要清理） |
| 导出订单（列表+流式导出） | `application/admin/service/OrderExportService.php` | `buildBaseQuery()`、`filterVisibleOrderIdsForAdmin()` | `592-595`, `717-734` | 导出查询必须加 `o.is_deleted = 0`；`getOrderItems` 正常入口也排除已软删除订单 |
| 我的订单 | `application/admin/controller/Order.php` | `personClientSearch()`、`personClientSearchOld()` | `4626`, `4715` | 加 `is_deleted = 0` |
| 协同人订单 | `application/admin/controller/Order.php` | `collaboratorClientSearch()` | `5925` | 加 `is_deleted = 0` |
| 待审核订单 & 审核操作 | `application/admin/controller/Order.php`、`OrderService.php` | `pendingClientSearch()`、`doPassOrder()`、`shenhe()`、`rejectPendingOrder()` | `Order.php:3861,4221,6104`; `OrderService.php:2061` | 列表排除 `is_deleted=0`；**审批通过/拒绝操作必须禁止操作已软删除订单** |
| 审核失败订单 & 提醒角标 | `application/admin/controller/Order.php`、`OrderService.php` | `failedClientSearch()`、`resubmitIndex()`、`auditInfo()`、`getFailedOrderReminderSummary()` | `Order.php:4059,4170,6326,6352`; `OrderService.php:2213` | 软删除失败单后，列表、重提、审核原因及**顶部铃铛/侧栏红点提醒必须同步排除** |
| 订单草稿 & 自动保存/提审 | `application/admin/controller/Order.php` | `draftClientSearch()`、`submitDraft()`、`findUserDraftId()`、`getLatestDraft()`、`autosaveDraft()`、`add()` 草稿转正 | `1322,1588,1605,4942,5067,5109,5325,5347,5539,5580,5689,5798` | 严禁已软删除草稿被自动恢复弹窗拉出、被自动保存覆写或被提交转正 |
| 订单编辑 & 上传合同附件 | `application/admin/controller/Order.php` | `edit()`（POST/GET）、`uploadContractAttachment()` | `2332,2459,2557,2889,2960,6982` | **禁止对已软删除订单执行编辑或上传附件** |
| 返单判定 & 订单写跟进 | `application/admin/controller/Order.php`、`OrderService.php` | `checkReturnOrderRule()`、`resolveOrderClientForFollow()`、`resolvePendingOrderClientForFollow()`、`checkClientHasApprovedOrderByAnyPhone()` | `Order.php:2213`; `OrderService.php:368,455,707` | 已软删除订单不再触发强制返单，也不允许从正常列表发起写跟进 |
| 订单 Model（运营成交单/检查订单复用） | `application/admin/model/ClientOrder.php`、`PersonOrderService.php` | `paginatePersonSearch()`、`aggregateStatsByWhere()`、`sumMoneyByWhere()`、`sumProfitByWhere()` | `ClientOrder.php:25,53,81,90`; `PersonOrderService.php:176` | 在 `ClientOrder` 各查询方法统一追加 `o.is_deleted = 0`（一次覆盖运营成交订单与检查订单） |
| 检查订单权限与跟进校验 | `application/admin/service/CheckOrderService.php`、`ClientFollowService.php` | `CheckOrderService` 订单校验、`ClientFollowService` 关联校验 | `CheckOrderService.php:76,963,1035,1155`; `ClientFollowService.php:684` | 加 `is_deleted = 0` |
| 客户详情历史订单 & 成交客户聚合 | `ClientOrderService.php`、`SuccessClientOrderService.php`、`model/Client.php`、`HistoryOrder.php` | 客户历史单/属性/利润排序/成交筛选/来源单引用 | `ClientOrderService.php:37,158`; `SuccessClientOrderService.php:24,50,237,352,464`; `model/Client.php:1133,1153`; `HistoryOrder.php:143` | 全部追加 `is_deleted = 0`（避免软删除订单计入客户累计利润、影响客户属性或作为历史补录来源） |
| 数据统计 / 业绩分析 | `application/admin/controller/DataStatistics.php` | 订单统计、排行、导出、产品分析等全部查询 | `116,298,331,957,3666,3894` | 全部追加 `is_deleted = 0`（含 `o.is_deleted = 0`） |
| 运营数据 / 个人业绩 | `application/admin/controller/Operator.php` | 订单汇总、团队业绩、产品分析、明细核对 | `971,2011,2155,2188,2288,2901,5324` | 全部追加 `is_deleted = 0` |
| 供应链 & 利润分摊 | `SupplyChainService.php`、`OrderProductProfitAllocationService.php` | `fetchRows()`、`fetchDetailRows()`、`buildBaseQuery()` | `SupplyChainService.php:467,702`; `OrderProductProfitAllocationService.php:205` | 全部追加 `o.is_deleted = 0` |
| 战报 / 业绩大屏 | `OrderProfitAchievementService.php`、`AutumnBattleService.php`、`WangchunAchievementService.php` | 利润聚合与变更指纹摘要查询 | `OrderProfitAchievementService.php:34`; `AutumnBattleService.php:149,182,283`; `WangchunAchievementService.php:390,427` | 全部追加 `o.is_deleted = 0`（注意指纹查询同步过滤后，软删除/恢复订单才会自动刷新战报缓存！） |
| 产品销售统计 | `application/admin/controller/Products.php` | 产品/分类销量统计 | `748,763,935,956,1159,1184,1272,1294` | 全部追加 `o.is_deleted = 0` |
| 首页控制面板 | `application/admin/controller/Index.php` | `main()` 订单数、成交数、月业绩统计 | `96,97,126,141,153,178,186` | 全部追加 `is_deleted = 0` |
| 发货申请（新建/选单/草稿保存/提交/驳回编辑/替代授权） | `application/admin/service/ShippingApplyService.php` | `getSelectableOrders()`、`saveDraft()`、`assertOrderAccessible()`、`validateOrderForApply()`、`lockOrderForShippingSubmit()`、`saveRejectedEdit()`、替代授权 | `203,685,1414,1430,2758,3807,4201,8204` | **选单查询加 `o.is_deleted = 0`；`validateOrderForApply()` 强校验 `(int)($order['is_deleted'] ?? 0) === 0`**，防止任何新建/编辑/提交发货流程引用回收站订单 |

### 4.2 应保留历史可见性或采用受控访问的入口

| 业务模块 | 文件路径 | 方法 / 行号 | 处理策略与理由 |
|---|---|---|---|
| **历史发货申请列表与详情** | `application/admin/service/ShippingApplyService.php` | `getApplyDetailForView()`（`L11990-12080`）及发货列表查询 | **保留完全可追溯**：发货申请主表/明细/轮次快照均为独立快照存储，不依赖 `crm_client_order.is_deleted=0`，软删除订单不影响历史发货申请的列表展示、详情查看、审批记录与抄送查阅 |
| **发货轮次快照历史回填脚本** | `application/admin/service/ShippingApplyRoundBackfillService.php` | `L997`, `L1203` | **保留不排除 `is_deleted`**：历史数据审计与快照核对工具需能够追溯原订单 |
| **订单详情页** | `application/admin/controller/Order.php` | `details()`（`L3452-3701`） | 正常 `Order/details` 应拒绝访问 `is_deleted=1` 的订单（防普通用户猜测 ID 越权看已删单）；回收站提供独立受控只读详情入口（如 `Order/recycleDetails`），仅向具备回收站查看权限的账号开放，并保留 `PhonePrivacyService::maskOrderRow()` 脱敏与“已移入回收站”只读标识 |
| **合同附件预览与共享引用检测** | `Order.php:7038`、`OrderContractAttachmentService.php:702` | `serveContractAttachment()`、`isStorageKeyReferencedByOtherOrders()` | ① `serveContractAttachment()`：对 `is_deleted=1` 的订单，仅允许具备回收站查看权限的账号预览，阻止普通业务员继续下载已删单合同；② **`isStorageKeyReferencedByOtherOrders()` 绝不能加 `is_deleted = 0`**，防止其他订单清理临时附件时误删仍被回收站订单引用的物理文件！ |
| **历史审核通知** | `application/admin/controller/Index.php` | `getNotifications()`（`L530,540`）、`main()`（`L269+`） | 历史审核通知保留可查（表内有 `order_no` 快照），若点击跳转详情发现订单已软删则提示“该订单已移入订单回收”；恢复订单时不重发通知 |
| **脱敏归属辅助读取** | `application/admin/service/PhonePrivacyService.php` | `loadOrderOwnerRow()`（`L1203`）、`loadOrderOwnerMap()`（`L1677`） | 作为权限归属兜底读取，保持不过滤 `is_deleted`（但调用方如 `HistoryOrder::add()` 须在业务层校验 `is_deleted === 0`） |
| **订单回收页（新增）** | `Order::recycleindex()` / `OrderRecycleService` | 第二阶段新增 | **仅查询 `is_deleted = 1` 的订单**，与正常列表完全互斥 |

---

## 5. 关联表、外键、附件文件与永久删除阻断设计

### 5.1 关联表与外键数据库实测核对

通过 `information_schema.KEY_COLUMN_USAGE`、`REFERENTIAL_CONSTRAINTS`、`SHOW CREATE TABLE` 及只读统计核查：

| 表名 | 关联字段 | 外键约束 | 本地行数 / 关联订单数 | 孤儿数据现状 | 软删除影响 | 永久删除影响 |
|---|---|---|---|---|---|---|
| `crm_order_item` | `order_id` → `crm_client_order.id` | **`fk_item_order` (`ON DELETE CASCADE`, `ON UPDATE CASCADE`)** | 411 行 / 390 个订单 | **存在 223 条孤儿明细**（order_id 288~807 无对应主单，属历史导库/关外键残留） | 无破坏，明细完整保留，恢复即刻可用 | **外键级联物理删除该订单所有明细**，若被发货明细引用则导致 `order_item_id` 断链 |
| `crm_shipping_apply` | `order_id`、`order_no` | 无物理外键 | 11 行（正常 8 + 已软删 3）/ 9 个订单 | 0 条孤儿 | **无破坏**，历史发货申请照常展示与追溯；新选单被屏蔽 | **严重破坏**：`order_id` 悬空，丢失原订单追溯链 |
| `crm_shipping_apply_item` | `order_id`、`order_item_id` | 无物理外键 | 12 行 | 存在 1 条孤儿 `order_item_id` | 无破坏 | **严重破坏**：`order_id` 与 `order_item_id` 双重断链，已申请数量核对与原产品回溯失效 |
| `crm_shipping_apply_round_snapshot` | 经 `shipping_apply_id` 间接关联，JSON 内含 `order_item_id` | 无物理外键 | 4 行 | — | 无破坏 | 破坏不可变快照与原订单的对账闭环 |
| `crm_shipping_approval_task` / `log` / `cc` | 经 `shipping_apply_id` 间接关联 | 无物理外键 | 12 / 27 / 0 行 | — | 无破坏 | 间接关联的发货审批链路失去源订单 |
| `crm_shipping_pm_substitute` | `shipping_apply_id`、`order_item_id` | 无物理外键 | 1 行 | — | 无破坏 | `order_item_id` 悬空，替代授权追溯断链 |
| `crm_order_reject_history` | `order_id` | 无物理外键 | 16 行 / 16 个订单 | 0 条孤儿 | **完整保留**，恢复后仍可查看历次审核拒绝原因 | 随订单物理删除一并清理，或提前归档摘要到操作日志 |
| `crm_order_notifications` | `order_id`、`order_no` | 无物理外键 | 544 行 / 187 个订单 | 存在 8 条孤儿记录 | 保留历史通知；恢复时不重发 | 建议置 `is_deleted = 1`（软删通知）而非留悬空未读提醒 |
| `crm_leads` | 经 `contact` 关联客户（曾更新 `issuccess=1`） | 无物理外键 | — | — | 不自动改回 `issuccess=-1`（与现行 `Order::del()` L3745 一致，避免误伤同客户其他订单或手工成交申请） | 同左，不联动修改客户成交态 |

### 5.2 附件与凭证文件行为核查

| 附件字段 | 存储位置 | 现行删除行为 | 软删除策略 | 永久删除策略 |
|---|---|---|---|---|
| `contract_attachments`（本地 9 单非空） | 私有目录 `runtime/storage/contract_attachments/`（`OrderContractAttachmentService.php:257`） | 现行 `Order::del()` 不删物理文件 | **严禁删除物理文件**；保留 JSON 元数据确保恢复后可预览下载 | 数据库事务提交成功后，可选调用 `isStorageKeyReferencedByOtherOrders($key, $id)` 确认无任何其他订单引用后再 `@unlink`，或首期保守保留文件仅删库记录并在日志留痕 |
| `wechat_receipt_image`（本地 158 单非空） | 公网上传目录（URL JSON 数组） | 现行 `Order::del()` 不删物理文件 | **严禁删除物理文件** | 首期建议**不物理删除公网图片**（避免多单共用图片或日志追溯失效），如需清理可后续由离线巡检任务处理 |
| `inquiry_assign_image`（本地 156 单非空） | 公网上传目录（URL JSON 数组） | 现行 `Order::del()` 不删物理文件 | **严禁删除物理文件** | 同上 |

### 5.3 永久删除可执行阻断条件设计（Fail-Closed）

永久删除入口（建议 `Order/forceDelete`，仅接受 `POST`）必须在 **数据库事务内对目标订单加行锁（`lock(true)`）** 后，按序通过全部检查，任一项不满足即回滚并拒绝：

1. **身份强门禁**：实时查库校验当前登录人必须为 `admin_id === 1 && username === 'admin' && is_open === 1`（严禁放行郭海波、`group_id=13/15` 或其他任何账号）。
2. **两段式回收站门禁**：必须满足订单存在且 `(int)$order['is_deleted'] === 1`；禁止对正常态（`is_deleted = 0`）订单直接发起永久删除。
3. **发货关联绝对阻断（硬阻断，不可绕过）**：
   - 检查 1：`SELECT COUNT(*) FROM crm_shipping_apply WHERE order_id = :id`（**故意不加 `is_deleted = 0`**，即只要存在任何正常或已软删除的历史发货申请，一律阻断！）；
   - 检查 2：`SELECT COUNT(*) FROM crm_shipping_apply_item WHERE order_id = :id`；
   - 检查 3：先取该订单全部 `crm_order_item.id`（设为 `$itemIds`），若非空则再查 `crm_shipping_apply_item WHERE order_item_id IN ($itemIds)` 与 `crm_shipping_pm_substitute WHERE order_item_id IN ($itemIds)`；
   - 任一计数 `> 0` 即阻断，返回可读提示：`"该订单存在关联发货申请/历史发货记录（共 X 条），为保障发货业务可追溯，禁止永久删除"`。
4. **二次输入确认防误触**：前端弹窗强制输入目标 `order_no`（或确认词）+ 可选填写删除说明，后端校验提交的 `confirm_order_no === $order['order_no']`。
5. **（待确认增强阻断）已审核通过订单永久删除策略**：对于 `check_status = 2`（已审核通过）但无发货申请的订单，建议由业务拍板二选一：① 允许超管二次确认后永久删除并写全量摘要日志；或 ② 默认禁止永久删除已审核通过订单（仅允许永久删除草稿/待审核/审核失败单）。
6. **执行与留痕**：通过全部阻断后，事务内按顺序：`crm_order_notifications` 软删（`is_deleted=1`）→ `crm_order_reject_history` 清理 → `crm_order_item` 删除 → `crm_client_order` 删除 → 同事务写入 `crm_operation_log`（保存脱敏后的核心业务摘要与删除原因）。

---

## 6. 「订单回收」菜单链路核查与右侧仍显示控制面板的根因

### 6.1 菜单与路由现状核实

只读查询 `auth_rule` 表（`id = 307` 及其子项）：

| `id` | `pid` | `title` | `href` | `menustatus` | `authopen` | `status` | `sort` | 当前已授权 `auth_group` |
|---|---|---|---|---|---|---|---|---|
| `307` | `0` | 业绩订单 | `Order` | `1` | `0` | `1` | `4` | 1,10,11,13,14,15,17,18,19,21,22 |
| `386` | `307` | **订单回收** | **`Order/recycleindex`** | `1` | `0` | `1` | `57` | **无任何角色组（空）** |

实测验证：
- ThinkPHP `url('admin/Order/recycleindex')` 生成 URL 为 `/admin/order/recycleindex.html`。
- `application/admin/controller/Order.php` 中**不存在** `recycleindex()` 方法（`method_exists(Order, 'recycleindex') === false`），但继承了 `Common::_empty()`（`method_exists(Order, '_empty') === true`）。
- 模板文件 `application/admin/view/order/recycleindex.html` **不存在**。

### 6.2 为什么点击「订单回收」后右侧仍显示控制面板

结合源码完整追踪请求与前端 Tab 生命周期：

1. **菜单渲染与 Tab 创建**：`Index::index()`（`application/admin/controller/Index.php:29-56`）将 `auth_rule` 组装为 `$menus`；由于 `aid == 1` 跳过 `in_array($vv['id'], $this->adminRules)`，仅超级管理员可在左侧看到「订单回收」。点击后，`public/static/admin/js/navbar.js:145-158` → `public/static/admin/js/index.js:58-60` → `public/static/admin/js/tab.js:125` 在右侧选项卡容器内新建 Tab 并加载 `<iframe src="/admin/order/recycleindex.html">`。
2. **后端空操作回退**：ThinkPHP 路由分发 `thinkphp/library/think/route/dispatch/Module.php:104-124` 发现 `Order::recycleindex()` 不存在，自动命中 `elseif (is_callable([$instance, '_empty']))`，执行 `Common::_empty()`（`application/admin/controller/Common.php:209-212`）：
   ```php
   public function _empty()
   {
       return $this->error('空操作，返回上次访问页面中...');
   }
   ```
3. **错误页 `history.back(-1)` 回跳 / 权限未授与默认主页停留**：
   - `Jump::error()`（`thinkphp/library/traits/controller/Jump.php:76-99`）在 `$url === null` 时默认赋值 `$url = 'javascript:history.back(-1);'`、`$wait = 3`，渲染 `thinkphp/tpl/dispatch_jump.tpl:38-45`。
   - 当新创建的 `<iframe>` 加载完成后，3 秒倒计时结束执行 `history.back(-1)`（由于新 iframe 无自身浏览历史，会回退联合会话历史或无法正常展示目标页）；另外，若非 `aid=1` 用户直接访问，会在 `Common::initialize()`（`Common.php:55-66`）命中 `auth_rule.id=386` 被拦截返回 `您无此操作权限` 并同样触发 `history.back(-1)`；而在刷新首页或未触发有效页面渲染时，右侧 `.admin-nav-card` 默认激活项始终为 `<li class="layui-this">控制面板</li>` 与 `<iframe id="main-iframe" src="{:url($main)}">`（`application/admin/view/index/index.html:152-160`）。
   - 同时注意 `public/static/admin/js/tab.js:103-119` 限制最多同时打开 8 个 Tab（超过 8 个时直接弹窗提示并 `return`，不会切换出新页面，右侧也会停留在原页面/控制面板）。

### 6.3 最小修复路径

1. **Controller 层**：在 `application/admin/controller/Order.php` 新增 `public function recycleindex()`（GET 渲染模板，POST 转发至 `OrderRecycleService::search()` 返回 Layui 表格 JSON）；配套新增 `recycleDetails()`、`restore()`、`forceDelete()`，严格做到 Controller 仅参数校验与转发、业务逻辑全部下沉至 `OrderRecycleService`。
2. **View 层**：新增 `application/admin/view/order/recycleindex.html`（沿用现有订单列表 Layui 风格，支持按订单号/客户名/联系方式/负责人/原审核状态/删除时间筛选，行操作提供查看详情、恢复、永久删除（仅超管显隐））。
3. **权限与菜单节点对齐**：
   - 对于超级管理员（`aid = 1`）：无需改动 `auth_group` 即可直接打开 `/admin/order/recycleindex.html`。
   - 对于郭海波（`admin_id = 393`）或其他需要访问回收页的角色：**切忌仅靠给 `group_id = 15` 勾选 `386` 就默认放行全部操作**。建议：
     - 菜单访问：参照 `Common::shouldBypassOrderExportChildAuth()`（`Common.php:188-206`）的模式，明确决定哪些账号/角色可见「订单回收」菜单（若仅允许 `admin(1)` 与 `郭海波(393)` 访问回收页，可在 `Index::index()` 与 `Common::initialize()` 中精确控制或为 `386` 配置独立策略，并在 `OrderRecycleService` 内部对**列表查询、详情查看、恢复、永久删除**四大接口做独立的服务端权限校验）；
     - 配套子接口（`recycleDetails` / `restore` / `forceDelete`）：因不在 `auth_rule` 中，`Common::initialize()` 不会自动拦截，**必须**在 Service 层强制执行身份与操作权限校验（Fail-Closed）。

---

## 7. 权限体系、脱敏规范与操作日志设计

### 7.1 `PhonePrivacyService` 脱敏规则核查与复用方案

核查 `application/admin/service/PhonePrivacyService.php`：
- **完整手机号特权白名单**（L14）：`const FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395];`
- **订单明文查看判定**（`canViewFullOrderPhoneForIdentity()`，L239-256）：
  1. 首先实时查 `admin` 表核验当前登录账号有效且 `is_open === 1`、`username` 与 Session 一致；
  2. 若 `admin_id` 在 `[1, 395]` 内，允许看明文；
  3. 否则**仅当 `(int)$orderRow['pr_user_id'] === $currentAdminId`** 才允许看明文；
  4. **特别注意**：`admin_id = 393`（郭海波）**不在**完整手机号白名单中！因此郭海波在「订单回收」列表及详情页查看非本人负责订单时，必须与其他非白名单用户一样展示脱敏后的手机号及脱敏后的客户名称数字！
- **复用要求**：
  - 回收列表接口返回数据前必须调用 `PhonePrivacyService::maskOrderList($rows)`；
  - 回收只读详情页必须调用 `PhonePrivacyService::maskOrderRow($order)` 并下发 `canViewFullPhone`；
  - 回收列表按 `contact` / `cname` 搜索时遵守现行隐私口径（不得通过回收页反向枚举泄露他人完整手机号）；
  - HTTP 响应保持 `Common::initialize()`（L43-46）的 `Cache-Control: private, no-store, no-cache, must-revalidate`。

### 7.2 订单回收站服务端权限矩阵设计

| 操作 | 路由（建议） | HTTP 方法 | 允许操作人（服务端实时查库核验 `is_open=1`） | 数据可见/操作范围 | 核心校验 |
|---|---|---|---|---|---|
| 软删除（已审核通过单） | `Order/del` | `POST` | **仅 `admin_id === 1` 或 `admin_id === 393`（郭海波）** | 全量已审核通过且 `is_deleted = 0` 订单 | 事务行锁；已删幂等提示；不删附件；写日志 |
| 软删除（未审核单） | `Order/del` / `Order/deleteDraft` | `POST` | 保持原规则不扩大（草稿：本人 + 超管；待审核/审核失败：超管 + 郭海波，是否含本人待确认） | 仅对应未审核且 `is_deleted = 0` 订单 | 事务行锁；禁止越权删已审单；写日志 |
| 回收列表查看 | `Order/recycleindex`（POST） | `POST` | 超级管理员 `admin(1)`、郭海波（`393`）（普通员工是否可见本人已删单见第 10 节待确认） | 超管与郭海波看全量 `is_deleted = 1`（若开放给员工则严格限定 `pr_user_id === $aid`） | 仅查 `is_deleted = 1`；强制 `PhonePrivacyService::maskOrderList` |
| 回收订单详情查看 | `Order/recycleDetails` | `GET` | 与回收列表权限一致 | 仅允许查看自己有回收列表权限的 `is_deleted = 1` 订单 | 只读展示，无保存按钮；强制 `PhonePrivacyService::maskOrderRow` |
| 恢复订单 | `Order/restore` | `POST` | **超管 `admin(1)`、郭海波（`393`）**（若开放普通员工看回收站，普通员工原则上**不可恢复已审核通过单**，未审核单需确认） | 仅 `is_deleted = 1` 订单；**已审核通过单仅超管与郭海波可恢复** | 事务行锁；仅置 `is_deleted=0, deleted_by=NULL, deleted_at=NULL, delete_reason=NULL`；**原样保留 `order_no`、`pr_user`、`check_status`、`audit_*`、明细及拒绝历史；不自动重审、不重发通知**；写日志 |
| 永久删除 | `Order/forceDelete` | `POST` | **仅超级管理员 `admin_id === 1`** | 仅 `is_deleted = 1` 且**无任何发货关联阻断**的订单 | 事务行锁；二次确认 `order_no`；通过全部发货关联阻断校验；同事务写全量摘要日志 |

### 7.3 操作日志写入规范

核查项目现有操作日志表 `crm_operation_log` 及写入范式（`Client::addOperLog()` L147-157、`InquiryChannelStatusService::writeStatusLog()` L114-128），建议直接复用 `crm_operation_log`，保持与现有审计体系一致：

- **字段约定**：
  - `leads_id`：`0`（订单维度操作，遵循 `InquiryChannelStatusService` 既有约定）
  - `main_phone`：`NULL`（**严禁写入明文手机号**）
  - `oper_type`：统一枚举为 `订单软删除`、`订单恢复`、`订单永久删除`
  - `user_id`：当前服务端校验后的 `(int)session('aid')`
  - `oper_user`：当前服务端校验后的 `(string)session('username')`
  - `created_at`：`date('Y-m-d H:i:s')`
  - `description`：结构化 JSON（`JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES`），记录：`order_id`、`order_no`、`check_status`、`status`、`pr_user`、`team_name`、`money`、`profit`、`cname_masked`（经 `PhonePrivacyService::maskCustomerName()` 脱敏）、`reason`、`operator_aid`、`operator`、`at`。

---

## 8. 数据库变更方案核对（仅 SQL 草案，本阶段未执行）

### 8.1 表结构现状与 MySQL 5.7.26 兼容性核查

- `crm_client_order` 当前引擎 `InnoDB`，字符集 `utf8mb4`（`utf8mb4_general_ci`），当前无 `is_deleted` 等软删除列，无唯一索引（仅主键 `id` 与 7 个普通二级索引），本地大小约 `0.24 MB`（199 行）。
- 参照同库 `crm_shipping_apply` 的软删除字段命名与类型（`is_deleted tinyint(1) NOT NULL DEFAULT '0'`、`deleted_by int(11) DEFAULT NULL`、`deleted_at datetime DEFAULT NULL`），在 `crm_client_order` 上保持完全一致的命名与类型风格：
  - `is_deleted TINYINT(1) NOT NULL DEFAULT 0`
  - `deleted_by INT(11) DEFAULT NULL`
  - `deleted_at DATETIME DEFAULT NULL`（严格兼容 `NO_ZERO_DATE`）
  - `delete_reason VARCHAR(500) DEFAULT NULL`
  - 索引 1：`KEY idx_is_deleted_deleted_at (is_deleted, deleted_at)`（服务于回收站列表默认按删除时间倒序分页）
  - 索引 2（建议一并评估增加）：`KEY idx_deleted_check_ordertime (is_deleted, check_status, order_time)`（服务于订单列表、统计、导出、发货选单等高频 `WHERE is_deleted = 0 AND check_status = 2 ORDER BY order_time DESC` 查询，避免全表扫描）。
- **MySQL 5.7.26 DDL 注意事项**：
  - MySQL 5.7 不支持 `ALGORITHM=INSTANT`，`ADD COLUMN` 会触发表重建（`INPLACE` 重建，需要与原表相当的临时磁盘空间，期间短时获取元数据锁 MDL）。
  - 线上执行前务必先查看 `crm_client_order` 实际行数与体积，**备份单表并选择业务低峰期执行**，建议把新增 4 列与新增索引合并为单条 `ALTER TABLE` 一次性执行（避免多次重建表）。

### 8.2 手动变更 SQL 草案（仅供第二阶段审批后手动执行）

```sql
-- =====================================================================
-- 仅草案，请勿在第一阶段执行！
-- 上线前请先备份表：mysqldump ... crm_client_order > bak_crm_client_order.sql
-- 并先在测试库演练验证
-- =====================================================================

-- 1) 变更前检查表结构与体积（只读）
SHOW CREATE TABLE `crm_client_order`;
SELECT TABLE_ROWS, ROUND(DATA_LENGTH/1024/1024, 2) AS data_mb, ROUND(INDEX_LENGTH/1024/1024, 2) AS idx_mb
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crm_client_order';

-- 2) 合并单次 ALTER 新增软删除字段与索引（MySQL 5.7.26 兼容）
ALTER TABLE `crm_client_order`
    ADD COLUMN `is_deleted` TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否软删除：0正常，1已删除',
    ADD COLUMN `deleted_by` INT(11) DEFAULT NULL COMMENT '删除操作人admin_id',
    ADD COLUMN `deleted_at` DATETIME DEFAULT NULL COMMENT '软删除时间',
    ADD COLUMN `delete_reason` VARCHAR(500) DEFAULT NULL COMMENT '软删除原因',
    ADD INDEX `idx_is_deleted_deleted_at` (`is_deleted`, `deleted_at`),
    ADD INDEX `idx_deleted_check_ordertime` (`is_deleted`, `check_status`, `order_time`);

-- 3) 变更后核验（只读）
SHOW COLUMNS FROM `crm_client_order` WHERE Field IN ('is_deleted', 'deleted_by', 'deleted_at', 'delete_reason');
SHOW INDEX FROM `crm_client_order` WHERE Key_name IN ('idx_is_deleted_deleted_at', 'idx_deleted_check_ordertime');
SELECT is_deleted, COUNT(*) AS cnt FROM `crm_client_order` GROUP BY is_deleted;
```

### 8.3 为什么新增字段后旧订单仍显示正常 & 上线/回退顺序

1. **旧订单正常显示原理**：`is_deleted` 定义为 `TINYINT(1) NOT NULL DEFAULT 0`，执行 `ALTER TABLE` 时 MySQL 会为全部存量记录自动填充 `0`（`deleted_by / deleted_at / delete_reason` 自动为 `NULL`）。因此：
   - **在旧代码尚未发布前**：旧代码不查询新列，存量订单 100% 正常读写、零影响；
   - **在新代码发布后**：所有业务查询附加 `is_deleted = 0`，全部存量旧订单因 `is_deleted = 0` 全部正常显示，回收站初始为 0 条。
2. **严格执行顺序（不可颠倒）**：
   - **第 1 步**：生产库核验郭海波 `admin_id`、`auth_rule.id=386` 及表体积，完成 `crm_client_order` 备份；
   - **第 2 步**：手动执行上述 `ALTER TABLE` 并核验列与索引就绪；
   - **第 3 步**：发布第二阶段 PHP/前端代码并清理 ThinkPHP 模板缓存；
   - **第 4 步**：按需配置 `auth_rule(386)` 权限并执行线上冒烟验证。
   - > ⚠️ 若颠倒顺序（先上代码再加字段），所有带 `is_deleted = 0` 的 SQL 将立即触发 `Unknown column 'is_deleted'` 导致订单全模块报错。
3. **回退方案（安全顺序）**：
   - **第 1 步（先回退代码）**：将应用代码回退至上一版本（旧代码不依赖新字段，服务立即恢复）。
   - **第 2 步（数据处置后决定是否回退 DDL）**：若上线期间已产生 `is_deleted = 1` 的软删除订单，**切勿直接 `DROP COLUMN`**（否则被删订单会瞬间全部“复活”回业绩列表与统计！），应先通过只读查询确认这部分记录并备份/由业务确认处理方式。
   - **第 3 步（仅在确认无 `is_deleted=1` 待保留记录且代码已回退后执行 DDL 回退）**：
     ```sql
     ALTER TABLE `crm_client_order`
         DROP INDEX `idx_deleted_check_ordertime`,
         DROP INDEX `idx_is_deleted_deleted_at`,
         DROP COLUMN `delete_reason`,
         DROP COLUMN `deleted_at`,
         DROP COLUMN `deleted_by`,
         DROP COLUMN `is_deleted`;
     ```

---

## 9. 分阶段最小实施计划、受影响文件清单与测试用例

### 9.1 分阶段最小实施计划（遵循 `Controller → Service → Model` 分层架构）

- **阶段 2A（基础设施与删除入口收口）**：
  - 手动执行 DB 变更（先库后码）；
  - 新增 `application/admin/service/OrderRecycleService.php`：集中实现权限判定（`isApprovedOrder`、`canSoftDeleteOrder`、`canAccessRecycleBin`、`canRestoreOrder`、`canForceDeleteOrder`）、软删除事务、恢复事务、永久删除阻断与事务、脱敏审计日志写入；
  - 改造 `Order::del()`（及按确认后的口径改造 `Order::deleteDraft()`）改为调用 `OrderRecycleService` 执行软删除，补 `isPost()` 校验；
  - 同步收紧 `index.html`、`exportindex.html`、`failedindex.html` 的删除按钮前端显隐条件（移除 `gid=13` 与财务整组放权）；
  - 修补 `public/cron/clear_order_drafts.php` 增加 `->where('is_deleted', 0)` 防止误删回收站草稿。
- **阶段 2B（订单回收页闭环）**：
  - 在 `Order.php` 新增 `recycleindex()`、`recycleDetails()`、`restore()`、`forceDelete()`（仅编排转发至 `OrderRecycleService`）；
  - 新增 `application/admin/view/order/recycleindex.html`；
  - 复用 `details.html` 只读能力（加已回收提示横幅），确保 `PhonePrivacyService::maskOrderRow()` 与 `maskOrderList()` 全程生效；
  - 对齐 `Order/recycleindex` 菜单与权限控制（确保超管与郭海波可见可用、非授权人不可越权）。
- **阶段 2C（全量读入口与统计口径补齐 `is_deleted = 0`）**：
  - 按第 4.1 节清单，为订单列表、我的订单、协同人、待审核、审核失败与红点提醒、草稿、编辑、导出、检查订单、运营成交单、客户历史单、业绩统计/数据统计/供应链/战报/产品统计/首页看板、发货申请选单与提交校验，统一补齐 `is_deleted = 0`；
  - 保持第 4.2 节历史发货详情、合同附件共享引用检查、历史回填工具的追溯能力不被误伤。
- **阶段 2D（自动化与人工联调验收 + 灰度发布）**：
  - 逐项跑完 9.3 节测试用例并留存验证记录，低峰期按“备份 → DDL → 发布代码 → 验收”顺序上线。

### 9.2 预计受影响文件清单

| 分层 | 文件路径 | 变更类型 |
|---|---|---|
| **Service（新增）** | `application/admin/service/OrderRecycleService.php` | 新增：软删除、恢复、永久删除、阻断校验、权限判定、回收列表查询、操作日志 |
| **Controller** | `application/admin/controller/Order.php` | 修改：`del`、`deleteDraft`、全部列表/详情/编辑/草稿/审核/附件入口补 `is_deleted=0`；新增 `recycleindex` / `recycleDetails` / `restore` / `forceDelete` |
| **Controller** | `application/admin/controller/Common.php`、`Index.php` | 修改：回收菜单/子接口鉴权对齐（按需）；`Index::main()` 统计补 `is_deleted=0` |
| **Controller** | `application/admin/controller/DataStatistics.php`、`Operator.php`、`Products.php`、`HistoryOrder.php` | 修改：各订单统计与引用查询补 `is_deleted=0` |
| **Service** | `OrderService.php`、`OrderExportService.php`、`ShippingApplyService.php`、`CheckOrderService.php`、`ClientOrderService.php`、`SuccessClientOrderService.php`、`ClientFollowService.php`、`SupplyChainService.php`、`OrderProductProfitAllocationService.php`、`OrderProfitAchievementService.php`、`AutumnBattleService.php`、`WangchunAchievementService.php` | 修改：各业务读入口补 `is_deleted=0`（`ShippingApplyService` 仅新建/选单/编辑/提交拦截，历史发货详情保持可追溯） |
| **Model** | `application/admin/model/ClientOrder.php`、`application/admin/model/Client.php` | 修改：通用查询方法与成交客户子查询补 `is_deleted=0` |
| **View** | `application/admin/view/order/recycleindex.html`（新增）；`index.html`、`exportindex.html`、`failedindex.html`、`details.html` | 新增回收页；修正删除按钮显隐权限与详情只读态提示 |
| **Cron** | `public/cron/clear_order_drafts.php` | 修改：草稿清理查询追加 `->where('is_deleted', 0)` |

### 9.3 核心测试用例矩阵

| 编号 | 测试场景 | 预期结果 |
|---|---|---|
| **T1** | 普通未审核订单软删除与恢复 | 删除后进入「订单回收」，正常列表/提醒红点消失；恢复后原 `order_no`、负责人、原 `check_status`、明细行、拒绝历史完全保留，不自动重审、不发新通知 |
| **T2** | 已审核通过订单删除权限（矩阵） | ① `admin(1)` 可删；② `郭海波(393)` 可删；③ `叶诗龙(gid=13, 392)` 页面无按钮且直调 `Order/del` 被 403/拒绝；④ 假设存在其他 `gid=15` 财务账号，直调 `Order/del` 被拒绝；⑤ 订单负责人/协同人直调 `Order/del` 被拒绝；⑥ `check_status=2, status='待审核'` 与遗留 `status='审核通过'` 均被正确识别为已审核单 |
| **T3** | 未审核订单权限边界 | 不扩大原有删除范围；非本人草稿不可删；非授权人不可删待审核/审核失败单；GET 请求 `Order/del` 被拒 |
| **T4** | 重复删除 / 重复恢复 / 并发幂等 | 对已软删单再次软删返回友好提示且不覆盖原 `deleted_at`/`deleted_by`；对已恢复单再次恢复提示状态已变更；并发请求在事务锁下不产生脏数据 |
| **T5** | 列表、导出、统计、提醒全口径排除 | 软删已审核订单后：订单列表、我的订单、协同人、检查订单、运营成交单、导出 Excel、数据统计、运营业绩、供应链、产品排行、战报大屏、客户历史订单与利润合计、首页看板全部立即排除；软删审核失败单后，顶部铃铛与侧栏数字角标立即减少；恢复后所有数据自动恢复一致 |
| **T6** | 发货申请选单隔离 & 历史发货可追溯 | ① 已软删订单不出现在新建发货选单，直传其 `order_id` 创建/提交发货被拒；② 该订单历史上已提交的发货申请在「全部发货/我的发货/待审/审核失败」列表与详情中完整展示，商品快照、审批日志、轮次快照全部可正常查看 |
| **T7** | 永久删除权限与阻断条件 | ① 郭海波（393）及任何非 `admin(1)` 账号调 `forceDelete` 一律拒绝；② 超管对 `is_deleted=0` 正常订单直接调 `forceDelete` 被拒；③ 超管对存在任意 `crm_shipping_apply`（含 `is_deleted=1` 软删发货申请）或 `crm_shipping_apply_item` 关联的订单调 `forceDelete` 被明确阻断；④ 无发货关联且在回收站的订单经二次确认后成功物理删除，同时 `crm_order_item` 清理、`crm_operation_log` 写入脱敏摘要 |
| **T8** | 手机号与客户名数字脱敏 | ① 郭海波（393）查看回收列表与回收详情时，非本人负责订单的 `contact`/`cphone`/含数字客户名均严格脱敏；② 超管（1）按白名单可见明文；③ `crm_operation_log` 日志记录中不含明文手机号；④ 普通用户直接访问已软删订单的 `Order/details` 或 `Order/serveContractAttachment` 被拒 |
| **T9** | 草稿定时清理脚本防误删 | 处于回收站中（`check_status=0, is_deleted=1`）的超期草稿不被 `clear_order_drafts.php` 物理误删 |
| **T10** | 菜单跳转验证 | 管理员点击左侧「业绩订单 → 订单回收」正常打开回收站列表页，不再触发 `Common::_empty()` 空操作错误跳转或停留控制面板 |

---

## 10. 风险汇总与第二阶段前待确认事项

### 10.1 发现的高优先级风险 / 阻断项

1. **【上线前必核阻断项】生产环境郭海波 `admin_id` 核验**：本地导出库确认郭海波为 `admin_id = 393`（`group_id = 15`, `is_open = 1`），但**上线前必须在生产库复核郭海波的真实 `admin_id` 是否一致**，避免因生产/测试库 ID 漂移导致本人无权或误授他人。
2. **【现网高危存量漏洞】`Order::del()` 当前无状态校验且放行过宽**：任何订单的 `pr_user`/`at_user` 以及 `gid=13`（叶诗龙）、`gid=15` 整组当前均可通过直调接口物理删除已审核通过订单且无发货关联校验，进入第二阶段应优先在阶段 2A 立刻封堵。
3. **【数据现状预警】本地库存在历史孤儿数据**：`crm_order_item` 有 223 条无对应主单的孤儿明细、`crm_shipping_apply_item` 有 1 条孤儿行、`crm_order_notifications` 有 8 条孤儿记录。第二阶段开发时需注意所有涉及 `crm_order_item` 的查询与永久删除阻断不要被历史孤儿行干扰或报错。
4. **【发布顺序铁律】必须先手工执行 `ALTER TABLE` 再发布新代码**：切勿先推代码后改库。

### 10.2 需业务在第二阶段编码前拍板的 4 个小决策

1. **订单草稿（`check_status = 0`）是否进入「订单回收」？**
   - 方案 A（推荐）：草稿仅为用户未提交的临时表单，保持 `deleteDraft` 与每日清理脚本的清理语义（或仅允许进入回收站后由超管清理），避免大量自动保存的空草稿污染回收站列表；
   - 方案 B：草稿也统一改为软删除进入回收站，则 `clear_order_drafts.php` 必须排除 `is_deleted = 1` 并确认回收站是否按状态筛选草稿。
2. **待审核（`check_status = 1`）与审核失败（`check_status = 3`）订单，是否允许订单负责人/创建人本人删除？**
   - 现状是前端仅在审核失败页对 `aid=1` / `gid=15` 显按钮、待审核页无按钮，但后端 `Order::del()` 允许 `pr_user`/`at_user` 删除。建议明确拍板：① 严格对齐前端按钮（仅 `admin(1)` + `郭海波(393)` 可删，最安全且无权限扩大）；或 ② 允许负责人删除自己未审核通过的订单。
3. **「订单回收」页面的可见范围与恢复权限**：
   - 默认推荐：仅 `admin(1)` 与 `郭海波(393)` 可访问「订单回收」并恢复订单（其中仅 `admin(1)` 可永久删除）；如需让普通业务员在回收站仅查看自己被删的订单，需明确是否开放菜单 `auth_rule.id=386` 并在服务端严格做数据隔离（仅看 `pr_user_id = $aid` 且不可恢复已审核单）。
4. **无发货关联的「已审核通过」订单是否允许超级管理员永久删除？**
   - 方案 A：只要无任何发货关联，允许超管二次确认（输入订单号）后永久删除并在 `crm_operation_log` 永久留存脱敏快照；
   - 方案 B：从财务审计最严口径出发，禁止永久删除任何已审核通过订单（无论有无发货关联），永久删除仅开放给未审核订单。
