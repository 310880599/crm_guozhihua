# 内贸 CRM「仅审核通过订单软删除与订单回收」第二阶段实施报告

> 实施日期：2026-12-25  
> 实施依据：第二阶段最终实施规则 + 《内贸CRM_仅审核通过订单软删除_实施前只读复核报告.md》（原只读报告已完整保留）  
> 实施范围：本地代码、模板、测试与报告交付；**未执行任何 DDL/数据库迁移、未修改现有本地业务数据、未连接线上库、未清理历史孤儿、未执行 git commit/push/deploy**。

---

## 一、工作区、Git 基线与环境只读复核

| 项目 | 确认结果 |
|---|---|
| 工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 分支 | `master` |
| Git `HEAD` | `21660d1fc52d35f76946ff5fec9b7d9da4c16af7` |
| 原有未提交改动 | 完整保留（4 份根 `.md` 移入 `docs/` 及原只读报告未触碰，未执行 `reset`/`checkout` 覆盖） |
| PHP CLI 版本 | `F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe`（PHP 7.4.3 NTS） |
| 本地数据库只读核验 | `crmneimao` 库 `crm_client_order` 已具备 `is_deleted`、`deleted_by`、`deleted_at`、`delete_reason` 4 字段及 `idx_is_deleted_deleted_at`、`idx_deleted_check_ordertime` 2 条复合索引；`admin` 表 `1=admin(group_id=1,is_open=1)`、`393=郭海波(group_id=15,is_open=1)`；`auth_rule` 存在 `id=386, pid=307, href='Order/recycleindex'`；当前本地业务订单 199 条、`is_deleted=1` 为 0 条（测试前后 0 变动） |

---

## 二、实际新增与修改文件清单及关键位置

> 本次实际新增 **4 个文件**（3 个生产文件 + 1 个本地测试文件），修改 **32 个生产文件**（均为按业务实际需要修改，未凑数）。  
> 其中相比复核报告原预计文件范围，额外补充改动 `application/admin/service/PhonePrivacyService.php`（为 `loadOrderOwnerRow` 字段投影补齐 `is_deleted`，避免内存态校验缺失字段），以及 `application/admin/view/order/add.html`、`application/admin/view/order/draftindex.html`（为 `deleteDraft` 调用补充 POST + CSRF 令牌传递）。

### 2.1 新增文件（4 个）

| 文件路径 | 分类 | 关键职责与位置 |
|---|---|---|
| `config/order_recycle.php` | 配置 | 集中管理 `super_admin_id = 1` 与 `approved_delete_whitelist_ids = [1, 393]`；明确标注上线前郭海波真实 `admin_id` 核对位置，严禁回退 `group_id = 15` |
| `application/admin/service/OrderRecycleService.php` | Service | 核心领域服务：实时操作人核验（`resolveCurrentOperator`）、专用权限（`canDeleteApprovedOrder` / `canDeleteFailedOrder` / `canAccessRecycleBin` / `canForceDeleteOrder`）、独立 Session CSRF（`ensureCsrfToken` / `validateCsrfToken`）、从严状态分类（`classifyOrderForDelete`）、关联阻断（`checkPhysicalDeleteBlockers`）、软删/失败单物理删（`deleteOrder`）、本人草稿物理删（`deleteDraft`）、回收分页与隐私防绕过（`searchRecycleList` / `filterRecycleOrderIdsByVisibleCname`）、只读详情（`getRecycleOrderForReadonlyDetail`）、恢复（`restoreOrder`）、超级管理员永久删除（`forceDeleteOrder`）、过期草稿分批安全清理（`cleanExpiredDraftsBatch` / `countAbnormalExpiredDraftCandidates`）、同事务脱敏审计日志（`insertAuditLog`）、死锁重试与超时识别（`detectLockException` / `runWithDeadlockRetry`） |
| `application/admin/view/order/recycleindex.html` | View | 订单回收 Layui 页面：分页、订单编号/客户名称/负责人/团队/删除人/删除时间筛选；联系方式筛选仅 `$canSearchRecyclePhone == 1` 渲染（郭海波无入口）；表格全部字段 `escapeHtml` 转义；提供只读详情、恢复、仅 `$canForceDeleteRecycle == 1` 可见的完整订单号二次确认永久删除弹窗 |
| `tests/order_recycle_phase2_test.php` | Test | 本地隔离事务回滚自动化测试脚本（仅本地验证使用，发布时无需上传线上） |

### 2.2 修改文件（32 个）

#### （1）删除入口、回收路由、并发写入协调与权限/菜单（4 个）

| 文件路径 | 关键修改位置 |
|---|---|
| `application/admin/controller/Order.php` | 1）`del()` / `deleteDraft()` 强制 POST + CSRF + 转发 `OrderRecycleService`（`deleteDraft` 保持 `id`/`draft_id`/`findUserDraftId` 兼容）；2）新增 `recycleindex()`、`recycleDetails()`（POST 返回 405）、`restore()`、`forceDelete()`（额外校验 `canForceDeleteOrder`）、`renderOrderReadonlyDetail()`、`assignOrderDeleteCapabilities()`；3）并发写入协调：`add()` 草稿转正、`edit()`（预检 + 锁内重检 `is_deleted=0` + `where('is_deleted',0)` + 保留 `$mainUpdate === false` 不把正常未变化返回 0 判失败 + 锁冲突友好提示）、`submitDraft()`、`autosaveDraft()`、`resubmitIndex()`（补事务锁与条件更新）、`doPassOrder()`、`shenhe()`（补事务锁与 `is_deleted=0`）、`uploadContractAttachment()`（禁止向回收单上传附件）；4）正常查询过滤：`index()` 历史产品/供应商下拉、`details()`、`checkReturnOrderRule()`、`auditInfo()`、`clientSearch()`、`getSum()`、`personClientSearchOld()`、`personClientSearch()`、`draftClientSearch()`、`findUserDraftId()`、`getLatestDraft()`、`collaboratorClientSearch()`、`pendingClientSearch()`、`failedClientSearch()` 补 `is_deleted = 0` |
| `public/cron/clear_order_drafts.php` | 保持 `$keepDays = 1`、`$batchSize = 500`；改为调用 `OrderRecycleService::countAbnormalExpiredDraftCandidates` 与 `cleanExpiredDraftsBatch`，以主键 `id > $lastId` 游标推进，锁内重检真正草稿、`is_deleted=0`、过期时间与无发货关联，仅删安全名单并防死循环 |
| `application/admin/controller/Common.php` | 新增 `shouldBypassOrderRecycleAuth()`：按实际路由放行 `order/recycleindex|recycledetails|restore|forcedelete`，严格绑定 `OrderRecycleService::canAccessRecycleBin()`（`forcedelete` 仅 `canForceDeleteOrder()`） |
| `application/admin/controller/Index.php` | `index()` 菜单按实际原始 `href`（`order/recycleindex`，不硬编码 `auth_rule.id=386`）唯一由 `OrderRecycleService::canAccessRecycleBin()` 决定显隐（即使后台误勾节点，非白名单也不可见且服务端拒绝）；`main()` 7 处首页订单统计补 `is_deleted = 0` |

#### （2）业务查询、导出、附件、发货、脱敏、统计与战报过滤（20 个）

| 文件路径 | 关键修改位置 |
|---|---|
| `application/admin/service/OrderService.php` | `resolveOrderClientForFollow`、`resolvePendingOrderClientForFollow`、`checkClientHasApprovedOrderByAnyPhone`、`rejectPendingOrder`、`getFailedOrderReminderSummary` 补 `is_deleted = 0`；**未改动 `canManageAllOrders()`** |
| `application/admin/service/OrderExportService.php` | `filterVisibleOrderIdsForAdmin`、`buildBaseQuery` 补 `is_deleted = 0` |
| `application/admin/service/OrderContractAttachmentService.php` | `resolveAccessibleFile` 强制校验 `array_key_exists('is_deleted', $orderRow)`，已回收单附件仅 `OrderRecycleService::canAccessRecycleBin()` 受控预览/下载且不走 pending upload；**`isStorageKeyReferencedByOtherOrders` 刻意不加 `is_deleted=0`** 保留共享引用检测 |
| `application/admin/service/ShippingApplyService.php` | `searchOrdersForApply` 补 `o.is_deleted = 0`；`validateOrderForApply` 与 `lockPmSubstituteDraftContext` 锁内强校验 `array_key_exists('is_deleted') && (int)$order['is_deleted'] === 0`；**历史发货列表/详情/审批日志/轮次快照保持原追溯读取** |
| `application/admin/service/PhonePrivacyService.php` | `loadOrderOwnerRow` 字段投影补齐 `is_deleted`（不过滤、不改 `FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395]` 与归属权限） |
| `application/admin/model/ClientOrder.php` | 4 个模型查询方法统一加 `o.is_deleted = 0` |
| `application/admin/model/Client.php` | 2 处成交时间 `EXISTS` 子查询补 `AND o.is_deleted = 0` |
| `application/admin/controller/HistoryOrder.php` | `add()` POST/GET 来源订单强校验 `array_key_exists('is_deleted') && (int)$fromOrder['is_deleted'] === 0` |
| `application/admin/service/CheckOrderService.php` | `search`、`canViewApprovedCheckOrder`（强校验 `array_key_exists('is_deleted') && is_deleted === 0`）及 3 处跟进映射查询补 `is_deleted = 0` |
| `application/admin/service/ClientFollowService.php` | 订单查询补 `is_deleted = 0` |
| `application/admin/service/ClientOrderService.php` | 2 处客户成交订单查询补 `is_deleted = 0` |
| `application/admin/service/SuccessClientOrderService.php` | `buildApprovedProfitTotalSql`、`buildApprovedProfitAggregateQuery`、`applyOrderValidityScope` 及客户利润查询补 `o.is_deleted = 0` |
| `application/admin/service/SupplyChainService.php` | `fetchRows`、`findMatchedSupplierIds` 补 `o.is_deleted = 0` |
| `application/admin/service/OrderProductProfitAllocationService.php` | `buildBaseQuery` 补 `o.is_deleted = 0` |
| `application/admin/service/OrderProfitAchievementService.php` | 利润业绩汇总查询补 `o.is_deleted = 0` |
| `application/admin/service/AutumnBattleService.php` | 挑战人榜聚合与 `getPersonStampByConfig` 指纹查询补 `o.is_deleted = 0` |
| `application/admin/service/WangchunAchievementService.php` | 旺春 temporary/permanent 业绩聚合与 stamp 心跳指纹查询补 `o.is_deleted = 0` |
| `application/admin/controller/DataStatistics.php` | `buildOrderListAlignedOrderWhere`、`buildPerformanceOrderWhere`、`buildOrderProductSummaryBaseQuery` 补 `is_deleted = 0` |
| `application/admin/controller/Operator.php` | `getPanelMonthProfitByOrderListRule`、`buildOrderListAlignedOrderWhere`、`buildPerformanceOrderWhere`、`buildOrderProductSummaryBaseQuery` 补 `is_deleted = 0`（保持刘彪 C 端运营范围与导出队列不变） |
| `application/admin/controller/Products.php` | 4 组 8 处产品销量/利润统计查询补 `o.is_deleted = 0` |

#### （3）视图模板改造（8 个修改 + 1 个新增）

| 文件路径 | 关键修改内容 |
|---|---|
| `application/admin/view/order/index.html` | 删除按钮改由 `$canDeleteApprovedOrder` 控制（保留原编辑权限给产品总监/财务）；软删弹窗输入可选 `delete_reason`，POST 携带 `csrf_token` |
| `application/admin/view/order/exportindex.html` | 同上，使用 `$canDeleteApprovedOrder` + 软删原因弹窗 + `csrf_token` |
| `application/admin/view/order/personindex.html` | 同上，使用 `$canDeleteApprovedOrder` + 软删原因弹窗 + `csrf_token` |
| `application/admin/view/order/collabindex.html` | 同上，使用 `$canDeleteApprovedOrder` + 软删原因弹窗 + `csrf_token` |
| `application/admin/view/order/failedindex.html` | 删除按钮改由 `$canDeleteFailedOrder` 控制；确认弹窗明确物理删除不可恢复并提示关联阻断错误，POST 携带 `csrf_token` |
| `application/admin/view/order/draftindex.html` | `deleteDraft` POST 补充 `csrf_token` 与失败提示 |
| `application/admin/view/order/add.html` | 草稿恢复弹窗的 `Order/deleteDraft` 补充 `csrf_token` |
| `application/admin/view/order/details.html` | 顶部新增 `{if condition="!empty($isRecycledOrder)"}` 只读「已移入订单回收」提示横幅（删除人、时间、原因全量 `htmlentities` 转义）；确认全页无活跃编辑/审核/保存入口 |

---

## 三、最终业务规则落实情况

1. **草稿**：`deleteDraft` 维持严格仅本人真正草稿物理删除（不入回收站、不扩大权限）；事务锁内复核本人归属、`CLASS_TRUE_DRAFT`、`is_deleted=0` 与无发货关联；`public/cron/clear_order_drafts.php` 保持 `$keepDays = 1` 与物理清理定位，且加锁重检与游标推进防误删/防死循环。
2. **待审核**：`Order::del()` / `OrderRecycleService::deleteOrder()` 对 `check_status = 1` 一律拒绝（含 `admin(1)` 直调）。
3. **审核失败**：真正审核失败订单（`CLASS_TRUE_FAILED`）保持物理删除，仅 `admin(1)` 与白名单郭海波(`393`)可删；删除前硬阻断检查 `crm_shipping_apply.order_id`、`crm_shipping_apply_item.order_id / order_item_id`、`crm_shipping_pm_substitute.order_item_id`（不按发货状态或软删标记放行）；通过后同事务留存脱敏拒绝历史摘要再清理拒绝历史、软删通知（`is_deleted=1, deleted_time`）、清理本单明细与主单；不改客户成交态、不删磁盘附件。
4. **审核通过**：只能软删除进入订单回收，仅 `admin(1)` 与郭海波(`393`)可删；完整保留主单、产品明细、合同附件、审核与发货历史；产品总监(`13`)、其他财务账号(`15` 非白名单)、负责人、创建人、协同人均不能凭原权限删除。
5. **从严状态分类**：优先独立校验 `is_deleted`（字段缺失视为 `CLASS_UNKNOWN_CONFLICT`，`1` 视为 `CLASS_ALREADY_DELETED` 绝不重入普通分支）；`check_status = 2` 或遗留 `status ∈ {'审核通过','3'}` 均归 `CLASS_APPROVED`（绝不进入物理删除）；`check_status = 2` 且 `status = '待审核'` 正常归为审核通过；冲突/未知状态拒绝删除并记录告警日志；不批量改写历史 `status`。
6. **订单回收与只读详情**：菜单按 `href = 'Order/recycleindex'` 动态匹配且服务端二次鉴权；`admin` 与郭海波可访问列表、只读详情、回收单附件与恢复；**永久删除严格仅 `admin(1)`（且用户名 `'admin'`）**，要求目标 `is_deleted = 1`、完整订单号二次确认与发货关联硬阻断；恢复先在事务内留存原 `deleted_by`/`deleted_at`/`delete_reason` 写入审计日志再清空删除字段，原状态/明细/附件不变、不重审、不重发通知。
7. **两项专项细节**：
   - 回收页手机号筛选仅对 `PhonePrivacyService::hasFullPhonePrivilegeForIdentity()` 特权账号开放；郭海波前端无此输入框，后端传 `contact`/`cphone` 直接返回 HTTP 403；非特权账号按含数字或 `*` 的 `cname` 筛选仅匹配其当前页面可见脱敏名，杜绝逐位反推；`PhonePrivacyService` 白名单 `[1, 395]` 与归属权限未改。
   - 审核失败物理删除及回收单永久删除首期均不 `unlink` 磁盘文件；所有数据库清理严格限定目标 `order_id`。
8. **并发写入协调、缓存刷新与审计日志**：
   - 统一锁序：`crm_client_order (id ASC, FOR UPDATE)` → `crm_order_item (order_id, id ASC, FOR UPDATE)` → 关联表/日志；对 MySQL 1213 死锁做有限重试，对 1205 锁超时返回友好并发提示（不声称“零死锁”）；`Order::edit()` 保留 `$mainUpdate === false` 判断，不把未变化字段更新返回 `0` 误判失败。
   - 统计缓存/战报指纹核验：全站排查确认 `Index::main`、`DataStatistics`、`Operator`、`Products`、`OrderProfitAchievementService` 均实时查库（无跨请求订单统计 Redis 缓存），而 `WangchunAchievementService` 与 `AutumnBattleService` 依赖数据库聚合生成 `stamp` 心跳指纹；已在隔离测试中实测软删后两套战报 `stamp` 立即变更、恢复后精确还原。
   - 审计日志与业务变更同事务提交/回滚：`crm_operation_log.main_phone = NULL`，客户名、联系方式及自由文本原因/备注/拒绝历史摘要均做二次脱敏。

---

## 四、实际测试结果与未验证项

### 4.1 实际运行的检查与自动化测试（全部通过）

1. **PHP 7.4 语法检查（实测通过）**  
   对全部 **27 个** 新增/修改 PHP 文件（26 个生产 PHP 文件 + 1 个测试脚本）执行 `php -l`，结果：`TOTAL=27, FAILED=0`。
2. **本地隔离事务回滚自动化测试（实测通过：`158 / 158 PASS, 0 FAIL`）**  
   运行脚本：`F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe tests/order_recycle_phase2_test.php`  
   利用 ThinkPHP 5.1 MySQL `SAVEPOINT` 嵌套事务将所有写测试包裹在外层 `Db::startTrans()` / `Db::rollback()` 内，前后对 9 张业务表执行行数与主键和指纹快照比对：**测试前后完全一致（`crm_client_order=199, sum_pk=27476, is_deleted_1=0`，现有本地业务数据 0 变动）**。

   已实际运行并全部通过的测试分组：
   - **Group 1（16 项）**：四类状态与历史遗留/冲突状态组合从严分类（含 `check_status=2 + status='待审核'`、遗留 `status='审核通过'/'3'`、`is_deleted=1` 优先短路、缺失 `is_deleted` 拒绝兜底 0、未知/冲突拒绝）。
   - **Group 2（9 项）**：CSRF 令牌生成/校验/拦截、未登录拒绝、MySQL 1213/1205 锁异常识别、死锁重试在第 2 次成功。
   - **Group 3（25 项）**：`admin(1)`、`郭海波(393)`、`叶诗龙(392, 产品总监)`、`宋秀丽(325, 普通业务员)`、事务内构造的 `其他财务账号(group_id=15, id!=393)` 权限矩阵；白名单账号停用(`is_open=0`)实时拒绝；原共享权限 `OrderService::canManageAllOrders` 与 `PhonePrivacyService::FULL_PHONE_ACCESS_ADMIN_IDS` 零误伤。
   - **Group 4（28 项）**：负责人/产品总监越权删审核通过单返回 403；郭海波软删保留明细与合同附件、同事务写脱敏审计日志（不含客户手机号与删除原因中明文号）；重复软删被拒且不物理删；恢复后 `is_deleted=0`、审核状态/遗留 `status`/明细不变、不重发通知、恢复日志保留原 `prev_deleted_by`/`prev_deleted_at`/脱敏 `prev_delete_reason`；重复恢复被拒。
   - **Group 5（30 项）**：待审核/草稿/冲突状态走 `del()` 均被拒；遗留已审核走软删绝不物理删；存在已取消且已软删的 `crm_shipping_apply` 或 `crm_shipping_pm_substitute` 关联时失败单物理删与回收单永久删均硬阻断；干净失败单由郭海波物理删（清理主单/明细/拒绝历史、软删通知、日志留存脱敏拒绝摘要）；永久删除校验（仅 `admin`、须在回收站、订单号精确匹配、发货阻断、首期不删磁盘文件）。
   - **Group 6（11 项）**：`deleteDraft` 严格仅本人（`admin` 删他人草稿被拒）、已转正草稿竞态模拟被拒；过期草稿分批清理（删过期真草稿、留刚保存草稿、留遗留已审核冲突单、跳过有发货阻断草稿且游标推进不死循环）。
   - **Group 7（33 项）**：软删前后 `OrderExportService`、`CheckOrderService`、`OrderService::checkClientHasApprovedOrderByAnyPhone`、`OrderService::rejectPendingOrder`、`ShippingApplyService::searchOrdersForApply`、`ShippingApplyService::validateOrderForApply`、利润汇总、**`WangchunAchievementService` 实时 `stamp` 刷新与还原**、**`AutumnBattleService` 实时 `stamp` 刷新与还原**、历史发货追溯保留、已回收单附件访问控制（仅 `admin`/郭海波允许，产品总监/原负责人拒绝）、郭海波回收页禁搜 `contact`/`cphone`(403) + `cname` 脱敏防逐位反推 + 列表/详情/原因全量脱敏、`admin` 特权手机号筛选。
   - **Group 8（5 项）**：控制器 HTTP Method 防护（GET 调用 `del`/`deleteDraft`/`restore`/`forceDelete` 返回 405；POST 调用 `recycleDetails` 返回 405）。
   - **Group 9（1 项）**：前后 9 张表数据指纹完全一致（0 业务数据改动）。

### 4.2 仅静态检查项与未验证项（严格区分）

1. **仅静态检查（未实跑独立进程/独立连接）**：
   - `Order::edit()` / `Order::add()` / `Order::autosaveDraft()` / `Order::submitDraft()` / `Order::resubmitIndex()` / `Order::doPassOrder()` / `Order::shenhe()` / `HistoryOrder::add()` / `DataStatistics` / `Operator` / `Products` / `Index::main()` 的并发锁序与 `is_deleted=0` 过滤已逐行代码复核并通过 `php -l`，未通过真实 HTTP 并发请求压测。
2. **明确未验证项（受本地隔离环境限制，未建测试库、未改库结构、未做浏览器手工验收）**：
   - **真实双连接 InnoDB 行锁/并发竞争测试**：本地 MySQL 仅存在 `crmneimao`（无独立测试库），按第二阶段规则不执行 `CREATE DATABASE` 或任何提交写库操作，因此以下并发场景仅完成了事务内状态竞态模拟与锁重试逻辑测试，**未完成双连接真实并行 `FOR UPDATE` 阻塞实测**：
     - 定时草稿清理脚本 vs 草稿转正/自动保存并行；
     - 失败单重提 vs 失败单物理删除并行；
     - 审核通过单软删除 vs 订单编辑/新建发货申请提交并行。
   - **浏览器端真实 UI 与菜单渲染验收**：未在浏览器打开页面执行人工点击验收，需按下方清单在本地或预发布环境人工验收后上线。

### 4.3 必要的人工页面验收清单

- [ ] **菜单与权限**：`admin` 与郭海波登录后，左侧「业绩订单」下可见「订单回收」且可打开列表；产品总监(`叶诗龙`)、普通业务员、其他财务账号登录后不可见菜单，且浏览器直接访问 `/admin/order/recycleindex`、`/admin/order/recycleDetails?id=xxx`、`/admin/order/restore`、`/admin/order/forceDelete` 均被拒绝。
- [ ] **列表按钮分工**：在全部订单(`index`)、导出订单(`exportindex`)、个人订单(`personindex`)、协同订单(`collabindex`)中，仅 `admin` 与郭海波显示「删除」按钮，产品总监与其他财务仍保留「编辑」等原共享权限；在审核失败(`failedindex`)中，仅 `admin` 与郭海波显示「删除」按钮；在待审核(`pendingindex`)中无删除入口。
- [ ] **软删除与只读详情**：郭海波在订单列表点击「删除」，填写含数字/手机号测试文本的删除原因提交，列表立即消失；进入「订单回收」可按订单号/客户/负责人/团队/删除人/删除时间筛选，**页面不显示联系方式搜索框**，客户名数字/联系方式/删除原因均脱敏；点击「详情」顶部显示只读回收横幅，页面所有表单控件不可保存、合同附件可受控预览。
- [ ] **恢复与统计联动**：点击「恢复」并填写备注，回收列表移除该单，常规订单列表、业绩统计、首页统计、发货选单恢复显示该单，审核状态保持原样，不产生新通知。
- [ ] **永久删除二次确认与阻断**：郭海波在回收页不显示「永久删除」按钮；`admin` 登录可见「永久删除」，输入错误订单号被拦、存在历史发货关联（含取消/软删发货单）被阻断并明确提示原因、无关联的测试回收单输入完整订单号后永久删除成功。
- [ ] **草稿与失败单回归**：业务员本人可在 `draftindex` 及 `add` 恢复弹窗正常删除自己草稿；无发货关联的审核失败单可由 `admin`/郭海波物理删除。

---

## 五、发布文件清单与缓存 / 常驻进程重载判断

### 5.1 线上发布文件清单（共 35 个生产文件；不含 `tests/` 与报告 `.md`）

- **新增（3 个）**：
  - `config/order_recycle.php`
  - `application/admin/service/OrderRecycleService.php`
  - `application/admin/view/order/recycleindex.html`
- **修改（32 个）**：
  - `public/cron/clear_order_drafts.php`
  - `application/admin/controller/Common.php`
  - `application/admin/controller/DataStatistics.php`
  - `application/admin/controller/HistoryOrder.php`
  - `application/admin/controller/Index.php`
  - `application/admin/controller/Operator.php`
  - `application/admin/controller/Order.php`
  - `application/admin/controller/Products.php`
  - `application/admin/model/Client.php`
  - `application/admin/model/ClientOrder.php`
  - `application/admin/service/AutumnBattleService.php`
  - `application/admin/service/CheckOrderService.php`
  - `application/admin/service/ClientFollowService.php`
  - `application/admin/service/ClientOrderService.php`
  - `application/admin/service/OrderContractAttachmentService.php`
  - `application/admin/service/OrderExportService.php`
  - `application/admin/service/OrderProductProfitAllocationService.php`
  - `application/admin/service/OrderProfitAchievementService.php`
  - `application/admin/service/OrderService.php`
  - `application/admin/service/PhonePrivacyService.php`
  - `application/admin/service/ShippingApplyService.php`
  - `application/admin/service/SuccessClientOrderService.php`
  - `application/admin/service/SupplyChainService.php`
  - `application/admin/service/WangchunAchievementService.php`
  - `application/admin/view/order/add.html`
  - `application/admin/view/order/collabindex.html`
  - `application/admin/view/order/details.html`
  - `application/admin/view/order/draftindex.html`
  - `application/admin/view/order/exportindex.html`
  - `application/admin/view/order/failedindex.html`
  - `application/admin/view/order/index.html`
  - `application/admin/view/order/personindex.html`

### 5.2 缓存与常驻进程重载判断

| 组件 / 进程 | 是否需要清理或重载 | 具体判断依据 |
|---|---|---|
| ThinkPHP 模板编译缓存（`runtime/temp/*.php`） | **需要清理** | 修改了 8 个现有 `view/order/*.html` 并新增 `recycleindex.html`，清理 `runtime/temp/` 可避免旧模板缓存导致缺少 `csrf_token` 或按钮条件未刷新 |
| PHP-FPM / OPcache | **建议平滑 reload PHP-FPM（或清 OPcache）** | 新增 `config/order_recycle.php` 与 `OrderRecycleService.php` 并更新 24 个 PHP 业务文件；若线上开启 `opcache.validate_timestamps=0`，必须 reload PHP-FPM 使新代码与新配置立即生效 |
| 权限菜单缓存（`AuthRule` / `authRule` / `authRuleList`） | **仅当线上调整 `auth_rule` 记录时需要清理** | 本次未改动表结构；若线上新增或修正 `Order/recycleindex` 菜单节点，需在后台清缓存或清对应 cache 键 |
| Redis 业务缓存 | **无需清订单业务缓存** | 全站核查确认无跨请求订单统计 Redis 缓存；`WangchunAchievementService` 与 `AutumnBattleService` 均实时查库计算 `stamp` |
| `export_operator_worker.php`（询盘导出 Worker） | **无需重启** | 代码核查确认该 Worker 仅处理 `crm_leads` 询盘导出，不引用 `crm_client_order` 或本次修改文件 |
| `conflict_worker.php`（Redis 查重 Worker） | **无需重启** | 代码核查确认该 Worker 仅处理线索查重，不引用 `crm_client_order` 或本次修改文件 |
| 宝塔计划任务 `public/cron/clear_order_drafts.php` | **无需额外重启，建议避开执行窗口发布** | 属定时短生命周期 CLI 脚本，文件覆盖后下次调度自动加载新逻辑；发布时错开每日清理时间窗口即可 |

---

## 六、用户上线前仍需在线上库核验的事项

1. **郭海波线上真实账号 ID（最关键）**  
   线上执行只读核验：
   ```sql
   SELECT admin_id, username, group_id, is_open FROM admin WHERE username LIKE '%郭海波%' OR group_id = 15;
   ```
   - **代码核对位置**：`config/order_recycle.php` 中的 `'approved_delete_whitelist_ids' => [1, 393]`（以及 `OrderRecycleService::DEFAULT_APPROVED_DELETE_WHITELIST_IDS` 兜底常量）。  
   - 若线上郭海波 `admin_id` 不为 `393`，**必须在发布前同步修改 `config/order_recycle.php`**（严禁改为放行整个 `group_id=15`）；同时确认 `is_open = 1`。
2. **线上菜单节点 `auth_rule`**  
   ```sql
   SELECT id, pid, href, title, menustatus, authopen FROM auth_rule WHERE href LIKE '%recycle%' OR title LIKE '%回收%';
   ```
   确认存在 `href = 'Order/recycleindex'`（大小写不敏感匹配）且 `menustatus = 1`、挂在「业绩订单」父菜单下。代码不硬编码 `id = 386`。
3. **线上 `crm_client_order` 字段与复合索引复核**  
   ```sql
   SHOW COLUMNS FROM crm_client_order WHERE Field IN ('is_deleted','deleted_by','deleted_at','delete_reason');
   SHOW INDEX FROM crm_client_order WHERE Key_name IN ('idx_is_deleted_deleted_at','idx_deleted_check_ordertime');
   ```
4. **线上历史状态组合分布只读盘点**  
   ```sql
   SELECT check_status, status, is_deleted, COUNT(*) AS cnt
   FROM crm_client_order
   GROUP BY check_status, status, is_deleted
   ORDER BY check_status, status;
   ```
   重点关注是否存在大量 `check_status = 0` 但 `status = '审核通过'/'3'` 或 `check_status = 0` 且 `status = '待审核'` 的异常记录（本版本已按从严分类保护，不会误物理删，但建议提前知悉分布）。

---

## 七、发布步骤与修正后的安全回退方案

### 7.1 推荐发布步骤

1. 避开 `public/cron/clear_order_drafts.php` 定时执行窗口，先完成第六节线上 4 项只读核验；如线上郭海波 `admin_id != 393`，先调整 `config/order_recycle.php`。
2. 备份线上待覆盖的 32 个旧业务文件（保留时间戳备份包）。
3. 部署 35 个生产文件（3 个新增 + 32 个修改）。
4. 清理 `runtime/temp/` 模板编译缓存，并平滑 reload PHP-FPM（清 OPcache）。
5. 使用 `admin`、郭海波、产品总监及 1 个普通业务员账号，按 4.3 节人工验收清单快速冒烟验证（使用测试单或在确认后恢复）。

### 7.2 修正后的安全回退方案（严禁盲目“直接回退旧代码”）

> **重要风险修正（相对早期只读报告）**：  
> **一旦线上已经产生 `is_deleted = 1` 的软删除订单，绝对禁止直接将全量代码回退到不识别 `is_deleted` 的旧版本！**  
> 原因有二：  
> 1）旧版列表、导出、业绩统计、客户聚合、发货选单均无 `is_deleted = 0` 过滤，回退旧代码会导致所有已移入回收站的订单瞬间重新暴露在正常列表、业绩报表与发货选单中，造成财务与业务数据错乱；  
> 2）旧版 `Order::del()` 与 `clear_order_drafts.php` 不识别 `is_deleted` 与从严状态分类，回退后可能重新开放原物理删除入口或引发误删。

请按上线后是否已产生 `is_deleted = 1` 数据，分场景执行安全处置：

#### 场景 A：尚未产生任何 `is_deleted = 1` 数据（核验 `SELECT COUNT(*) FROM crm_client_order WHERE is_deleted = 1` 结果为 `0`）
- 可安全回退全部 32 个修改文件并移除新增的 3 个生产文件，清 `runtime/temp/` 并 reload PHP-FPM；数据库 4 个软删除字段与索引保持保留（默认值 `0`/`NULL` 与旧代码完全兼容，无需 `DROP COLUMN`）。

#### 场景 B：已产生 `is_deleted = 1` 数据，但发现订单回收或删除流程存在非预期问题（**推荐止血方案：保留过滤 + 应急补丁暂停写入入口，而非回退旧代码**）
1. **立即止血（保留全站 `is_deleted = 0` 软删除过滤与历史发货追溯读取，阻断任何新增删除/恢复/永久删除写入）**：
   - 保留所有已上线的 `is_deleted = 0` 查询过滤文件（20 个 Service/Model/Controller + `Order.php` 读过滤 + `Index.php` 统计过滤）以及历史发货追溯读取逻辑，**不回退到无过滤旧版**；
   - **明确注意事项（不可仅靠改白名单止血）**：
     - 将 `config/order_recycle.php` 中 `approved_delete_whitelist_ids` 设为 `[]` 时，`OrderRecycleService::getApprovedDeleteWhitelistIds()` 会兜底返回 `[1]`，**不是禁用开关**；
     - 设为 `[1]` 只会移除郭海波（`393`）的权限，超级管理员 `admin(1)` 仍可执行软删除、审核失败单物理删除与恢复；
     - 回收站永久删除由 `OrderRecycleService::canForceDeleteOrder()` 独立校验 `admin(1)`（且 `username === 'admin'`），不依赖 `approved_delete_whitelist_ids`。
   - **正确应急补丁步骤**：临时在删除（`Order::del()`）、恢复（`Order::restore()`）、永久删除（`Order::forceDelete()`）等变更入口统一拒绝执行并返回维护提示，必要时另行在宝塔面板暂停草稿清理计划任务 `public/cron/clear_order_drafts.php`（切勿仅修改白名单配置就认定已停止写入）；
   - 如此既保证已软删订单**不会重回正常报表和发货选单**且历史发货追溯不断裂，又保证**不会继续触发任何误删、误恢复或永久删除**。
2. **定向热修复或有序恢复**：
   - 定位具体问题后，在当前分支上打最小热修复补丁上线；
   - 如业务决定彻底放弃软删除并回到旧版逻辑，**必须先由 `admin` 通过 `Order/restore`（或经审批的 SQL）将全部 `is_deleted = 1` 订单核实处理完毕（全部恢复为 `is_deleted = 0` 并确认业务口径一致）**，再次确认 `SELECT COUNT(*) FROM crm_client_order WHERE is_deleted = 1` 为 `0` 后，才允许回退旧代码。

---

## 八、本阶段停止确认

- 已完成本地代码实施、模板改造、27 个 PHP 文件语法检查、158 项隔离事务回滚自动化测试及本阶段实施报告。
- 原只读复核报告《内贸CRM_仅审核通过订单软删除_实施前只读复核报告.md》与用户原有未提交修改已完整保留。
- 按授权要求，本阶段在此停止：**未提交（commit）、未推送（push）、未部署（deploy）、未改动任何本地或线上数据库结构与业务数据**。
