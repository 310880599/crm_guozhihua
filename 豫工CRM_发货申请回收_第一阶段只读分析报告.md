# 豫工CRM 发货申请回收 第一阶段只读分析报告

- 分析日期：2026-12-28
- 分析性质：只读分析与实施设计。本阶段未修改业务代码、配置、模板、测试、菜单、数据库、Redis 或 Session。
- 结论摘要：菜单 `Ship/recycleShip` 已存在且已启用，但 `Ship` 控制器没有对应方法，请求落入 `Common::_empty()`。推荐在 `Ship` 上新增 `recycleShip`、`recycleDetail`、`restoreApply` 三个入口，复用 `ShippingApplyService` 的既有能力与 `apply_detail.html` 详情模板，恢复审计写入 `crm_shipping_approval_log`。**不需要数据库变更。**

---

## 1. 实际基线、环境及分析前后 git status

### 1.1 工作区与 Git

| 项目 | 实际值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`（与预期一致） |
| 分支 | `master`，跟踪 `github3/master`，无领先或落后提示 |
| HEAD | `3dcc5a9abe40ecdb740013b737b42be72b06c384` |

最近提交：

| 提交 | 时间 | 说明 |
|---|---|---|
| `3dcc5a9abe40ecdb740013b737b42be72b06c384` | 2026-12-28 14:30:14 | 发货管理的草稿箱的每一行的删除草稿按钮，有隐藏状态改成直接显示 |
| `7b22708557df7c9b356669725b511f77c8c842c1` | 2026-12-28 14:14:51 | 内贸CRM：完成订单回收与发货流程联动，隔离测试通过，本地页面初步验证 |
| `30e230ee119f4cd5f3aeb17c9a28465ea7479208` | 2026-12-26 14:56:47 | 内贸CRM：供应链产品排行新增单数，支持单数排序并同步Excel导出 |
| `dd744d8b34c42789446f9d52a89b9a926b77ad50` | 2026-12-26 11:56:08 | 内贸CRM全站统计改造：修复控制面板ThinkPHP模板编译语法错误，本地页面验证通过 |
| `245fcb940f35ec08a944b880efc4eb289992ce02` | 2026-12-26 10:59:01 | 内贸CRM全站统计准确性与软删除适配：全部代码补修完成，681项自动化测试通过，待页面验收 |

`3dcc5a9` 只修改 `application/admin/view/ship/draft_ship.html` 的操作列宽度（现为 360）。`7b22708` 包含订单回收与发货流程联动的实现。本报告全部源码结论基于当前工作区。

### 1.2 git status

- 分析前：`git status --porcelain=v1 -uall` 输出为空，工作区干净。
- 分析后：预期仅新增本报告一个未跟踪文件 `?? 豫工CRM_发货申请回收_第一阶段只读分析报告.md`。写入后另行核验。

### 1.3 项目与本地环境

| 项目 | 实际值 |
|---|---|
| 项目识别 | 文档与提交均标明内贸CRM；`Common::ORG` 含“豫工”；本地库名 `crmneimao` |
| 框架 | ThinkPHP 5.1（`topthink/framework 5.1.*`），PHP 7.4.3 |
| 站点 | Nginx 虚拟主机 `guoneizuixinone.hnyugong.com`，根目录 `public/`，hosts 指向 `127.0.0.1` |
| MySQL | `127.0.0.1:3306`，库 `crmneimao`，前缀为空；MySQL 5.7.26；InnoDB；`REPEATABLE-READ`；`innodb_lock_wait_timeout=120` |
| sql_mode | `STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION` |
| Redis 缓存 | `127.0.0.1:26739`，select 1，前缀 `crm_in_` |
| Session | Redis `127.0.0.1:26739`，select 1，`auto_start=true` |
| 队列 | Redis `127.0.0.1:26739`，select 1 |
| 应用配置 | `app_debug=true`，`url_convert=true`，`url_html_suffix=html`，`action_suffix=''` |
| 发货提交开关 | `config/shipping_submit.php` 为 `enabled=true`（本地设置） |
| 订单回收配置 | `config/order_recycle.php`：`super_admin_id=1`，`approved_delete_whitelist_ids=[1,393]` |

数据库核验通过本地 MySQL 客户端执行，仅使用 SELECT、SHOW、EXPLAIN。未连接 Redis，未启动应用，未访问页面，未运行测试脚本。

### 1.4 已读文档与时效

| 文档 | 采用方式 |
|---|---|
| `豫工CRM_发货管理V2_开发执行与验收说明书.md`（V1.6） | 业务规则依据。其进度登记仍停在 `30e230e`，BR-25/BR-26 标为待开发；当前 `7b22708` 已实现订单回收联动，故实现现状以源码为准 |
| `豫工CRM_订单回收与现有发货流程联动专项_第一阶段只读分析报告.md` | 锁序与 O-01～O-12 观察项线索 |
| `豫工CRM_订单回收与现有发货流程联动专项_第二阶段实施报告.md` | 联动实现范围与隔离测试方式线索。历史测试成绩不作为本次实测 |

---

## 2. 用户已建菜单的实际地址和记录

### 2.1 auth_rule 记录

| 字段 | 值 |
|---|---|
| id | 387（仅作记录，代码中不硬编码） |
| title | 发货申请回收 |
| href | `Ship/recycleShip` |
| pid | 372，父级 `Ship` / 发货管理 |
| type / status | 1 / 1 |
| authopen | 0（后台界面含义为“是否验证权限：是”） |
| menustatus | 1（显示） |
| sort | 58 |
| addtime | 1798443974（2026-12-28 15:46:14） |
| zt | NULL |
| 子节点 | 无 |

同级菜单：`createShip`(50)、`myShip`(51)、`pendingShip`(52)、`failedShip`(53)、`draftShip`(54)、`allShip`(55)、`exportShip`(56)、`configShip`(57)、`recycleShip`(58)。`Ship/exportShip` 同样没有对应控制器方法，与本次无关。

### 2.2 路由与大小写

- `route/route.php` 没有 Ship 自定义路由，按模块默认分发。
- `Index.php` 用 `url($val['href'])` 生成菜单地址；`url_convert=true` 使地址转为小写，得到 `/admin/ship/recycleship.html`，与截图一致。
- PHP 方法名不区分大小写，`recycleship` 会命中 `Ship::recycleShip()`。
- `auth_rule.href` 为 `utf8_general_ci`，`Common` 用小写 `ship/recycleship` 查询可以匹配到 387。
- 项目约定：控制器方法为驼峰 `xxxShip`，视图为下划线 `ship/xxx_ship.html`。因此承接方法为 `Ship::recycleShip()`，视图为 `application/admin/view/ship/recycle_ship.html`。

### 2.3 页面不可用的真实原因

`application/admin/controller/Ship.php` 中不存在 `recycleShip` 方法，也不存在 `recycle_ship.html`。ThinkPHP 的 `Module` 分发在方法不存在时调用 `Common::_empty()`（第 243 行），返回“空操作，返回上次访问页面中...”。菜单本身的地址、父级和启用状态均正常。

### 2.4 角色授权

- 所有 `auth_group.rules` 均不包含 387。
- 拥有发货管理父菜单的角色：10 普通员工、11 主管、13 产品总监、14 产品经理、18 产经加检委。这些角色同时拥有 `failedShip`、`draftShip`、`allShip`，但没有 `recycleShip`。
- 角色 1 超级管理员的 rules 不含发货菜单；`admin_id=1` 在 `Index.php` 与 `Common.php` 中直接绕过节点检查，因此可见且可访问。
- 本地 `group_id=1` 或 `username=admin` 的账号只有 `admin_id=1`，且 `is_open=1`。

结论：当前菜单可见范围与首期权限一致，无需调整菜单数据。

### 2.5 最小调整建议（不执行）

1. 保持不向任何角色授予该菜单。
2. 可选加固：在 `Index.php` 中参照 `order/recycleindex`，按 href 字符串 `ship/recycleship` 过滤，仅指定且启用的 `admin_id=1` 显示。这样即使日后误勾选授权，其他角色也看不到入口。此项列为待确认，不作为必需改动。
3. `Common::initialize()` 对未登记在 `auth_rule` 的子动作不拦截。新增的 `recycleDetail`、`restoreApply` 必须在 Controller 与 Service 内自行鉴权。不为这两个子动作新增 `auth_rule` 节点。

---

## 3. 当前删除、详情、权限、审计与恢复相关源码证据

以下行号以当前工作区为准。`Service` 指 `application/admin/service/ShippingApplyService.php`，`Ship` 指 `application/admin/controller/Ship.php`。

### 3.1 状态定义

| status | 数据库注释 | `mapApplyStatusText`（Service 12733） | 是否占量 | 是否进入回收 |
|---|---|---|---|---|
| 0 | 草稿 | 草稿 | 否 | 是 |
| 10 | 待产品经理审核 | 待产品经理审核 | 是 | 否 |
| 20 | 产品经理驳回 | 产品经理驳回 | 否 | 是 |
| 30 | 待产品总监审核 | 待产品总监审核 | 是 | 否 |
| 40 | 产品总监驳回 | 产品总监驳回 | 否 | 是 |
| 50 | 审核通过 | 审批通过 | 是 | 否 |
| 60 | 已取消 | 已取消 | 否 | 否 |
| 其他 | — | 状态待确认(n) | 否 | 否 |

相关常量：`occupiedStatuses = [10,30,50]`（Service 13）；`FAILED_APPLY_LIST_STATUSES = [20,40]`；`MY_APPLY_LIST_STATUSES = [10,30,50,60]`；`HISTORICAL_SUBMIT_SUCCESS_STATUSES = [10,20,30,40,50,60]`。

### 3.2 权限判定

| 方法 | 口径 | 是否可用于回收 |
|---|---|---|
| `isShippingApplySuperAdmin`（Service 65） | `admin_id=1` 或 `group_id=1` 或 `username=admin`，不检查 `is_open` | 否 |
| `isDesignatedFailedApplyAdmin`（Service 104） | 仅 `admin_id===1` 且 `is_open===1` | 是 |
| `isDesignatedAllApplyAdmin`（Service 155） | 委托上一项 | 是 |
| `ShippingConfigService::isShippingConfigAdmin` | 宽松超管口径 | 否 |
| `OrderRecycleService::canAccessRecycleBin` | 订单删除白名单 `[1,393]` | 否 |

`getCurrentAdminInfo`（Service 165）从 `session('aid')` 读取并回查 `admin` 表，本身不拒绝停用账号。`Admin` 登录时检查 `is_open`，但已登录会话在账号被停用后不会被 `Common` 拦截，因此回收入口必须每次实时校验 `is_open`。

`Ship::allShip`（244）与 `Ship::deleteRejectedApply`（367）是现成的指定管理员入口范式：身份只取 Session，丢弃客户端身份字段，Service 再次独立鉴权。

### 3.3 草稿软删除

- 入口：`Ship::draftShip` POST `op=delete_draft`（192），无独立 CSRF（既有观察项 O-05）。
- `deleteDraft`（Service 1193）：事务内仅对申请主表 `FOR UPDATE`；申请人本人或 `isShippingApplySuperAdmin` 可删；要求 `status=0` 且未删除。
- 写入：`is_deleted=1`、`deleted_by`、`deleted_at`、`update_time`。
- 审计：同事务插入 `crm_shipping_approval_log`，`action=delete_draft`，`task_id=NULL`，`operator_role` 为 `system_admin` 或 `applicant`，`before_status=after_status=0`，opinion 为 JSON（`apply_no`、`original_applicant_id`、`original_applicant_name`、`is_deleted_before/after`）。审计失败整体回滚。

### 3.4 审核失败申请受控软删除

- 入口：`Ship::deleteRejectedApply`（367），仅 POST，独立 CSRF `ship_delete_rejected_csrf`。
- `softDeleteRejectedApply`（Service 7648）：仅指定管理员；事务内只锁申请主表，注释明确为避免与保存、再提交的“订单→申请”锁序反向。
- 写入字段与草稿删除相同（`updateSoftDeleteRejectedApplyRow` 8172）。
- 审计：`action=delete_rejected`，opinion 含 `apply_no`、`original_applicant_id`、`operator_admin_id`、前后状态、`approval_round`、`delete_reason`、`deleted_at`、`is_deleted_before/after`。
- COMMIT 异常返回 `result_uncertain=true`，不在同连接复查、不自动重试。`recoverDeleteRejectedAfterCommitUncertainty`（7866）已不在调用链上。
- 事务内的第二次身份校验复用了事务前取得的 `$admin` 元数据。恢复实现应改为事务内重新查库。

### 3.5 统一详情

- `Ship::applyDetail`（928）：仅查看；`readonly=1` 只收紧展示；调用 `maskShippingOutput`；仅在可审批时签发审批 CSRF；渲染 `ship/apply_detail`。
- `getApplyDetailForView`（Service 12201）：第 12230 行拒绝任何 `is_deleted!=0` 的记录。`status=0` 进入草稿分支，其余经 `resolveApplyViewAccess`。
- `canViewDraftDetail`（12358）：要求 `status=0`、`is_deleted=0`、查看者启用，且为申请人或超管。
- `buildDraftDetailForView`（12380）：只读已保存申请与明细；不输出审批阈值、路线、轮次；`is_draft_view=true`；采购价可见；不签发审批。
- `resolveApplyViewAccess`（13110）：申请人可看全部采购价；待审产品经理只看本人行；待审总监可看全部；指定管理员仅在 `is_deleted=0` 且 `approval_round>0` 时以 `designated_all_apply_admin` 查看全部采购价。
- `formatApplyItemsForView`（12565）：只用已保存明细，空价格保持 null，按权限隐藏采购价。
- 审批进度只加载当前轮次任务（12261）；日志加载全部轮次（12273）。
- `buildApplyDetailOrderLinkNotice`（12465）：文案引导用户“返回草稿箱/审核失败列表继续办理”，不适合直接用于回收详情。
- `canRedirectEditToReadonlyDetail`（12513）拒绝已删除记录。

### 3.6 订单回收联动

- `ORDER_LINK_*`（Service 1461）：`normal`、`recycled`、`missing`、`ineligible`、`unknown`。
- `classifyLinkedOrderState`（1525）以 `crm_client_order.is_deleted` 和 `check_status=2` 判定。
- `loadLinkedOrderStateMap`（1567）批量读取，查询失败整体为 `unknown`。
- `listDrafts` 仅在 `normal` 时给出 `can_edit_draft=1`；`listFailedApplies` 的 `can_edit_rejected` 要求订单 `normal`、存在本轮快照且为申请人本人。
- 写路径 `saveDraft`、`submitApply`、`saveRejectedApply`、`resubmitRejectedApply`、`decideApply` 在锁内校验订单资格。

### 3.7 编辑与再次提交门禁

- `getDraftForEdit`（371）：草稿、未删除、申请人或超管，并校验订单可办理。
- `submitApply`：仅申请人本人提交（BR-24）。
- `assertRejectedApplyEditableIdentity`（11110）：仅申请人本人，`approval_round>=1`，`order_id>0`。
- `assertRejectedEditSubmitSnapshotGate`（11143）：本轮 submit 快照必须存在、完整且身份一致。
- `assertResubmitIdentityAndState`（9342）、`assertResubmitOldRoundSubmitSnapshotGate`（9379）同口径。
- 驳回编辑的 `work_hash` 版本取最近一条 `edit_rejected` 日志 ID（11292），不包含 `update_time` 与删除字段。

### 3.8 脱敏

- 列表：`PhonePrivacyService::maskShippingApplyList`（1006）按 `_mask_order_id` 批量加载订单负责人，只处理 `customer_name`/`cname`。
- 详情：`Ship::maskShippingOutput`（2045）调用 `maskShippingHeader`（967），处理电话与客户名称。
- `FULL_PHONE_ACCESS_ADMIN_IDS = [1,395]`；`currentIdentity` 要求账号启用且 Session 用户名一致。`admin_id=1` 在正常身份下可见完整信息，但仍须经过同一脱敏入口。

### 3.9 审计日志消费方

| 消费位置 | 过滤方式 | 新增恢复动作的影响 |
|---|---|---|
| `formatApprovalLogsForView`（13026） | 隐藏 `pm_substitute_*`、`submit_finance_cc_anomaly`、`delete_draft`、`delete_rejected`；未知动作显示“操作记录(action)” | 必须加入隐藏列表，否则恢复后的普通详情会出现该记录 |
| `findResubmitAuditForRound`（10730） | 仅 `resubmit` | 无 |
| `findLatestEditRejectedLogId`（11292） | 仅 `edit_rejected` | 无 |
| `loadLatestRejectReasonForRound`（11312） | 仅驳回动作 | 无 |
| `loadApprovalLogsForTaskCurrentRead`（14902） | 按 `task_id` | 恢复日志 `task_id=NULL`，无影响 |
| `ShippingApplyRoundBackfillService` | 只匹配 submit、驳回与 `snapshot_backfill`；写能力关闭 | 无 |

### 3.10 快照、占量与订单回收

- `ShippingApplyRoundSnapshotService` 只插入快照；`HEADER_KEYS` 不含删除字段和 `update_time`。
- `calcAppliedQtyMap`（1642）与 `calcAppliedQtyMapForSubmit`（4485）都只统计 `10/30/50`。
- `OrderRecycleService`（456）统计订单下全部发货申请（含已删除）以阻断订单物理删除。
- `OrderRecycleService::restoreOrder`（1022）先保存原删除元数据，再清空软删除字段并写审计。可借鉴其思路，但其 `crm_operation_log` 面向客户/订单，没有发货申请 ID 索引，不适合作为发货恢复审计。
- 订单恢复不会撤销发货申请自身的软删除。

### 3.11 角标与页面刷新

- `countFailedAppliesForBadge`（7595）：`is_deleted=0 AND status IN (20,40)`；指定管理员统计全公司，其他人仅本人。
- `public/static/admin/js/failed_ship_badge.js`：60 秒轮询，暴露 `window.crmRefreshFailedShipBadge`。
- `failed_ship.html` 暴露 `window.refreshFailedShipList`，并有向上查找角标刷新函数的逻辑。
- `draft_ship.html` 没有对外刷新函数。
- 后台为 iframe 多标签（`tab.js`），切换标签不自动刷新。

---

## 4. 已确认需求与实现缺口

| 需求 | 现状 | 缺口 |
|---|---|---|
| 回收菜单页面 | 菜单存在，无方法与视图 | 新增 `recycleShip` 与 `recycle_ship.html` |
| 回收池 `is_deleted=1 AND status IN (0,20,40)` | 所有现有列表都固定 `is_deleted=0` | 新增独立列表查询 |
| 异常已删除状态排除并登记 | 无 | 白名单过滤与异常日志登记 |
| 仅启用的 `admin_id=1` | 已有 `isDesignatedFailedApplyAdmin` | 在三个新入口及 Service 中使用 |
| 删除人、删除时间 | 字段存在，列表未展示 | 批量解析删除人显示名 |
| 已删除申请只读详情 | 现有详情一律拒绝已删除记录 | 独立回收详情入口与组装复用 |
| 恢复 | 无任何恢复实现 | 新增恢复接口、事务与审计 |
| 恢复 CSRF | 无 | 新增独立 CSRF 键 |
| 旧页面防误操作 | 无 | 删除版本校验与过期提示 |
| 恢复后联动刷新 | 草稿箱无外部刷新入口 | 补充刷新钩子 |

现有字段足以支撑列表：`apply_no`、`order_no`、`customer_name`、`applicant_id/name`、`status`、`deleted_by`、`deleted_at`、`order_id`。

---

## 5. 回收列表、详情、恢复的推荐方案及权限隔离

### 5.1 总体结构

| 功能 | Controller | Service | 视图 |
|---|---|---|---|
| 回收列表 | `Ship::recycleShip` | `listRecycledApplies` | 新增 `ship/recycle_ship.html` |
| 回收详情 | `Ship::recycleDetail` | `getRecycledApplyDetailForView` | 复用 `ship/apply_detail.html` |
| 恢复 | `Ship::restoreApply` | `restoreRecycledApply` | 列表内确认框 |

Service 方法建议放在 `ShippingApplyService` 内，直接复用其受保护的订单状态、明细格式化、日志格式化与事务辅助方法，并沿用现有测试的 Mock 方式。若希望控制单文件体积，也可改为新建继承 `ShippingApplyService` 的 `ShippingApplyRecycleService`，设计内容不变。

新增常量：

- `RECYCLE_APPLY_STATUSES = [0, 20, 40]`
- `RESTORE_APPLY_AUDIT_ACTION = 'restore_apply'`

### 5.2 权限隔离

1. 新增语义化包装 `isDesignatedRecycleApplyAdmin($adminId)`，内部委托 `isDesignatedFailedApplyAdmin`，不引入第二套口径。
2. Controller 三个入口都先用 `normalizeSubmitSessionAid(getSubmitSessionAid())` 取 Session 身份并校验。
3. Service 三个方法各自重新读取当前管理员并校验，不依赖 Controller 已校验。
4. 恢复事务内在取得申请行锁后，再次从数据库读取 `admin_id=1` 的 `is_open`。
5. 只读取白名单参数（列表筛选字段、`apply_id`、`recycle_version`、`csrf_token`），其余客户端字段一律忽略。
6. 不修改 `getApplyDetailForView` 的 `is_deleted` 拒绝、`canViewDraftDetail`、`resolveApplyViewAccess`、`canRedirectEditToReadonlyDetail` 及原有列表、编辑、审批、删除权限。

### 5.3 回收列表

**接口**：`GET /admin/ship/recycleship.html` 渲染页面并签发恢复 CSRF；`POST` 仅接受 `op=list`，其他 `op` 拒绝。

**固定条件**：`is_deleted = 1 AND status IN (0, 20, 40)`，不限申请人。

**筛选**（参数名 `recycle_type`，使用命名值，避免 `0` 与空值混淆）：

| 值 | 含义 | 状态 |
|---|---|---|
| 空或 `all` | 全部 | 0, 20, 40 |
| `draft` | 草稿 | 0 |
| `failed` | 审核失败 | 20, 40 |
| `pm_rejected` | 产品经理驳回 | 20 |
| `director_rejected` | 产品总监驳回 | 40 |

其他值拒绝。

**搜索**（沿用现有页面已有条件）：

- `keyword`：申请编号 / 订单编号 / 客户名称，最长 100。
- `applicant_name`：申请人姓名快照模糊匹配。
- `start_time` / `end_time`：按 `deleted_at` 的删除日期范围。

参数类型校验沿用 `listAllApplies` 的严格方式。

**分页与总数**：在同一个查询对象上构造全部条件，`clone` 后分别 count 与取页。`limit` 默认 10、最大 100。排序 `deleted_at DESC, id DESC`；`deleted_at` 为 NULL 的记录排在末尾，同值按 `id` 稳定排序。

**列**：发货申请编号、关联订单编号、客户名称、申请人、删除前状态、删除人、删除时间、关联订单状态、操作。

**批量读取**：

- 关联订单状态：`loadLinkedOrderStateMap`。
- 删除人：按本页 `deleted_by` 一次查询 `admin` 的 `admin_id, username, is_open`。
- 删除/恢复生命周期日志：按本页申请 ID 一次查询，用于删除人兜底与版本计算。
- 脱敏：`PhonePrivacyService::maskShippingApplyList`。列表不输出电话、地址和价格。

**删除人显示**：

| 情况 | 显示 |
|---|---|
| 账号存在且启用 | `username` |
| 账号停用 | `username（已停用）` |
| 账号不存在，且匹配的删除日志有姓名 | `日志姓名（账号不存在）` |
| 账号不存在且无日志姓名 | `账号#ID（账号不存在）` |
| `deleted_by` 为空 | 未知 |

删除人查询失败时降级为 `账号#ID`，申请记录照常返回。`deleted_at` 为空显示 `-`。

**关联订单状态**：`normal` 在页面显示“正常”，其余沿用既有文案。

**操作列**：`fixed: 'right'`，宽度建议 200，直接显示“查看详情”“恢复”两个按钮。第二阶段在浏览器中核对按钮未被折叠。

**异常登记**：列表本身只按白名单查询。详情或恢复遇到 `is_deleted=1` 但状态不在白名单、或 `is_deleted` 为 0/1 以外的值时，拒绝操作并写应用日志（仅记录申请 ID 与状态）。列表加载第 1 页时可附带一次只读探测，发现异常写应用日志；探测失败不影响列表。不向业务表写异常记录。

### 5.4 回收只读详情

**入口隔离**：使用独立动作 `Ship::recycleDetail?id=N`，仅 GET。`Ship::applyDetail` 保持原样，普通详情即使带 `readonly=1` 或其他参数也读不到已删除记录。

**Service 流程** `getRecycledApplyDetailForView($applyId)`：

1. 校验指定且启用的管理员，失败返回“无权查看或记录不存在”。
2. 严格解析正整数 ID 并读取申请。
3. 记录不存在：返回无权或不存在。
4. `is_deleted=0`：返回过期结果“该发货申请已恢复或不在回收中，请刷新回收列表”，不返回业务内容。
5. `is_deleted=1` 但状态不在 0/20/40：登记异常并拒绝。
6. 通过后调用共享的只读组装逻辑。

**组装复用方式**：把现有详情中“鉴权之后的数据组装”抽成受保护方法，原鉴权路径不变。

- `buildDraftDetailForView` 保留 `canViewDraftDetail` 校验，其后内容移入 `assembleDraftDetailForView($apply, $viewerId)`。
- `getApplyDetailForView` 保留原有拒绝与 `resolveApplyViewAccess`，其后内容移入 `assembleFormalDetailForView($apply, $viewerId, $access, $readonlyLink, $enableApproval = true)`。
- 回收详情调用组装方法时关闭审批上下文计算，并在返回前再次强制清空审批字段。
- 不采用“复制一行并把 `is_deleted` 改成 0 再走原鉴权”的做法，避免隐式绕过。

**采购价**：沿用 `admin_id=1` 在普通详情中的既有范围。草稿为 `applicant` 或 `super_admin`；失败申请为 `applicant` 或 `designated_all_apply_admin`；均经 `formatApplyItemsForView` 输出。若失败申请轮次异常（`<1`），回收详情仍可查看，轮次按实际值展示。

**展示规则**：

- 草稿：沿用草稿字段，不展示默认审批阈值、路线和轮次，隐藏审批进度。
- 失败申请：保留原状态、轮次、当前轮次审批进度和全部历史日志，与现有统一详情一致。
- 明细：只读 `crm_shipping_apply_item`，不读取实时订单产品。
- 缺失数据：无明细显示“暂无产品明细”；空价格显示 `-`；失效订单产品行仍显示申请保存的内容；无任务显示“暂无审批进度”。
- 快照：失败申请只读检查本轮 submit 快照。缺失或损坏时在顶部提示中说明“本轮提交快照缺失或异常，恢复后仍不能编辑或再次提交”。不输出快照原文，不补造。
- 订单：关联订单已回收、缺失或异常不影响查看。

**回收专用提示**：覆盖 `order_link_notice`，例如“该发货申请已删除，当前为回收只读详情。删除人：xxx，删除时间：xxx。恢复后将回到草稿箱/审核失败列表。”订单异常时追加“关联订单已移入订单回收，恢复后仍只能查看。”

**删除与恢复历史**：回收详情把 `delete_draft`、`delete_rejected`、`restore_apply` 格式化为可读条目，按日志 ID 合并进 `approval_logs`，复用现有“历史操作”表格。只提取删除原因等白名单字段，不输出原始 JSON。`pm_substitute_*` 等其他内部审计继续隐藏。

**无写入口**：

- Service 固定 `can_approve=false`、`approval_task_id=0`，并标记 `is_recycle_view=true`。
- Controller 再次清空审批字段，`decideCsrfTokenJson` 与 `decideUrlJson` 输出空字符串。
- 详情页不放恢复按钮，恢复只在列表操作列进行。
- 输出前调用 `maskShippingOutput`，随后将 `can_edit_phone` 置 0。

**模板最小调整**（`apply_detail.html`，均以服务端字段为条件，普通详情行为不变）：

- `is_recycle_view` 为真时强制不可审批，并跳过追加 `readonly=1` 的地址改写。
- 收到 `recycle_stale` 载荷时显示服务端提示，并通知父页面刷新回收列表。
- 新增脚本只使用现有联动测试 JS 桩支持的 jQuery 方法，避免破坏既有测试。

### 5.5 恢复

**接口**：`POST Ship/restoreApply`，参数仅 `apply_id`、`recycle_version`、`csrf_token`。

**CSRF**：新增独立 Session 键 `ship_restore_csrf`，规格与现有删除 CSRF 相同（64 位十六进制、绑定 aid、`hash_equals`）。仅在回收列表 GET 且鉴权通过后签发。签发失败时前端禁用恢复并提示刷新。

**确认框**：显示申请编号、删除前状态、恢复后去向。关联订单异常时提示恢复后仍只能查看。建议不要求填写恢复原因（待确认）。

**恢复效果**：

| 原状态 | 恢复后 | 去向 |
|---|---|---|
| 0 | 0 | 草稿箱 |
| 20 | 20 | 审核失败列表 |
| 40 | 40 | 审核失败列表 |

不改 `status`、`current_stage`、`approval_round`、`submit_token`、`submit_payload_hash`、明细、任务、替代授权、快照、抄送和订单。不触发提交、再提交、审批、通知或厂家流程。

**恢复后的业务限制**：完全由原有门禁继续生效。

- 订单正常：由原合法用户按原规则人工办理。
- 订单已回收、缺失、不合格或无法确认：允许恢复，恢复后原列表与写接口继续限制为只读。
- 缺快照的失败申请：允许恢复，编辑与再提交仍被快照门禁拦截。
- 管理员恢复他人申请后，不会获得代为编辑失败申请或代为提交的权限。

---

## 6. 元数据、审计、事务、锁序与幂等方案

### 6.1 删除字段处理

| 字段 | 恢复时 | 说明 |
|---|---|---|
| `is_deleted` | 置 0 | 撤销软删除 |
| `deleted_by` | 置 NULL | 主表只表示当前删除状态；原值写入恢复审计 |
| `deleted_at` | 置 NULL | 同上 |
| `update_time` | 建议更新为恢复时间 | 与两次删除操作的写法一致；草稿箱按 `update_time` 倒序，恢复的草稿会出现在前面。原值写入恢复审计。待确认 |

当前未删除记录的 `deleted_by`、`deleted_at` 均为 NULL，清空后保持这一约定。

### 6.2 恢复审计

复用 `crm_shipping_approval_log`，追加一条新记录，不修改任何旧日志和快照。

| 字段 | 值 |
|---|---|
| `shipping_apply_id` | 申请 ID |
| `task_id` | NULL |
| `operator_id` / `operator_name` | 恢复操作者及其姓名快照 |
| `operator_role` | `system_admin` |
| `action` | `restore_apply` |
| `before_status` / `after_status` | 均为恢复前状态 |
| `create_time` | 恢复时间 |
| `opinion` | 下述 JSON |

```json
{
  "apply_no": "FH202611260002",
  "original_applicant_id": 394,
  "operator_admin_id": 1,
  "before_status": 20,
  "after_status": 20,
  "current_stage": 0,
  "approval_round": 1,
  "prev_deleted_by": 1,
  "prev_deleted_by_name": "admin",
  "prev_deleted_at": "2026-11-26 12:03:55",
  "prev_delete_log_id": 26,
  "prev_update_time": "2026-11-26 12:03:55",
  "restored_at": "2026-12-28 16:00:00",
  "is_deleted_before": 1,
  "is_deleted_after": 0
}
```

- 原删除历史有两处来源：原删除日志本身保留；恢复日志再保存一份删除人与删除时间，并以 `prev_delete_log_id` 关联。
- 删除原因留在原删除日志中，不重复拷贝，控制长度。
- 长度按现有删除审计的 `strlen<=1000` 且 `mb_strlen<=1000` 校验，超长则失败回滚。
- 若历史数据缺少删除日志，仍允许恢复，`prev_delete_log_id` 记 0，并保存主表上的原删除字段。
- 反复删除与恢复时，每次操作各追加一条日志，按 `id` 顺序形成完整历史。
- `formatApprovalLogsForView` 将 `restore_apply` 加入隐藏列表，普通详情不展示。回收详情单独展示。

### 6.3 事务流程

```text
事务外：校验管理员、apply_id、recycle_version 格式
BEGIN
  1. SELECT ... FROM crm_shipping_apply WHERE id=? FOR UPDATE   （事务内第一条语句）
  2. 重新读取 admin_id=1 的 is_open
  3. 校验记录存在、is_deleted=1、status IN (0,20,40)
  4. 读取该申请最近一条生命周期日志，重算 recycle_version 并比对
  5. 保存原删除元数据
  6. UPDATE crm_shipping_apply SET is_deleted=0, deleted_by=NULL, deleted_at=NULL, update_time=?
     WHERE id=? AND is_deleted=1 AND status=? AND approval_round=?
     affected 必须为 1
  7. INSERT restore_apply 审计，insertGetId 必须 > 0
COMMIT
事务外：读取关联订单状态，组装成功提示
```

- 申请行锁必须是事务内第一条语句。REPEATABLE-READ 下，之后的普通读取会在拿到锁之后建立快照，能看到此前已提交的生命周期日志。
- 恢复与审计在同一事务提交。任一步失败回滚，返回明确失败。
- 对外只暴露白名单业务提示，数据库异常写应用日志并返回通用失败。
- 提交成功后的订单状态读取单独捕获异常，失败时按 `unknown` 提示，不改变已成功的结果。

### 6.4 锁顺序

| 现有操作 | 锁顺序 |
|---|---|
| `saveDraft` | 订单 → 订单明细 → 申请 |
| `submitApply` | token 查锁 → 订单 → 订单明细 → 申请 → 申请明细 → 替代授权 |
| `saveRejectedApply` | 订单 → 订单明细 → 申请 → 申请明细 |
| `resubmitRejectedApply` | token 查锁 → 订单 → 订单明细 → 申请 → 申请明细 → 替代授权 |
| `decideApply` | 订单 → 申请 → 任务 |
| `lockPmSubstituteDraftContext` | 订单 → 订单明细 → 申请 → 申请明细 |
| `deleteDraft` / `softDeleteRejectedApply` | 仅申请主表 |
| 订单恢复 | 订单 |

恢复采用与两次删除相同的方式：**只锁申请主表主键行**，不锁订单、明细、任务或快照。审计插入发生在持有申请锁之后，与删除路径一致。这样不会引入“先申请后订单”的反向锁序。

订单状态不参与恢复资格判断，因此无需锁订单。订单在恢复前后发生变化时，后续业务操作仍由各自的锁内校验处理。

### 6.5 幂等、并发与旧页面

**删除版本 `recycle_version`**：列表每行返回一个 SHA-256 值，由申请 ID、`status`、`approval_round`、`deleted_by`、`deleted_at` 和最近一条生命周期日志（`delete_draft`/`delete_rejected`/`restore_apply`）的 ID 计算。它只用于一致性校验，不作为授权依据。恢复请求必须携带。

该版本可识别“旧页面停留期间，记录被恢复后又再次删除”的情况，即使两次删除发生在同一秒。

| 场景 | 结果 | 写入 |
|---|---|---|
| 正常恢复 | `code=0`，返回申请 ID、状态、去向、订单状态 | 主表更新 + 1 条审计 |
| 重复恢复 / 并发中的后到请求 | `code=-200`，`reason=not_in_recycle`，“该发货申请已恢复或不在回收中，请刷新回收列表” | 无 |
| 版本不一致 | `code=-200`，`reason=stale_version`，“该发货申请的删除记录已变化，请刷新后重新确认” | 无 |
| 状态不允许 | `code=-200`，`reason=not_recyclable`，并登记异常 | 无 |
| 记录不存在 | `code=-200`，`reason=not_found` | 无 |
| 锁等待超时或死锁 | 回滚，`code=-200`，“恢复失败，请稍后重试” | 无 |

并发恢复由主键行锁串行化，后到请求读到 `is_deleted=0` 后退出。条件更新提供第二道保护。

与其他操作竞争：

- 编辑、提交、再提交在恢复提交前取得申请锁时，会因 `is_deleted=1` 被原逻辑拒绝；在恢复提交后取得锁时，按原业务规则正常处理。
- 删除操作在恢复提交前看到已删除状态并拒绝；在恢复提交后可以按原规则再次删除。

### 6.6 COMMIT 结果不确定

沿用 M4-2C-5 当前策略：

- 只有 `Db::commit()` 正常返回才视为成功。
- COMMIT 抛异常时返回 `code=-200`、`result_uncertain=true`，提示“恢复结果待确认，请刷新列表核验，勿重复操作”。
- 不在同一连接复查，不自动重试，不用回滚结果推断提交结果。
- 记录不确定日志时单独捕获异常，避免覆盖 `result_uncertain`。
- 前端遇到不确定结果或网络失败时关闭确认框并刷新列表，不自动重发。用户之后再次操作时，服务端的状态与版本校验仍会阻止重复恢复。

事务相关数据库操作封装为可覆盖的受保护方法，便于 Mock 注入失败。

---

## 7. 列表、原业务页面及角标联动

恢复成功后，`recycle_ship.html` 依次执行：

1. **回收列表与总数**：保持当前筛选重新加载。若当前页只剩一条且页码大于 1，回退一页。
2. **审核失败角标**：恢复的是 20/40 时，向上查找并调用 `crmRefreshFailedShipBadge`。角标统计口径不变。
3. **草稿箱**：在 `draft_ship.html` 增加 `window.refreshDraftShipList`，内部调用现有 `reloadTable(false)`。回收页遍历同一主框架下的同源 iframe，找到该函数即调用。
4. **审核失败列表**：同样遍历同源 iframe，调用已有的 `window.refreshFailedShipList`。
5. **其他浏览器窗口中的回收页**：在 `recycle_ship.html` 内使用独立的 `BroadcastChannel` 通知刷新，消息只含事件类型，不含业务数据。不支持时忽略。

所有联动刷新都包裹异常处理，失败不影响恢复结果展示。若草稿箱标签已跳转到编辑页，则不存在刷新函数，不会打断编辑。

其他账号的角标依靠原有 60 秒轮询更新，不新增推送。

**旧页面处理**：

- 旧回收列表点击恢复：服务端返回 `not_in_recycle` 或 `stale_version`，前端提示并刷新列表。
- 旧回收列表点击查看详情：详情页显示过期提示，并调用父页面 `window.refreshRecycleShipList`。
- 已打开的回收详情：页面本身无写入口；刷新该详情时得到过期提示。
- 恢复接口不调用任何提交或再提交逻辑，前端也不复用再提交的通道与存储键。

---

## 8. 本地只读核验结果

### 8.1 删除字段与索引

`crm_shipping_apply`（InnoDB，utf8mb4_general_ci）：

| 字段 | 类型 | 可空 | 默认 | 注释 |
|---|---|---|---|---|
| `status` | tinyint(2) | 否 | 0 | 0草稿 10待产品经理审核 20产品经理驳回 30待产品总监审核 40产品总监驳回 50审核通过 60已取消 |
| `current_stage` | tinyint(1) | 否 | 0 | 0草稿/结束 1产品经理 2产品总监 |
| `approval_round` | int(11) | 否 | 0 | 0草稿，首次提交1，重提递增 |
| `update_time` | datetime | 是 | NULL | 更新时间 |
| `is_deleted` | tinyint(1) | 否 | 0 | 0正常，1已删除 |
| `deleted_by` | int(11) | 是 | NULL | 删除操作人admin_id |
| `deleted_at` | datetime | 是 | NULL | 删除时间 |

索引：`PRIMARY(id)`、`uniq_apply_no`、`uniq_submit_token`、`idx_order_id`、`idx_applicant_id`、`idx_status`、`idx_current_stage`、`idx_create_time`。没有 `is_deleted` 或 `deleted_at` 索引。发货相关表无触发器。

`crm_shipping_approval_log`：`action varchar(50)`、`operator_role varchar(50)`、`opinion varchar(1000)`、`task_id` 可空；索引含 `idx_shipping_apply_id`、`idx_task_id`、`idx_operator_id`、`idx_create_time`。

### 8.2 is_deleted 与 status 分布

共 14 条。

| is_deleted | status | 数量 | 申请 ID |
|---|---|---|---|
| 0 | 0 | 1 | 13 |
| 0 | 50 | 3 | 6, 9, 10 |
| 1 | 0 | 7 | 1, 2, 3, 4, 5, 7, 14 |
| 1 | 20 | 3 | 8, 11, 12 |

回收池合计 10 条。

### 8.3 已删除样本

按 `deleted_at DESC, id DESC`：

| ID | 申请编号 | 状态 | 轮次 | 申请人 | 订单 ID | 删除人 | 删除时间 | 明细 | 任务 | 日志 | 快照 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 14 | FH202612280003 | 0 | 0 | 郭志华(394) | 232 | 1 | 2026-12-28 14:28:41 | 1 | 0 | 1 | — |
| 1 | FH202608310001 | 0 | 0 | admin(1) | 242 | 1 | 2026-12-28 12:17:22 | 1 | 0 | 1 | — |
| 2 | FH202608310002 | 0 | 0 | admin(1) | 225 | 1 | 2026-12-28 12:17:18 | 1 | 0 | 1 | — |
| 3 | FH202611120001 | 0 | 0 | admin(1) | 242 | 1 | 2026-12-28 12:17:15 | 2 | 0 | 1 | — |
| 7 | FH202611190001 | 0 | 0 | admin(1) | 226 | 1 | 2026-12-28 12:17:08 | 1 | 0 | 7 | — |
| 5 | FH202611180001 | 0 | 0 | 魏红岩(341) | 225 | 1 | 2026-12-28 11:48:38 | 1 | 0 | 1 | — |
| 12 | FH202612280001 | 20 | 1 | 郭志华(394) | 235 | 1 | 2026-12-28 11:48:02 | 1 | 2 | 3 | 第1轮 |
| 8 | FH202611240001 | 20 | 1 | 郭志华(394) | 222 | 1 | 2026-11-26 12:04:10 | 1 | 2 | 3 | 无 |
| 11 | FH202611260002 | 20 | 1 | 郭志华(394) | 233 | 1 | 2026-11-26 12:03:55 | 1 | 2 | 3 | 第1轮 |
| 4 | FH202611130001 | 0 | 0 | admin(1) | 235 | 1 | 2026-11-17 16:48:33 | 1 | 0 | 1 | — |

- 已删除总监驳回（40）：**无样本**。
- 全部已删除记录 `current_stage=0`，`update_time` 与 `deleted_at` 相同。
- 草稿均带有默认 `approval_threshold=10000.00`，说明回收草稿详情必须沿用草稿展示分支。
- 草稿 1、2、3、4、7 的申请价格为空，厂家为空。
- 草稿 1 的 `order_item_id=786` 在订单明细中已不存在。
- 草稿 7 有 1 条有效替代授权（原经理 318 已停用，替代为 372）及 6 条替代授权审计。恢复后该授权保持原样，由原有提交逻辑继续校验。
- 失败申请 8、11、12 的任务均为经理任务驳回（3）、总监任务作废（4），无未完成任务。
- 失败申请 8 缺少本轮快照，可作为缺快照门禁的观察样本。

### 8.4 异常样本

- 已删除的 10、30、50、60 或未定义状态：0 条，**无样本**。
- `is_deleted` 非 0/1、未删除却残留删除字段、已删除却缺少删除字段：0 条。

### 8.5 关联完整性

- 明细、任务、日志、快照、替代授权均无孤儿记录。
- 明细的 `order_id` 与主表一致。
- 快照 11、12 的 JSON 有效，头部申请 ID、轮次与 `status_at_submit=10` 一致。本次未执行服务层哈希完整性校验。
- `crm_shipping_cc` 为 0 条。
- 全部日志 opinion 均为有效 JSON。

### 8.6 删除审计追溯

10 条已删除申请各有且仅有 1 条删除日志（`delete_draft` 7 条，`delete_rejected` 3 条）。日志操作人、时间、前后状态均与主表一致。不存在未删除申请残留删除日志的情况。现有删除审计最长 236 字符。

### 8.7 原订单关联

- 10 条已删除申请关联的订单全部存在，且 `check_status=2`、`is_deleted=0`，均为正常。
- 本地已回收订单为 239、241，分别关联未删除的申请 10（50）和 13（0）。
- 已删除申请关联已回收订单：**无样本**。
- 关联订单缺失或不合格：**无样本**。
- 订单文字字段 `status` 显示“待审核”，业务判断以 `check_status` 为准（既有 O-11）。

### 8.8 菜单与账号

见第 2 节。本地账号启用 88 个、停用 10 个。删除人全部为启用中的 `admin_id=1`，删除人缺失或停用**无样本**。

### 8.9 列表查询执行计划

| 查询 | type | key | rows | Extra |
|---|---|---|---|---|
| 全部回收列表 | ALL | 无（候选 `idx_status`） | 14 | Using where; Using filesort |
| 全部回收计数 | ALL | 无 | 14 | Using where |
| 仅草稿 + 关键字 | ref | `idx_status` | 8 | Using index condition; Using where; Using filesort |
| 审核失败 | ALL | 无 | 14 | Using where; Using filesort |
| 批量读取生命周期日志 | range | `idx_shipping_apply_id` | 5 | Using index condition; Using where |

当前数据量很小，全表扫描与 filesort 可以接受。

---

## 9. 是否需要数据库变更

**不需要。**

- 列表所需字段已在 `crm_shipping_apply`。
- 恢复审计可复用 `crm_shipping_approval_log`，`action` 为 varchar，新增 `restore_apply` 无需改表。
- 删除版本由现有字段与日志 ID 计算，无需新增版本字段。
- 当前数据量下无需新增索引。

后续若发货申请数据量明显增长、回收列表变慢，可再评估索引 `(is_deleted, deleted_at, id)`。本阶段不提供执行要求，也不预建永久删除、冻结、取消或厂家相关字段。

---

## 10. 预计修改文件与最小范围

| 文件 | 类型 | 目的 |
|---|---|---|
| `application/admin/controller/Ship.php` | 修改 | 新增 `recycleShip`、`recycleDetail`、`restoreApply` 及独立恢复 CSRF |
| `application/admin/service/ShippingApplyService.php` | 修改 | 新增回收列表、回收详情、恢复事务与审计；抽取详情组装方法；隐藏 `restore_apply` 日志 |
| `application/admin/view/ship/recycle_ship.html` | 新增 | 回收列表、筛选、分页、详情弹层、恢复确认与联动刷新 |
| `application/admin/view/ship/apply_detail.html` | 修改 | 回收视图的只读兜底与过期提示 |
| `application/admin/view/ship/draft_ship.html` | 修改 | 仅增加 `window.refreshDraftShipList` |
| `tests/shipping_apply_recycle_test.php` | 新增 | 专项测试 |

可选：`application/admin/controller/Index.php`，按 href 限制菜单显示，待确认。

不修改：`Common.php`、`failed_ship.html`、`failed_ship_badge.js`、`OrderRecycleService.php`、`PhonePrivacyService.php`、快照服务、模型、配置文件和 `auth_rule`。

---

## 11. 验收矩阵与样本准备要求

验证方式：L 纯逻辑；M Mock；D 隔离真实数据库；C 并发；B 浏览器；T 模板编译。

| 编号 | 验收项 | 预期 | 方式 |
|---|---|---|---|
| R01 | 回收池范围 | 仅 `is_deleted=1` 且 0/20/40；未删除及已删除的 10/30/50/60/未定义状态均不出现 | L, D |
| R02 | 默认、搜索、筛选、分页、总数 | 各筛选结果与 count 一致；翻页无重复遗漏；非法筛选拒绝 | L, D, B |
| R03 | 删除人显示 | 启用、停用、缺失、空值均正确显示且记录不丢失 | L, D |
| R04 | 非指定账号 | 普通员工、其他 `group_id=1` 账号、财务、订单白名单 393 访问三个入口均被拒绝 | M, D, B |
| R05 | 停用的 admin | `admin_id=1` 且 `is_open=0` 时列表、详情、恢复均拒绝；事务内停用也拒绝 | M, D |
| R06 | 参数伪造 | 伪造 `is_admin`、`admin_id`、`status`、`order_id`、`readonly`、`is_deleted` 无效 | M, D |
| R07 | 普通详情隔离 | 已删除记录经 `applyDetail` 对任何人仍不可见 | D |
| R08 | 回收草稿详情 | 草稿展示，无审批字段与按钮，无审批 CSRF | D, B |
| R09 | 回收失败详情 | 原状态、轮次、任务、日志保留，无写入口 | D, B |
| R10 | 缺失数据详情 | 缺订单、缺明细、失效产品、空价格、缺快照均正常展示且不补数据 | D |
| R11 | 脱敏与采购价 | 经过既有脱敏入口；身份不完整时按原规则脱敏；采购价按既有范围 | M, D |
| R12 | 恢复草稿与失败申请 | 回到对应列表；状态、阶段、轮次、明细、任务、快照、token 不变 | D, B |
| R13 | 订单已回收时恢复 | 恢复成功；恢复后编辑、保存、提交、再提交被拒绝 | D |
| R14 | 订单缺失或异常时恢复 | 恢复成功；后续业务仍受限 | D |
| R15 | 缺快照失败申请恢复 | 恢复后编辑与再提交仍被门禁拒绝 | D |
| R16 | 恢复不扩权 | 管理员恢复他人失败申请后仍不能代编、代提 | D |
| R17 | CSRF 与方法 | GET、缺失、错误、他人或其他动作的 CSRF 均拒绝 | M |
| R18 | 重复恢复 | 第二次返回 `not_in_recycle`，审计仅一条 | D |
| R19 | 并发恢复 | 仅一个成功，审计仅一条 | C |
| R20 | 旧版本恢复 | 恢复后再删除，旧版本请求返回 `stale_version` | D |
| R21 | 与其他操作竞争 | 与删除、编辑、再提交并发时结果符合串行顺序，无死锁 | C |
| R22 | 事务失败 | 更新或审计写入失败时整体回滚 | M, D |
| R23 | COMMIT 不确定 | 返回 `result_uncertain`，不重试；日志异常不覆盖该结果 | M |
| R24 | 审计可追溯 | 多轮删除/恢复形成有序历史；原删除人与时间可查；普通详情隐藏恢复日志 | D |
| R25 | 无副作用 | 占量、任务、抄送、替代授权、订单均不变 | D |
| R26 | 联动刷新 | 回收列表、草稿箱、失败列表、角标按预期刷新；角标口径不变 | D, B |
| R27 | 旧页面 | 过期详情与过期恢复有准确提示并刷新 | M, B |
| R28 | 回归 | 普通详情、草稿、失败软删除、订单回收联动测试通过 | D |
| R29 | 模板与布局 | `recycle_ship`、`apply_detail`、`draft_ship` 真实编译并通过语法检查；操作列按钮完整显示 | T, B |

### 样本准备

本地可直接观察：已删除草稿、已删除经理驳回、缺快照（8）、失效产品行（1）、空价格草稿、带替代授权草稿（7）。

以下样本本地不存在，应在隔离数据库中构造，不写入业务库：

- 已删除的 40。
- 已删除的 10、30、50、60 及未定义状态。
- 关联已回收、缺失、不合格订单的已删除申请。
- 删除人停用、缺失或为空。
- 无删除日志的已删除申请。
- 另一个 `group_id=1` 账号、停用的 `admin_id=1`。
- 足够分页的数据量。

隔离测试沿用 `tests/shipping_order_recycle_linkage_test.php` 的方式：独立 MySQL 实例、标记表、临时 Session/缓存/日志/模板目录，不访问业务库和 Redis。浏览器验收如需在本地业务库执行恢复，应事先由用户指定可操作的样本。

---

## 12. 必须确认的事项、真实阻断项及可后置观察项

### 12.1 需要确认

1. **恢复时是否更新 `update_time`**：建议更新为恢复时间。
2. **是否需要恢复原因**：建议不需要，只做二次确认。
3. **恢复日志在普通详情中的可见性**：建议与删除日志一样隐藏，仅在回收详情展示。
4. **列表搜索条件**：建议使用关键字、类型筛选、申请人、删除日期范围。
5. **菜单可见性加固**：是否在 `Index.php` 增加按 href 的显示过滤。当前授权已符合要求，建议可暂不加。

### 12.2 真实阻断项

无。菜单、字段、审计结构和权限判定均已具备。

### 12.3 可后置观察项

- 回收列表索引在数据量增长后再评估。
- 草稿删除无独立 CSRF（O-05）。
- `calcAppliedQtyMap` 未过滤 `is_deleted`（O-01）。由于 0/20/40 不占量，不影响本次。
- 再提交复用旧 token 的锁序问题（O-04）。
- `resubmit` 日志显示为“操作记录(resubmit)”（O-08）。
- 失败申请详情的审批进度只展示当前轮次任务，历史轮次通过日志体现。
- 删除前打开的编辑页在恢复后可能仍可保存，因为业务内容与版本未变。这与原有编辑规则一致。
- `Ship/exportShip` 空菜单及 `allShip` 菜单多角色可见。
- 说明书进度尚未同步 `7b22708`。

---

## 13. 与后续冻结、取消、厂家流程的边界

- 回收池只包含 0/20/40。审批通过（50）继续留给 M4-2C-6-3 冻结/解冻和 M4-2C-6-4 受控取消。
- 已取消（60）不进入回收，也不能通过本功能恢复，符合 BR-29 中取消结果不随恢复撤销的原则。
- 不新增冻结、取消、厂家清单、抄送相关字段、接口或按钮。
- 恢复不生成厂家清单、抄送或通知。
- 订单回收后的只读限制继续由现有联动逻辑承担。
- 后续若冻结或取消引入新的状态或标记，需重新核对回收白名单；本功能使用显式白名单，新状态默认不会进入回收池。

---

## 14. 未修改确认

本阶段：

- 未修改代码、配置、模板、测试。
- 未修改菜单、角色授权、数据库、Redis、Session。
- 未执行 DDL、DML 或任何写接口。
- 未初始化应用流程，未运行测试脚本。
- 未更新或移动计划书、旧报告和其他文档。
- 未执行 git add、commit、push、回退或部署。
- 仅新增本报告一个文件。
