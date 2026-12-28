# 豫工CRM 订单回收与现有发货流程联动专项——第二阶段实施报告

日期：2026-12-28

结论：已按确认方案完成 6 个生产文件的最小修改，新增 1 个专项测试。专项测试在隔离 MySQL 实例上 305 项通过、0 项失败。真实浏览器登录验收尚未进行。

下文 `Svc` 指 `application/admin/service/ShippingApplyService.php`，`Ship` 指 `application/admin/controller/Ship.php`，行号为修改后的行号。

## 1. 工作区与修改前状态

| 项目 | 结果 |
|---|---|
| 实际工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`，与预期一致 |
| 分支 | `master`，跟踪 `github3/master` |
| HEAD | `30e230ee119f4cd5f3aeb17c9a28465ea7479208`，与第一阶段基线相同 |
| 环境 | 豫工内贸 CRM 本地环境；PHP 7.4.3；ThinkPHP 5.1；MySQL 5.7.26（127.0.0.1:3306，库 `crmneimao`） |

最近提交：

- `30e230e` 2026-12-26 内贸CRM：供应链产品排行新增单数，支持单数排序并同步Excel导出
- `dd744d8` 2026-12-26 内贸CRM全站统计改造：修复控制面板ThinkPHP模板编译语法错误，本地页面验证通过
- `245fcb9` 2026-12-26 内贸CRM全站统计准确性与软删除适配：全部代码补修完成，681项自动化测试通过，待页面验收

修改前 `git status --short`：

```text
 D docs/豫工CRM_发货管理V2_开发执行与验收说明书.md
 D 内贸CRM_供应链分析产品排行新增单数列_第一阶段只读分析报告.md
 D 内贸CRM_供应链分析产品排行新增单数列_第二阶段实施报告.md
?? docs/内贸CRM_供应链分析产品排行新增单数列_第一阶段只读分析报告.md
?? docs/内贸CRM_供应链分析产品排行新增单数列_第二阶段实施报告.md
?? 内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_实际开发进度与计划书差异_第一阶段只读核查报告.md
?? 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? 豫工CRM_发货管理V2_计划书进度同步更新说明.md
?? 豫工CRM_订单回收与现有发货流程联动专项_第一阶段只读分析报告.md
```

修改前 `git diff --stat`：3 files changed, 4114 deletions(-)。以上既有文档改动全部保留。

实施依据：根目录《豫工CRM_订单回收与现有发货流程联动专项_第一阶段只读分析报告.md》和根目录当前维护的《豫工CRM_发货管理V2_开发执行与验收说明书.md》（BR-25～BR-29）。

## 2. 用户 5 项确认的落实位置

| 编号 | 决定 | 落实 |
|---|---|---|
| 1 | 回收期间草稿继续允许软删除 | 后端 `Svc::deleteDraft`（1193）未改，仍限申请人或原有超管。`draft_ship.html` 在订单不可办理时保留“删除草稿” |
| 2 | 回收期间失败申请继续允许受控软删除 | 后端 `Svc::softDeleteRejectedApply`（7648）未改，仍限启用的 admin_id=1。`listFailedApplies` 的 `can_delete` 不受订单状态影响 |
| 3 | 回收期间禁止替代授权 | 后端 `Svc::lockPmSubstituteDraftContext`（2940）未改。草稿列表隐藏“指定替代经理”；`listDraftPmSubstituteTargets`（2364）附加订单状态并关闭 `can_authorize`；弹窗在订单不可办理时不渲染指定、修改、撤销控件 |
| 4 | 审批校验关联订单 | `Svc::assertLockedOrderApprovable`（14738）要求订单存在、`check_status=2`、`is_deleted=0`。审批人仍由审批任务决定，未调用 `validateOrderForApply` |
| 5 | 草稿只读详情 | `Svc::buildDraftDetailForView`（12380）对申请人本人和原有超管开放，正常订单草稿也可通过只读链接查看。草稿列表只在订单不可办理时显示“查看详情” |

补充语义：软删除的草稿或失败申请在订单恢复后保持已删除，已在隔离库验证。

## 3. 第一阶段缺口修复结果

| 缺口 | 结果 | 位置 |
|---|---|---|
| G-01 审批不检查订单状态 | 已修复。事务外预读，事务内先锁订单，写入规划前校验 | `Svc::decideApply` 13333；`executeDecideApplyInTransaction` 13452；14698～14760 |
| G-02 草稿无只读查看 | 已修复。统一详情新增独立草稿分支 | `Svc` 12201、12358、12380；`apply_detail.html` |
| G-03 草稿列表仍可编辑提交 | 已修复 | `Svc::listDrafts` 1080；`draft_ship.html` |
| G-04 失败列表仍显示编辑 | 已修复，并返回准确原因 `edit_block_reason` | `Svc::listFailedApplies` 7074；`failed_ship.html` |
| G-05 详情无提示且开放审批 | 已修复 | `Svc` 12201、12465；`Ship` 948～975；`apply_detail.html` |
| G-06 旧编辑链接 | 已修复 | `Svc::canRedirectEditToReadonlyDetail` 12513；`Ship` 141、568 |
| G-07 待审列表无暂停标识 | 已修复 | `Svc::listPendingApplies` 11991；`pending_ship.html` |

## 4. 本轮新增与修改文件

| 文件 | 类型 | 目的 |
|---|---|---|
| `application/admin/service/ShippingApplyService.php` | 修改 | 订单状态判定与批量读取、列表附加状态、草稿只读详情、详情审批门禁、旧链接判断、审批订单锁 |
| `application/admin/controller/Ship.php` | 修改 | 旧编辑链接跳转；只读链接参数；审批 CSRF 签发前复核订单状态 |
| `application/admin/view/ship/apply_detail.html` | 修改 | 顶部提示条、草稿模式字段、审批按钮门禁、只读标记 |
| `application/admin/view/ship/draft_ship.html` | 修改 | 关联订单状态列、查看详情、隐藏编辑/提交/替代授权、弹窗关闭操作 |
| `application/admin/view/ship/failed_ship.html` | 修改 | 关联订单状态列、准确的不可编辑原因、只读详情链接 |
| `application/admin/view/ship/pending_ship.html` | 修改 | 审批暂停标记、只读详情链接 |
| `tests/shipping_order_recycle_linkage_test.php` | 新增 | 专项自动化测试 |
| `豫工CRM_订单回收与现有发货流程联动专项_第二阶段实施报告.md` | 新增 | 本报告 |

## 5. 范围说明

生产文件严格限定为预计的 6 个，没有追加文件。未修改 `OrderRecycleService`、订单恢复流程、手机号白名单、提交与再提算法、审批阈值和审批状态机。未新增表或字段。

原正式详情中的明细格式化代码原样提取为 `Svc::formatApplyItemsForView`（12565），供正式详情和草稿详情共用。

## 6. 审批锁顺序、授权、幂等与异常处理

1. `decideApply` 在原有前置校验之后、开启事务之前，调用 `prefetchApprovalLockOrderId` 按 `apply_id` 预读 `order_id`。该值只决定加锁目标。
2. `executeDecideApplyInTransaction` 第一步调用 `lockOrderForApproval` 对 `crm_client_order` 加 `FOR UPDATE`，订单不存在时只记录为空。
3. 随后执行原有的申请锁、本轮任务锁和全部原有校验。
4. 原有幂等重放位于订单校验之前，只返回历史结果，不规划写入。
5. 在 `planApprovalDecisionMutations` 之前调用 `assertLockedOrderApprovable`：关联无效、预读目标与锁内 `order_id` 不一致、订单缺失、已回收或资格不符均抛出业务异常并回滚。
6. 通过与驳回共用该检查。无权请求在此之前按原提示返回。
7. 预读失败返回通用“审批失败，请稍后重试。”；订单加锁的数据库异常包装为 `RuntimeException`，同样回滚并返回通用失败。
8. 预读不到有效订单 ID 时不加订单锁，到达校验点时拒绝，不会在锁住申请后补锁订单。
9. 未改动 COMMIT 不确定结果处理，未新增重试。新增方法均为 `protected`，没有新的 HTTP 入口。

锁顺序为：订单 → 申请 → 本轮任务。

既有观察项 O-04（再提复用自身旧 `submit_token` 时的反向锁序）未修复。正常路径的并发验证见第 11 节。

## 7. 草稿详情、旧链接、页面提示与脱敏

### 7.1 订单状态

`classifyLinkedOrderState`（1525）与 `loadLinkedOrderStateMap`（1567）只读取 `crm_client_order` 的 `id, check_status, is_deleted`，输出固定的 `state` 和 `text`。

| 状态 | 条件 | 提示 |
|---|---|---|
| normal | 存在，`is_deleted=0`，`check_status=2` | 无 |
| recycled | `is_deleted=1` | 关联订单已移入订单回收 |
| missing | 订单不存在或关联 ID 无效 | 关联订单不存在 |
| ineligible | `is_deleted` 异常或 `check_status!=2` | 关联订单当前不是审核通过状态 |
| unknown | 查询异常 | 暂时无法确认关联订单状态 |

三个列表各只增加一次批量查询，不过滤任何原有条目。前端只把明确的 `normal` 视为可办理。

### 7.2 草稿只读详情

- 条件：申请 `status=0` 且申请 `is_deleted=0`。
- 主体：当前启用（`is_open=1`）的申请人本人或 `isShippingApplySuperAdmin`。不经过 `resolveApplyViewAccess`。
- 数据：只读申请主表、已保存明细和经 `formatApprovalLogsForView` 过滤的历史操作。
- 不输出正式提交时间、审批阈值、审批路线、审批轮次；页面显示创建时间和最近修改时间，隐藏审批进度。
- `can_approve=false`，`approval_task_id=0`。
- 空明细显示“暂无产品明细”；空价格保持 null，页面显示“-”；失效产品行沿用明细上保存的名称和规格。
- 采购价对这两类主体可见，与草稿编辑页一致。
- 替代授权内部审计继续被过滤。

### 7.3 正式详情

`resolveApplyViewAccess` 未改。缺少轮次快照仍可查看，编辑和再提的快照门禁未改，未补存历史数据。

### 7.4 页面提示

- 草稿列表、失败列表、待审列表新增“关联订单状态”列。待审列表显示“审批暂停：原因”。
- 失败列表在订单不可办理时显示对应原因；正常订单仍保留原快照缺失提示。
- 详情顶部按状态显示提示。草稿和失败申请说明不能编辑、保存、提交或再提；待审说明审批已暂停；审批通过和已取消只陈述订单事实。
- 订单不可办理时关闭审批按钮，不签发审批 CSRF。

### 7.5 只读链接与旧编辑链接

- 从不可办理的列表条目打开详情时带 `readonly=1`。该参数只会关闭审批操作，不能授予权限。
- 订单恢复后再次打开带 `readonly=1` 的链接仍保持只读，并提示返回相应列表。草稿详情始终只读。
- 若普通详情链接在订单不可办理时被打开，页面会把地址改写为带 `readonly=1`，刷新后仍只读。
- `createShip?id=` 和 `editRejectedShip?id=` 失败时，先校验当前用户的查看权限，再确认订单为 recycled、missing 或 ineligible 才跳转只读详情。失败申请只对原申请人跳转。无权、查询异常和其他错误保持原行为。

### 7.6 脱敏

草稿详情沿用 `Ship::maskShippingOutput`，列表沿用 `PhonePrivacyService::maskShippingApplyList`。非特权且非订单负责人看到脱敏的电话和客户名数字；订单负责人和特权账号规则不变。订单缺失时按无负责人脱敏。

## 8. 占量与历史数据保护

占量状态 `[10, 30, 50]` 以及 `calcAppliedQtyMap`（1642）、`calcAppliedQtyMapForSubmit`（4485）均未修改。

隔离库验证结果：

- 回收后正式申请仍计入占量，暂停期间占量不变。
- 恢复后占量不重复增加。
- 草稿和已取消申请不占量，已取消申请在恢复后仍为 60。
- 回收、恢复动作前后，发货主表、明细、任务、审批日志、快照、替代授权、抄送、订单通知和 `message` 表的校验和一致。
- 订单自身的恢复审计日志正常新增。
- 未清理历史孤儿数据，未修改原订单产品、价格、利润或审核文字状态。

## 9. PHP 语法与模板编译

| 检查 | 结果 |
|---|---|
| `php -l` ShippingApplyService.php | 通过 |
| `php -l` Ship.php | 通过 |
| `php -l` shipping_order_recycle_linkage_test.php | 通过 |
| apply_detail.html 真实 ThinkPHP 引擎编译及编译产物 `php -l` | 通过 |
| draft_ship.html 同上 | 通过 |
| failed_ship.html 同上 | 通过 |
| pending_ship.html 同上 | 通过 |

编译使用项目 `config/template.php` 配置，缓存写入临时目录。渲染后的页面脚本在 Node 中执行，Layui 模板使用项目自带的 `laytpl.js` 解析。

## 10. 测试结果

### 10.1 专项测试

| 脚本 | 方式 | PASS | FAIL | SKIP |
|---|---|---|---|---|
| `tests/shipping_order_recycle_linkage_test.php` | 隔离 MySQL 实例（`CRM_SHIP_ISO_PORT=33917`） | 305 | 0 | 0 |
| 同上 | 默认模式，不连接数据库 | 98 | 0 | 1（隔离库部分） |

覆盖 R-01～R-27 以及 C-01～C-03。R-28 由下一节的既有测试覆盖。

### 10.2 既有回归

`tests/order_recycle_phase2_test.php` 通过临时副本改连隔离实例运行：PASS 158，FAIL 0。其中发货资格相关断言全部通过。

### 10.3 历史发货测试（runtime，未纳入版本管理）

依赖数据库的脚本通过临时副本改连隔离实例。对有差异的脚本，另用基线版本的 `ShippingApplyService.php` 和 `Ship.php` 复跑对照。

| 脚本 | PASS | FAIL | 说明 |
|---|---|---|---|
| m42b2b2a_approval_mock_test | 43 | 9 | 旧 Mock 未提供订单锁替身；临时副本补上替身后 52/0 |
| m42b2b2a_p1_round_consistency_test | 20 | 3 | 同上；补替身后 23/0 |
| m42b2b2a_p1_strict_evidence_test | 47 | 2 | 同上；补替身后 49/0 |
| m42b2b2b2_controller_frontend_mock_test | 37 | 0 | |
| m42b2a_service_session_test | 23 | 7 | 基线相同，依赖已变化的历史样本 |
| m42c1b_list_session_readonly_test | 41 | 7 | 基线相同，依赖已变化的历史样本 |
| m4_1b1_p1_fix_test | 35 | 3 | 基线相同 |
| m4_1b1_pure_test | 47 | 0 | |
| m4_1b2a_auth_p1_test | 34 | 0 | |
| m4_1b2a_pure_test | 56 | 3 | 基线相同 |
| m4_1b2b2a_commit_p1_test | 50 | 0 | |
| m4_1b2b2a_submit_pure_test | 42 | 0 | |
| m4_1b2b2b_controller_gate_test | 59 | 3 | 基线相同 |
| m4_1c2_csrf_mock_test | 17 | 2 | 基线相同 |
| m4_1c2_frontend_static_test | 36 | 1 | 旧断言要求提交开关关闭 |
| m4_1c2_p1_submit_safety_test.js | 51 | 2 | 旧断言要求提交开关关闭 |
| m4_1c2_token_recovery_test.js | 23 | 0 | |
| m42a2_auth_matrix_mock_test | 13 | 0 | |
| m42a2_pure_functions_test | 27 | 0 | |
| p1_approver_map_logic_test | 29 | 0 | |
| m42b2a_js_syntax_check.js | 1 | 0 | |
| m42b2a_pending_query_mock_test | 19 | 0 | |
| m42c1b_js_syntax_check.js | 3 | 1 | 旧断言禁止失败列表出现“编辑” |
| m42c1b_static_feature_test | 77 | 1 | 旧断言禁止失败列表编辑按钮 |
| m42c2b2a_p1_snapshot_safety_test | 47 | 0 | |
| m42c2b2a_snapshot_mock_test | 27 | 0 | |
| m42c2b2a_snapshot_pure_test | 26 | 0 | |
| m42c2b2b2_backfill_pure_mock_test | 50 | 0 | |
| m42c2b2c2_p1_safety_static_mock_test | 28 | 0 | |
| m42c2b2c2_p2_affected_rows_mock_test | 30 | 0 | |
| m42c2b2c2_rejected_edit_mock_test | 29 | 0 | |
| m42c32_frontend_static_test.js | 11 | 0 | |
| m42c32_p1_2_work_hash_audit_mock_test | 42 | 0 | |
| m42c32_p1_resubmit_evidence_mock_test | 30 | 0 | |
| m42c32_resubmit_pure_mock_test | 23 | 0 | |
| m42c42_badge_js_unit_test.js | 25 | 0 | |
| m42c42_count_filter_mock_test | 17 | 0 | |
| m42c42_frontend_static_test.js | 26 | 0 | |
| m42c42_p1_refresh_auth_mock_test.js | 71 | 0 | |
| m42c42_p1_static_contract_test.js | 20 | 0 | |
| m42c42_static_feature_test | 52 | 0 | |
| m42c52_frontend_static_test.js | 23 | 0 | |
| m42c52_identity_scope_mock_test | 55 | 0 | |
| m42c52_p1_2_commit_uncertain_mock_test | 53 | 0 | |
| m42c52_p1_2_static_contract_test | 25 | 0 | |
| m42c52_p1_3_commit_log_isolation_mock_test | 34 | 0 | |
| m42c52_p1_3_log_fail_independent_model_test | 18 | 0 | |
| m42c52_p1_3_static_contract_test | 17 | 0 | |
| m42c52_p1_frontend_escape_test.js | 22 | 0 | |
| m42c52_p1_recover_evidence_mock_test | 50 | 0 | |
| m42c52_p1_static_contract_test | 37 | 0 | |
| m42c52_service_pure_test | 14 | 0 | |
| m42c52_static_feature_test | 71 | 3 | 旧断言针对未改动的 `resolveApplyViewAccess` |
| m4_2c_6_2_tests/run_static_and_mock_tests | 43 | 1 | 仅旧的改动范围检查失败 |
| m4_2c_6_2_p1_tests/run_static_and_mock_tests | 42 | 1 | 仅旧的改动范围检查失败 |

历史脚本中自带的 not_tested 项未计入。未运行与本专项无关的统计类测试。

## 11. 已测与未测

| 类别 | 状态 |
|---|---|
| 真实数据库 | 已测。在独立 MySQL 5.7.26 实例上执行真实 Service 流程 |
| 并发 | 已测。独立 PDO 连接与子进程并发：回收先持锁、审批先持锁、恢复先持锁、审批先排队后恢复、同订单提交、其他订单提交、持订单锁方全表锁申请 |
| 控制器 | 已测。CLI 中调用真实 `Ship` 动作，替换视图输出和跳转 |
| 前端脚本 | 已测。Node 中执行渲染后的脚本，Layui 组件为替身 |
| 真实 HTTP 请求与浏览器登录 | 未测 |
| 页面实际布局 | 未测 |
| O-04 异常锁序 | 未测 |

## 12. 测试数据与副作用清理

- 本地只有 `crmneimao` 业务库。本轮在系统临时目录启动独立 `mysqld`（127.0.0.1:33917），以只读导出方式复制结构与数据到 `crm_ship_recycle_iso`，并写入标记表。
- 专项测试只在确认库名、端口和标记后执行写入。夹具账号、订单、申请均带随机前缀，结束后删除。
- Session、缓存、日志、模板缓存全部使用临时目录；队列配置改为 Sync。测试未访问 Redis，未执行 FLUSHDB/FLUSHALL，未清理队列或原 Session。
- `order_recycle_phase2_test.php` 自带的临时附件文件按其原逻辑创建并删除。
- 测试结束后已关闭隔离实例并删除其数据目录和全部临时文件。

复跑隔离库测试需要重新准备一个独立 MySQL 实例：库名 `crm_ship_recycle_iso`，账号 `iso` / `iso_test_only`，包含标记表 `zz_isolated_test_marker`，并设置 `CRM_SHIP_ISO_PORT`。

## 13. 数据库与原有业务数据

业务库 `crmneimao` 只做了只读查询和导出，没有写入。结束时订单、订单明细、账号、发货各表、发货配置、订单通知、厂家表的校验和与隔离副本清理夹具后的结果一致。

## 14. 残留缺陷、限制、观察项与人工验收清单

### 14.1 限制与观察项

- 第一阶段 O-01～O-12 均未处理。O-02 的后端仍不校验 `check_status=2`，本轮只在界面上对非 normal 状态关闭了替代授权入口。
- 不带 `readonly=1` 的普通详情链接在订单恢复后会按当前状态重新判断，这是列表正常进入审批的路径。
- 本地业务库目前没有有效的待审、失败或已取消样本。草稿 5 在本轮开始时已是软删除状态。
- 厂家侧限制（BR-28）留作后续接入要求，未创建空壳接口。
- 未开发管理员手动冻结/解冻、受控取消、抄送落库、厂家清单、厂家接单、实际发货和导出。

### 14.2 本地人工验收清单

1. 正常订单草稿：继续编辑、提交审核、指定替代经理、删除草稿均可用。
2. 回收订单后草稿列表显示原因、查看详情和删除草稿。
3. 草稿详情显示创建与修改时间，无审批字段和审批按钮。
4. 直接访问回收订单草稿的 `createShip?id=` 跳转到只读详情。
5. 待经理、待总监申请在回收后保留在待审列表并显示暂停，详情无审批按钮。
6. 回收前已打开的审批页点击通过或驳回被拒绝。
7. 失败申请回收后无编辑入口，原因正确，指定 admin 仍可删除。
8. 恢复订单后，从列表重新进入可继续编辑、提交、审批或再提。
9. 恢复后打开旧的只读链接仍只读并提示返回列表。
10. 非负责人查看详情时电话和客户名脱敏，经理只看到本人明细采购价。
11. 申请 10（关联回收订单 239）详情可正常查看，仅提示订单已回收。

## 15. Git 状态

`git diff --check`：无输出，退出码 0。

`git diff --stat`：

```text
 application/admin/controller/Ship.php              |   21 +-
 application/admin/service/ShippingApplyService.php |  635 +++-
 application/admin/view/ship/apply_detail.html      |   55 +-
 application/admin/view/ship/draft_ship.html        |   63 +-
 application/admin/view/ship/failed_ship.html       |   46 +-
 application/admin/view/ship/pending_ship.html      |   23 +-
 docs/豫工CRM_发货管理V2_开发执行与验收说明书.md    | 3119 --------------------
 ...分析产品排行新增单数列_第一阶段只读分析报告.md  |  645 ----
 ...应链分析产品排行新增单数列_第二阶段实施报告.md  |  350 ---
 9 files changed, 779 insertions(+), 4178 deletions(-)
```

`git status --short`（含本报告）：

```text
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/draft_ship.html
 M application/admin/view/ship/failed_ship.html
 M application/admin/view/ship/pending_ship.html
 D docs/豫工CRM_发货管理V2_开发执行与验收说明书.md
 D 内贸CRM_供应链分析产品排行新增单数列_第一阶段只读分析报告.md
 D 内贸CRM_供应链分析产品排行新增单数列_第二阶段实施报告.md
?? docs/内贸CRM_供应链分析产品排行新增单数列_第一阶段只读分析报告.md
?? docs/内贸CRM_供应链分析产品排行新增单数列_第二阶段实施报告.md
?? tests/shipping_order_recycle_linkage_test.php
?? 内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_实际开发进度与计划书差异_第一阶段只读核查报告.md
?? 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? 豫工CRM_发货管理V2_计划书进度同步更新说明.md
?? 豫工CRM_订单回收与现有发货流程联动专项_第一阶段只读分析报告.md
?? 豫工CRM_订单回收与现有发货流程联动专项_第二阶段实施报告.md
```

## 16. 本地页面验收条件

具备。代码无需数据库变更或配置调整即可在本地访问。待审、失败和已取消场景需要验收人自行准备样本。

## 17. 变更确认

- 未对业务库执行 DDL。隔离实例上的建库建表仅用于测试，已随实例删除。
- 未更新计划书、说明书和旧报告。
- 未执行 git add、commit、push、回退或部署。
