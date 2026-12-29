# 豫工CRM 发货申请回收 第二阶段实施报告

## 1. 工作区、Git 基线及修改前状态

| 项目 | 结果 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 分支 | `master` |
| HEAD | `3dcc5a9abe40ecdb740013b737b42be72b06c384`，与第一阶段基线一致 |
| 最近提交 | `3dcc5a9` 草稿箱删除按钮直接显示；`7b22708` 订单回收与发货流程联动；`30e230e` 供应链产品排行单数 |
| 修改前 git status | 仅未跟踪文件 `豫工CRM_发货申请回收_第一阶段只读分析报告.md` |
| 修改前 git diff --stat | 空 |
| 环境 | 豫工内贸CRM，本地 phpstudy，PHP 7.4.3，MySQL 5.7.26，业务库 `crmneimao` |

实施依据为第一阶段只读分析报告、`豫工CRM_发货管理V2_开发执行与验收说明书.md`、订单回收联动专项实施报告，以及本轮提示词中的 5 项确认决定。

## 2. 用户 5 项决定的落实位置

| 决定 | 落实位置 |
|---|---|
| 1. 恢复时更新 `update_time`，原值写入审计 | `ShippingApplyService::updateRestoreApplyRow` 写入恢复时间；`restoreRecycledApply` 在审计中记录 `prev_update_time` |
| 2. 不填原因，二次确认 | `recycle_ship.html` 的 `confirmRestore` 显示申请编号、删除前状态、恢复去向；订单异常时显示 `buildRestoreOrderLimitText` 生成的限制提示 |
| 3. 普通详情隐藏恢复日志，回收详情展示历史 | `formatApprovalLogsForView` 隐藏 `restore_apply`；`formatRecycleLifecycleLogsForView` 在回收详情中格式化删除与恢复历史 |
| 4. 关键字、类型、申请人、删除日期范围 | `recycle_ship.html` 筛选栏与 `parseRecycleListFilters` |
| 5. 不改 `Index.php` | `Index.php` 未修改；鉴权由 `Ship` 与 `ShippingApplyService` 完成 |

## 3. 入口、权限、列表、详情及恢复实现

### 3.1 入口

复用现有菜单 `Ship/recycleShip`，地址 `/admin/ship/recycleship.html`。

| Controller | 方法 | Service |
|---|---|---|
| `Ship::recycleShip` | GET 页面；POST 仅 `op=list` | `listRecycledApplies` |
| `Ship::recycleDetail` | 仅 GET | `getRecycledApplyDetailForView` |
| `Ship::restoreApply` | 仅 POST | `restoreRecycledApply` |

`resolveRecycleRequestMethod` 拒绝 `_method`、`X-HTTP-Method-Override` 以及原始方法与实际方法不一致的请求。未新增菜单，未硬编码菜单 ID，未使用 `Common` 例外配置。

### 3.2 权限

- 三个 Controller 入口经 `authorizeRecycleRequest` 读取会话 `aid`，调用 `isDesignatedRecycleApplyAdmin` 实时查库。
- 三个 Service 方法经 `resolveRecycleApplyAdmin` 独立读取会话并实时查库，要求 `admin_id=1` 且 `is_open=1`。
- 恢复事务取得申请行锁后再次调用 `loadRecycleApplyAdmin`。
- 客户端传入的 `admin_id`、`is_admin`、`role` 等字段不参与判断。

### 3.3 列表

- 固定条件 `is_deleted=1 AND status IN (0,20,40)`，其余筛选只追加条件。
- 类型：`all`、`draft`、`failed`、`pm_rejected`、`director_rejected`，非法值拒绝。
- 关键字匹配申请编号、订单编号、客户名称；申请人匹配 `applicant_name` 快照。
- 日期按 `deleted_at` 过滤，开始日期取 00:00:00，结束日期取 23:59:59，包含结束日期当天。
- 文本参数只接受字符串或整数；页码上限 100000，每页上限 100。
- 列表与 count 共用同一查询对象；排序 `deleted_at DESC, id DESC`。
- 生命周期日志、删除人、订单状态各批量查询一次。
- 删除人显示：正常姓名、`姓名（已停用）`、`姓名或账号#ID（账号不存在）`、`未知`；删除人查询失败时显示 `账号#ID`。
- 输出字段为白名单，并经过 `PhonePrivacyService::maskShippingApplyList`。
- 首页加载时只读探测最多 5 条异常删除状态，应用日志仅记录申请 ID、`is_deleted` 和 `status`。
- 操作列宽 200px、右侧固定，“查看详情”“恢复”直接显示。

### 3.4 回收详情

- `getApplyDetailForView` 保留对已删除记录的拒绝；`buildDraftDetailForView` 保留原有草稿鉴权。
- 鉴权之后的组装逻辑提取为受保护方法 `assembleFormalDetailForView` 与 `assembleDraftDetailForView`。回收详情在独立鉴权后直接调用组装方法，申请数据保持原样。
- 已恢复记录返回 `not_in_recycle`，异常状态返回 `not_recyclable`，只携带提示文案。
- 草稿沿用草稿详情字段，不输出审批阈值、路线、轮次；失败申请保留原状态、轮次、任务和日志。
- 失败申请的快照只做只读检查，缺失或损坏时在顶部提示。
- 采购价沿用普通详情范围。失败申请若 `approval_round<1`，非申请人查看时采购价脱敏。
- Controller 调用 `maskShippingOutput`，并设置 `can_edit_phone=0`。
- Service 与 Controller 均强制 `can_approve=false`、`approval_task_id=0`、`is_recycle_view=true`；审批 CSRF 与审批地址为空。
- 删除原因与恢复信息按白名单格式化；替代授权等内部审计继续隐藏。
- 顶部提示包含已删除、删除人、删除时间、恢复去向和关联订单限制。

### 3.5 恢复

- 独立 CSRF 会话键 `ship_restore_csrf`，绑定 `aid`，使用 `hash_equals` 比对。
- Controller 只读取 `apply_id`、`recycle_version`、`csrf_token`，其他参数被忽略。
- 事务顺序：开启事务 → 申请主键行 `FOR UPDATE` → 复核账号启用状态 → 校验回收范围 → 重算并比对删除版本 → 生成审计内容 → 条件更新 → 写入 `restore_apply` → 提交。
- 条件更新为 `id`、`is_deleted=1`、`status`、`approval_round`，只修改 `is_deleted=0`、`deleted_by=NULL`、`deleted_at=NULL`、`update_time`。

## 4. 删除版本、事务锁、审计、幂等及不确定结果

### 4.1 删除版本

`recycle_version` 为以下内容 JSON 的 SHA-256：版本号、申请 ID、状态、审批轮次、删除人、删除时间、最近一条生命周期日志 ID。生命周期日志包括 `delete_draft`、`delete_rejected`、`restore_apply`。

- 同一秒内恢复后再次删除，会新增删除日志，旧版本失效。
- 缺少生命周期日志时以 0 参与计算，不伪造日志；详情提示未找到本次删除审计。此后一旦发生恢复，就会产生新的生命周期日志。
- 生命周期日志查询异常时，列表加载失败，恢复回滚并返回失败。

### 4.2 事务锁与 REPEATABLE READ

- 恢复事务只锁申请主表主键行，事务内不访问订单表。
- 若当前连接已处于事务中则拒绝执行，避免沿用外层旧快照。
- 开启事务前预热表结构缓存，事务内第一条语句为申请行锁，之后的普通读取建立在拿锁之后的快照上。
- 不对日志表额外加锁，避免间隙锁。

### 4.3 审计

`crm_shipping_approval_log` 新增一行：`action=restore_apply`，`task_id=NULL`，恢复人 ID 与姓名快照，`operator_role=system_admin`，`before_status` 与 `after_status` 相同，`create_time` 为恢复时间。

`opinion` 记录申请编号、原申请人、恢复人、状态、阶段、轮次、原删除人及姓名、原删除时间、原删除日志 ID、生命周期日志 ID、原 `update_time`、恢复时间、恢复前后 `is_deleted`、删除版本前 16 位。编码失败或超过 1000 时回滚，不截断。旧审计与轮次快照保持不变。

### 4.4 幂等与结果处理

| 场景 | 结果 |
|---|---|
| 重复或并发后到的恢复 | `not_in_recycle`，不写审计 |
| 删除版本变化 | `stale_version`，提示刷新后重新确认 |
| 状态异常 / 记录缺失 | `not_recyclable` / `not_found` |
| 更新、审计或锁内查询失败 | 整体回滚，`failed` |
| COMMIT 异常 | `result_uncertain`，不回滚、不复查、不重试 |
| 应用日志写入异常 | 被吞掉，不覆盖业务结果 |
| 提交后订单状态读取失败 | 仍返回成功，订单状态记为 `unknown` |
| Controller 未预期异常 | 按 `result_uncertain` 返回 |

## 5. 恢复后的权限、占量与列表角标行为

- 草稿回到草稿箱，20/40 回到审核失败列表。
- 订单回收、缺失或异常时恢复可以成功，原有编辑、保存、提交、再提限制继续生效。
- 缺快照或快照损坏的失败申请恢复后仍受原门禁限制。
- 恢复不增加占量，不发通知，不调用提交、再提、审批或厂家流程。
- admin 恢复他人失败申请后仍不能代编、代存、代再提或代审批。
- 已恢复记录无法再通过回收详情读取。
- 前端恢复成功后刷新回收列表与总数；当前页仅剩一条且不是第一页时回到上一页。
- 草稿恢复调用已打开草稿箱的 `refreshDraftShipList`；失败申请恢复调用 `refreshFailedShipList` 与 `crmRefreshFailedShipBadge`。角标统计口径未改。
- 只调用列表页暴露的刷新函数，编辑页不受影响。联动刷新异常不影响恢复成功提示。
- 跨窗口通过 `BroadcastChannel` 仅发送事件类型。
- 过期列表、过期详情、网络错误和 `result_uncertain` 均提示并刷新核验，不自动重发恢复请求。

## 6. 实际新增／修改文件

| 文件 | 变更 |
|---|---|
| `application/admin/controller/Ship.php` | 修改：三个入口、方法校验、入口鉴权、独立恢复 CSRF |
| `application/admin/service/ShippingApplyService.php` | 修改：回收列表、详情、恢复；提取共享组装方法；隐藏恢复日志 |
| `application/admin/view/ship/apply_detail.html` | 修改：过期提示、回收视图关闭审批、不改写地址 |
| `application/admin/view/ship/draft_ship.html` | 修改：仅新增 `refreshDraftShipList` |
| `application/admin/view/ship/recycle_ship.html` | 新增：回收列表页 |
| `tests/shipping_apply_recycle_test.php` | 新增：专项测试 |
| `豫工CRM_发货申请回收_第二阶段实施报告.md` | 新增：本报告 |

没有超出预计范围的文件。

## 7. 数据库无需变更的确认

未新增或修改表结构、索引、配置、菜单及角色授权。恢复复用 `crm_shipping_apply` 现有删除字段和 `crm_shipping_approval_log`。

## 8. PHP、真实模板编译、前端脚本测试结果

- `php -l`：`Ship.php`、`ShippingApplyService.php`、`tests/shipping_apply_recycle_test.php` 均通过。
- 使用真实 ThinkPHP 模板引擎渲染 `recycle_ship`、`apply_detail`、`draft_ship`，编译缓存写入临时目录，编译后的 PHP 均通过 `php -l`。模板类断言 9 项通过。
- 渲染后的页面脚本在 Node 中执行，Layui 模板由项目自带 `laytpl.js` 解析。前端类断言 69 项通过，其中包含隔离库真实详情数据的渲染检查。

## 9. 专项及旧回归结果

### 9.1 本轮专项

`tests/shipping_apply_recycle_test.php` 覆盖 R01～R29。

| 类别 | 证据类型 | PASS | FAIL |
|---|---|---|---|
| S | 静态代码检查 | 13 | 0 |
| L | 纯逻辑 | 87 | 0 |
| M | Mock 与 Controller 调用 | 68 | 0 |
| T | 真实模板编译 | 9 | 0 |
| D | 隔离 MySQL 真实 Service 流程 | 360 | 0 |
| C | 隔离 MySQL 多进程并发 | 21 | 0 |
| J | Node 执行页面脚本 | 69 | 0 |
| 合计 | | 627 | 0 |

SKIP 为 0。默认不连库模式为 PASS 221、FAIL 0、SKIP 1，是上述结果的子集，不重复累计。

### 9.2 既有专项回归

| 脚本 | 证据类型 | PASS | FAIL | SKIP |
|---|---|---|---|---|
| `tests/shipping_order_recycle_linkage_test.php` | 隔离 MySQL | 305 | 0 | 0 |
| `tests/order_recycle_phase2_test.php` | 隔离副本连接隔离 MySQL | 158 | 0 | 0 |

### 9.3 历史发货测试

55 个 `runtime/` 历史脚本在隔离项目副本中运行，并用基线版本的 4 个修改文件复跑对照。55 个脚本的失败项与基线完全一致，没有新增回归。合计 PASS 1888、FAIL 49，脚本自带 not_tested 84 项。

| 脚本 | PASS | FAIL | 基线对照 |
|---|---|---|---|
| m42b2b2a_approval_mock_test | 43 | 9 | 相同 |
| m42b2b2a_p1_round_consistency_test | 20 | 3 | 相同 |
| m42b2b2a_p1_strict_evidence_test | 47 | 2 | 相同 |
| m42b2b2b2_controller_frontend_mock_test | 37 | 0 | 相同 |
| m42b2a_service_session_test | 23 | 7 | 相同 |
| m42c1b_list_session_readonly_test | 41 | 7 | 相同 |
| m4_1b1_p1_fix_test | 35 | 3 | 相同 |
| m4_1b1_pure_test | 47 | 0 | 相同 |
| m4_1b2a_auth_p1_test | 34 | 0 | 相同 |
| m4_1b2a_pure_test | 56 | 3 | 相同 |
| m4_1b2b2a_commit_p1_test | 50 | 0 | 相同 |
| m4_1b2b2a_submit_pure_test | 42 | 0 | 相同 |
| m4_1b2b2b_controller_gate_test | 59 | 3 | 相同 |
| m4_1c2_csrf_mock_test | 17 | 2 | 相同 |
| m4_1c2_frontend_static_test | 36 | 1 | 相同 |
| m4_1c2_p1_submit_safety_test.js | 51 | 2 | 相同 |
| m4_1c2_token_recovery_test.js | 23 | 0 | 相同 |
| m42a2_auth_matrix_mock_test | 13 | 0 | 相同 |
| m42a2_pure_functions_test | 27 | 0 | 相同 |
| p1_approver_map_logic_test | 29 | 0 | 相同 |
| m42b2a_js_syntax_check.js | 1 | 0 | 相同 |
| m42b2a_pending_query_mock_test | 19 | 0 | 相同 |
| m42c1b_js_syntax_check.js | 3 | 1 | 相同 |
| m42c1b_static_feature_test | 77 | 1 | 相同 |
| m42c2b2a_p1_snapshot_safety_test | 47 | 0 | 相同 |
| m42c2b2a_snapshot_mock_test | 27 | 0 | 相同 |
| m42c2b2a_snapshot_pure_test | 26 | 0 | 相同 |
| m42c2b2b2_backfill_pure_mock_test | 50 | 0 | 相同 |
| m42c2b2c2_p1_safety_static_mock_test | 28 | 0 | 相同 |
| m42c2b2c2_p2_affected_rows_mock_test | 30 | 0 | 相同 |
| m42c2b2c2_rejected_edit_mock_test | 29 | 0 | 相同 |
| m42c32_frontend_static_test.js | 11 | 0 | 相同 |
| m42c32_p1_2_work_hash_audit_mock_test | 42 | 0 | 相同 |
| m42c32_p1_resubmit_evidence_mock_test | 30 | 0 | 相同 |
| m42c32_resubmit_pure_mock_test | 23 | 0 | 相同 |
| m42c42_badge_js_unit_test.js | 25 | 0 | 相同 |
| m42c42_count_filter_mock_test | 17 | 0 | 相同 |
| m42c42_frontend_static_test.js | 26 | 0 | 相同 |
| m42c42_p1_refresh_auth_mock_test.js | 71 | 0 | 相同 |
| m42c42_p1_static_contract_test.js | 20 | 0 | 相同 |
| m42c42_static_feature_test | 52 | 0 | 相同 |
| m42c52_frontend_static_test.js | 23 | 0 | 相同 |
| m42c52_identity_scope_mock_test | 55 | 0 | 相同 |
| m42c52_p1_2_commit_uncertain_mock_test | 53 | 0 | 相同 |
| m42c52_p1_2_static_contract_test | 25 | 0 | 相同 |
| m42c52_p1_3_commit_log_isolation_mock_test | 34 | 0 | 相同 |
| m42c52_p1_3_log_fail_independent_model_test | 18 | 0 | 相同 |
| m42c52_p1_3_static_contract_test | 17 | 0 | 相同 |
| m42c52_p1_frontend_escape_test.js | 22 | 0 | 相同 |
| m42c52_p1_recover_evidence_mock_test | 50 | 0 | 相同 |
| m42c52_p1_static_contract_test | 37 | 0 | 相同 |
| m42c52_service_pure_test | 14 | 0 | 相同 |
| m42c52_static_feature_test | 71 | 3 | 相同 |
| m4_2c_6_2_tests/run_static_and_mock_tests | 43 | 1 | 相同 |
| m4_2c_6_2_p1_tests/run_static_and_mock_tests | 42 | 1 | 相同 |

历史失败来自旧 Mock 缺少订单锁替身、历史样本变化和过期的静态断言。与发货无关的统计类测试未运行。

## 10. 测试实例、夹具、副作用及清理方式

- 在系统临时目录 `crm_apply_recycle_iso_run` 启动独立 MySQL 5.7.26 实例（127.0.0.1:33917），以只读方式复制业务库 92 张表到 `crm_ship_recycle_iso`，并写入 `zz_isolated_test_marker`。
- 专项脚本在写入前校验库名、端口、标记、数据目录，并确认实例中不存在业务库名。端口 3306 和无法确认的实例均被拒绝。
- 夹具包括带随机前缀的账号、订单、厂家、草稿、20/40 失败申请、异常状态和分页样本。脚本结束时按夹具 ID 删除，并恢复发货配置和 admin 启用状态。
- Session、缓存、日志、模板缓存使用 `crm_apply_recycle_*` 临时目录，队列改为 Sync。
- 历史回归、HTTP 和浏览器验证使用临时目录中的项目副本。副本的数据库指向隔离实例，缓存、会话和队列改为文件或同步方式，硬编码 Redis 端口改为无效端口。
- 未访问或清理 Redis、原 Session、队列和业务缓存。
- 测试结束后关闭隔离 MySQL 与临时 Web 服务，并删除整个临时目录。

复跑隔离库测试需重新准备独立 MySQL 实例：库名 `crm_ship_recycle_iso`，账号 `iso` / `iso_test_only`，标记表 `zz_isolated_test_marker`，然后设置 `CRM_SHIP_ISO_PORT` 运行脚本。

## 11. 原业务数据保护情况

业务库 `crmneimao` 只执行了只读查询和复制。结束时 92 张表的校验和与开始前完全一致。

## 12. 已验证与未验证项、缺陷及观察项

| 类别 | 状态 |
|---|---|
| 真实数据库 | 已验证，隔离 MySQL |
| 并发 | 已验证：并发恢复、等待锁期间日志变化与账号停用、订单锁不阻塞恢复、恢复与删除/保存/编辑/再提竞争 |
| COMMIT 不确定 | 已验证，通过测试子类在提交点注入异常；未模拟真实网络断连 |
| 真实 HTTP | 已验证，在隔离项目副本的 PHP 内置服务器上检查列表、方法拒绝、CSRF、非法参数、非指定账号和未登录访问 |
| 浏览器交互 | 已验证，在隔离副本中执行筛选、重置、空状态、分页、详情、恢复、过期提示，以及真实后台框架内的草稿箱、失败列表和角标联动 |
| 布局 | 通过 DOM 尺寸测量：回收操作列 200px 内两个按钮同行完整显示；草稿箱操作列 360px 内 4 个按钮同行完整显示 |
| 页面截图目视检查 | 未验证，浏览器窗口处于隐藏状态无法截图 |
| 正式本地站点登录验收 | 未验证，留待用户人工验收 |

测试过程中发现并修复一处缺陷：恢复事务开始前获取 PDO 的调用方式错误，导致恢复失败。已改为 `Db::connect()->getConnection()->getPdo()` 并重新验证。

观察项：

- 跨窗口通知只由其他已打开的回收列表页接收，再由该页联动其所在后台框架内的列表。
- 草稿编辑权限沿用原有规则，本轮未新增任何代办权限。
- 本地业务库当前有 7 条已删除草稿和 3 条已删除的产品经理驳回申请，没有 40 状态样本。
- 未开发永久删除、冻结／解冻、受控取消、抄送、厂家流程和发货导出。

## 13. 本地浏览器人工验收清单

- [ ] admin 登录后从“发货管理 → 发货申请回收”进入列表。
- [ ] 列表字段完整，“查看详情”“恢复”直接显示。
- [ ] 关键字、类型、申请人、删除日期范围筛选及重置正常，总数正确。
- [ ] 草稿回收详情顶部显示删除信息与去向，无审批字段和写操作按钮。
- [ ] 失败申请回收详情保留原审批进度与日志，并显示删除历史。
- [ ] 点击“恢复”出现确认框，核对申请编号、删除前状态和恢复去向。
- [ ] 恢复后该记录离开回收列表，并出现在草稿箱或审核失败列表。
- [ ] 恢复失败申请后，审核失败角标同步更新。
- [ ] 恢复后的普通详情不显示删除和恢复日志。
- [ ] 草稿箱操作列 4 个按钮仍完整显示。
- [ ] 其他账号无法访问回收页面。

注意：在正式本地站点执行恢复会修改 `crmneimao` 中的对应申请。

## 14. Git 状态

`git diff --stat`：

```
 application/admin/controller/Ship.php              |  309 ++++++
 application/admin/service/ShippingApplyService.php | 1144 +++++++++++++++++++-
 application/admin/view/ship/apply_detail.html      |   15 +-
 application/admin/view/ship/draft_ship.html        |    5 +
 4 files changed, 1468 insertions(+), 5 deletions(-)
```

`git diff --check`：无输出，通过。

`git status --short`：

```
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/draft_ship.html
?? application/admin/view/ship/recycle_ship.html
?? tests/shipping_apply_recycle_test.php
?? 豫工CRM_发货申请回收_第一阶段只读分析报告.md
?? 豫工CRM_发货申请回收_第二阶段实施报告.md
```

## 15. 是否具备本地页面验收条件

具备。无需数据库变更或菜单调整，使用 admin 登录本地站点即可按第 13 节验收。

## 16. 边界确认

未更新计划书、旧说明文档和旧报告；未修改菜单及角色授权数据；未修改 `Index.php`；未执行 Git 提交、推送、回退或部署。
