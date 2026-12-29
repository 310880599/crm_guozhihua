# 豫工CRM 发货管理V2 M4-2C-6-3 管理员手动冻结与解冻 第二阶段实施报告

本轮完成代码修改、隔离测试、既有回归和本报告。未执行 `git add`、commit、push、部署或生产服务重启。主说明书和历史报告保持开工前内容。等待本地人工验收。

## 1. 实际工作区、分支、HEAD 及开工前已有改动

| 项 | 结果 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 项目确认 | 豫工内贸 CRM，业务代码位于 `application/` |
| 分支 | `master` |
| HEAD | `991e521dc86969dbaaf777d9c12bba00d45c1ebe` |
| 提交说明 | 内贸CRM：新增发货申请回收，支持已删除草稿和审核失败申请查看与恢复，本地初步验收通过 |

开工前已存在、本轮保留且未回退的未提交改动：

- 修改：`豫工CRM_发货管理V2_开发执行与验收说明书.md`
- 未跟踪：`豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第一阶段只读分析报告.md`
- 未跟踪：`豫工CRM_发货管理V2_订单联动与申请回收成果同步说明.md`

本轮未改上述三份文档。未访问线上数据库或 Redis。写入和并发测试只连接本机独立 MySQL 实例 `127.0.0.1:33918`、库名 `crm_ship_recycle_iso`，并校验隔离标记表；拒绝业务库端口 `3306` 和 `phpstudy_pro` 数据目录。

实施依据：第一阶段只读分析报告、当前根目录开发执行与验收说明书、订单回收与现有发货流程联动专项实施报告、发货申请回收专项实施报告，以及直接相关源码和测试。与提示词冲突时，以提示词和已确认规则为准。

## 2. 用户手动新增字段的本地核验结果

只读核验本地业务库 `crmneimao`，未执行 `ALTER TABLE`，未新增索引，未改业务数据。

库版本 MySQL 5.7.26。`crm_shipping_apply` 与 `crm_shipping_approval_log` 均为 `utf8mb4_general_ci`。`crm_shipping_approval_log.opinion` 为 `varchar(1000) NOT NULL DEFAULT ''`。

`crm_shipping_apply` 末尾字段与要求一致：

| 字段 | 类型 | 空 | 默认 |
|---|---|---|---|
| `is_frozen` | `tinyint(1) NOT NULL` | 否 | `0` |
| `frozen_by` | `int(11)` | 是 | `NULL` |
| `frozen_at` | `datetime` | 是 | `NULL` |
| `freeze_reason` | `varchar(500) NOT NULL` | 否 | `''` |
| `freeze_seq` | `int(11) NOT NULL` | 否 | `0` |

字段实际位于表末尾，前序为 `is_deleted`、`deleted_by`、`deleted_at`。核验时业务表 14 条申请全部 `is_frozen=0`、`freeze_seq=0`。结构符合实施条件，因此继续编码。线上结构未登录复核。

## 3. 各项确认规则的落实位置

| 规则 | 落实 |
|---|---|
| 仅未软删除且状态 10/30/50 可冻结／解冻 | `ShippingApplyService::FREEZE_APPLY_STATUSES`，事务锁内再次判定 |
| 仅当前启用的 `admin_id=1` | Controller `handleFreezeMutation()` 与 Service `resolveFreezeApplyAdmin()` 双重校验；口径复用 `isDesignatedFailedApplyAdmin()`，不因用户名、`group_id=1`、菜单或订单白名单 `[1,393]` 放行 |
| 原因去空白后 1～200 字，二次确认 | `normalizeFreezeReason()`；详情弹窗必填原因并二次确认 |
| 写操作只在统一详情 | 独立 POST `Ship/freezeApply`、`Ship/unfreezeApply`；`allShip` 未知 `op` 仍拒绝，不转发冻结 |
| 列表只展示标识 | `all_ship.html`、`my_ship.html`、`pending_ship.html` 增加“手动冻结”列；全部列表操作列仍为“查看详情”，宽度 100 |
| 订单已回收仍允许独立冻结／解冻 | 冻结事务只锁申请行，不读改订单冻结字段；解冻成功文案在订单仍回收时提示“解除手动冻结后仍不能办理” |
| 草稿、20/40/60、已删除不纳入正常冻结 | 锁内拒绝；原删除和回收范围保持 0/20/40 |
| 原因仅对原有查看权限账号展示 | 详情在原鉴权通过后附加冻结字段；不扩大查看或采购价范围 |
| 冻结独立于 `status` 和 `is_deleted` | 更新只写冻结字段和 `update_time`；不改轮次、任务、快照、占量 |
| 冻结期间禁止新的通过／驳回 | 详情关闭审批且不签发审批 CSRF；`decideApply` 在锁内、幂等重放之后调用 `assertApplyNotFrozenForApproval()` |
| 两项限制独立 | 恢复订单不清除冻结；解冻不恢复订单；两项都解除后只恢复人工继续资格，不自动提交、审批、生成清单或通知 |
| 指定管理员不因此获得代审批、代编辑、代再提 | 冻结入口不进入这些写路径 |

异常冻结：草稿、审核失败或其他不应冻结记录若带冻结痕迹，不自动清除；编辑、保存、提交、再提、替代授权被拒绝并记诊断日志；只读查看仍按原权限。删除草稿、失败软删除保持原权限，删除后冻结字段保留；恢复若读到异常冻结则拒绝，不恢复办理资格。未新增普通用户修复接口。

## 4. 实际修改及新增文件

修改：

- `application/admin/controller/Ship.php`
- `application/admin/service/ShippingApplyService.php`
- `application/admin/view/ship/apply_detail.html`
- `application/admin/view/ship/all_ship.html`
- `application/admin/view/ship/my_ship.html`
- `application/admin/view/ship/pending_ship.html`

新增：

- `tests/shipping_apply_freeze_test.php`
- `豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第二阶段实施报告.md`

未改：`OrderRecycleService.php`、`PhonePrivacyService.php`、草稿箱／失败列表／回收列表／创建页／配置页、菜单和权限数据。无额外生产文件。

为兼容既有联动测试对详情脚本的 jQuery 替身，详情页按钮绑定使用一次性标记加 `.on('click')`，避免重复绑定。该调整只影响绑定方式。

## 5. 权限、事务、审计、版本及异常数据保护

### 5.1 入口与权限

- 冻结、解冻仅接受原始 POST，拒绝 GET、`_method` 和方法伪装。
- 身份只取 Session `aid`，再查库确认 `admin_id=1` 且 `is_open=1`。客户端 `admin_id`、`aid` 等字段不作为身份依据。
- 独立 CSRF：Session 键 `ship_freeze_csrf`，绑定当前账号，格式和 `hash_equals` 校验。
- 无权或不存在统一返回“无权操作或记录不存在”，不泄露申请细节。
- 统一详情在 `readonly=1` 时仍可为指定管理员签发冻结 CSRF；冻结或异常冻结时关闭审批 CSRF。回收详情强制 `can_freeze=0`、`can_unfreeze=0`。

### 5.2 冻结字段

冻结成功：`is_frozen=1`，`frozen_by` 为当前指定管理员，`frozen_at` 为本次时间，`freeze_reason` 为本次原因，`freeze_seq` 加 1，更新 `update_time`。

解冻成功：`is_frozen=0`，`frozen_by=NULL`，`frozen_at=NULL`，`freeze_reason=''`，`freeze_seq` 加 1，更新 `update_time`。

### 5.3 事务、锁和并发

- 冻结／解冻只 `FOR UPDATE` 申请主表行，不引入“先申请、后订单”的反向加锁。
- 若当前连接已在其他事务中，拒绝开启冻结事务，避免误提交调用方事务。
- 取得行锁后重查管理员启用状态、软删除、业务状态、冻结标记和 `freeze_seq`。
- `expected_freeze_seq` 只防旧页面，不作为权限依据。负数、空值、非十进制、溢出一律拒绝，不静默归零。
- `freeze_seq` 达到 `2147483647` 时拒绝继续递增。
- 更新带 `id`、`is_deleted=0`、当前冻结标记、当前版本和允许状态，影响行数必须为 1。
- 重复冻结、重复解冻、旧版本明确拒绝，不写成功审计。
- 审批继续使用“订单 → 申请 → 本轮任务”锁序，锁内检查冻结。已完成任务仅在原严格幂等证据成立时返回历史结果，不因幂等分支继续写入。
- 冻结先成功时，随后通过／驳回失败且任务不变。审批先成功时，冻结按最新状态重新判定资格。
- `COMMIT` 抛错时返回 `result_uncertain`，不在同一连接复查或自动重试。诊断日志失败不覆盖事务结果。

### 5.4 审计

复用 `crm_shipping_approval_log`：

- `action` 为 `freeze_apply` 或 `unfreeze_apply`
- `task_id=NULL`
- `before_status` 与 `after_status` 保持原业务状态
- `opinion` 保存申请编号、操作人、前后冻结标记、前后版本和本次原因；解冻额外保存解除前的 `prev_frozen_by`、`prev_frozen_at`、`prev_freeze_reason`

编码按 `utf8mb4` 最终 JSON 同时检查字节长度和字符长度，上限 1000。超长或编码失败明确失败，主表与日志一起回滚，不截断。普通详情展示“管理员已手动冻结／已解除手动冻结”及可读原因，不输出原始 JSON。删除／恢复日志的原隐藏规则保持不变。

最长合法 200 字原因在隔离库可完整写入。为验证超长回滚，隔离样本在冻结后把库内原因扩到字段上限 500 字，再以 200 字原因解冻；最终 JSON 超过 1000，整单回滚且无解冻审计。

### 5.5 页面

统一详情分别显示订单回收提示和手动冻结提示，二者可同时存在。冻结弹窗展示申请编号、原因、后果和二次确认。网络失败或结果不确定时提示刷新核对，不自动重发。成功后刷新详情，并尝试刷新已打开的待审、我的申请、全部申请列表。文本经既有转义和脱敏链路输出。待审列表将订单暂停与手动冻结分列；已冻结待审详情以 `readonly=1` 打开。

## 6. 本轮测试、基线失败及未测项

隔离实例：端口 `33918`，库 `crm_ship_recycle_iso`，隔离标记 `crm_ship_recycle_iso`，REPEATABLE-READ。样本只写隔离库。

### 6.1 新增专项 `tests/shipping_apply_freeze_test.php`

未设置 `CRM_SHIP_ISO_PORT`：PASS 56，FAIL 0，SKIP 1（隔离库集成与并发未执行）。

设置隔离端口后：PASS 140，FAIL 0，SKIP 0。分类：S 10、L 24、M 10、T 12、D 79、C 5。

覆盖第一阶段 F01～F22，并补充：

- 正常冻结／解冻与异常冻结草稿、失败申请
- 中文、引号、换行、HTML 原因
- 最长合法原因，以及最终审计 JSON 超长回滚
- 解冻日志完整保留解除前冻结信息
- 版本边界、重复请求、伪造 CSRF、伪造申请 ID、伪造身份字段
- 订单已回收时管理员仍可独立冻结／解冻
- `readonly` 详情中管理操作与审批操作分离
- 冻结与审批、订单回收／恢复的真实并发
- Mock 审计失败、事务失败、COMMIT 不确定
- 状态、轮次、任务、快照、占量不变
- 两项限制均解除后仅允许人工继续
- 异常冻结删除后标记保留，恢复被拒绝

F15 的 COMMIT 不确定目前由 Mock 覆盖，未在真实 MySQL 上注入提交失败。

### 6.2 既有回归

隔离端口下：

| 脚本 | 本轮结果 | 对照 |
|---|---|---|
| `tests/shipping_apply_recycle_test.php` | PASS 627，FAIL 0，SKIP 0 | 未设隔离端口时的历史默认结果为 221/0/1；本轮按隔离模式全量执行并通过 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS 305，FAIL 0，SKIP 0 | 中间曾出现 2 项失败：详情脚本 `.off()` 不被联动 UI 替身支持，已改回兼容绑定；另一次 R-23 等待断言未满足，复跑通过，判定为时序波动 |
| `tests/order_recycle_phase2_test.php` | PASSED 158，FAILED 0 | 与历史 158/0 一致；脚本在业务库事务内执行并回滚 |

直接相关历史审批 Mock，位于被忽略的 `runtime/m4_2b_2b_2a_tests/`，未改这些脚本：

| 脚本 | PASS | FAIL | 未测 | 对照 |
|---|---|---|---|---|
| `m42b2b2a_approval_mock_test.php` | 43 | 9 | 2 | 与既有基线相同 |
| `m42b2b2a_p1_round_consistency_test.php` | 20 | 3 | 2 | 与既有基线相同 |
| `m42b2b2a_p1_strict_evidence_test.php` | 47 | 2 | 2 | 与既有基线相同 |

这 14 项失败仍是旧 Mock 未提供订单锁替身，不是本轮新增失败。真实审批路径由隔离库联动、回收和本专项覆盖。未把 Mock 结果写成真实并发通过。

### 6.3 语法、模板和数据保护

- 修改和新增 PHP：`php -l` 通过
- `apply_detail`、`all_ship`、`my_ship`、`pending_ship` 经真实 ThinkPHP 引擎编译，生成 PHP 语法通过
- `git diff --check` 通过
- 业务库复核：申请 14 条、主键和 105、冻结数 0、版本和 0、校验和 `431745210`；审批日志 38 条、校验和 `1939915346`；订单 200 条、已删除 2。与开工后只读快照一致
- 本专项测试使用临时 Session／文件缓存，不访问 Redis。既有订单回收测试会初始化 Redis Session。业务缓存键 `crm_in_*` 保持 14 个。本轮探测本地登录页时新建的临时 Session 已按探测产生的键删除，原有 Session 键未改

### 6.4 未测项

- 真实浏览器登录后的按钮、弹窗、二次确认、刷新和旧页面操作。本机浏览器工具访问本地站点时连接被重置；无代理的本机请求可到达登录页。未使用账号登录，也未在业务库做冻结写入
- 真实 MySQL `COMMIT` 失败注入
- 线上库结构复核
- 厂家清单、抄送、接单、实发、对账对冻结的拦截，因为这些模块本轮不存在或不在范围内

## 7. 真实浏览器人工验收步骤

请使用本地站点 `http://guoneizuixinone.hnyugong.com/`。不要在未备份的前提下对重要业务单做冻结。建议使用可重建的测试申请。

1. 用启用的 `admin`（`admin_id=1`）登录。打开“全部发货申请”，确认操作列“查看详情”完整可见，且没有冻结写按钮。
2. 打开一条未删除、状态为 10、30 或 50 的申请详情。确认指定管理员可见“手动冻结”。
3. 冻结时不填原因应被拒绝；填写原因后应出现二次确认。确认后详情出现手动冻结提示，审批按钮消失。
4. 分别用申请人、当前产品经理、当前产品总监登录，确认能看到冻结标识和原因，但不能审批。直接提交旧审批请求应失败。
5. 用非 1 号账号、停用账号、账号 393 打开同一详情，确认没有冻结／解冻按钮；直接 POST 冻结接口应被拒绝。
6. 解冻时填写原因并二次确认。确认状态、轮次、历史记录不变，且不会自动审批。
7. 将关联订单移入回收后，管理员仍应能冻结和解冻。解冻弹窗和解冻成功提示应写明“解除手动冻结后仍不能办理”。
8. 恢复订单后，若申请仍冻结，审批仍应暂停。两项限制都解除后，须从列表重新进入并人工审批，系统不得自动办理。
9. 同时存在订单回收和手动冻结时，详情应分别显示两条提示。
10. `readonly=1` 打开详情时，审批按钮应关闭；指定管理员的冻结／解冻仍应可用。
11. 在“我的申请”“待我审核”确认冻结标识；待审列表的订单暂停列不应被冻结标识替代。
12. 操作列和固定列按钮不应被裁切。
13. 成功后已打开的关联列表应刷新。断网或超时后页面不应自动重发。

## 8. 当前功能与未来厂家模块的边界

本轮已实现状态 10/30/50 的持久冻结、详情和列表展示、审计、解冻，以及审批写路径拦截。

本轮未实现、也未宣称已受保护：

- 受控取消
- 审核通过后的直接修改或软删除
- 厂家清单、抄送、接单、实发、对账
- 自动通知，或解冻后的自动补办
- 新菜单、新权限节点、新配置开关

状态 50 的冻结目前只保证持久状态、展示、审计和解冻闭环。后续厂家模块必须在各自写事务内检查 `is_frozen`，冻结期间拒绝推进。已接单或已实发后的处理不在本轮推断。

订单回收服务不读写发货冻结字段。申请回收范围仍为已删除的 0/20/40。占量和审批金额规则未改。

## 9. 发布顺序、字段缓存／模板缓存处理及回退限制

建议顺序：

1. 确认目标库已具备本报告第 2 节字段。缺字段时不要发布本轮代码。
2. 发布 Controller、Service 和四个模板。
3. 如存在 ThinkPHP 模板编译缓存，发布后清理对应 `apply_detail`、`all_ship`、`my_ship`、`pending_ship` 编译缓存。本轮未自动清理业务缓存。
4. 当前工程数据库调试开启，MySQL 连接器按 `SHOW COLUMNS` 读取字段。若目标环境启用了字段缓存，发布后需刷新字段缓存，否则新字段可能读不到。
5. 用指定管理员做一次只读详情和列表验收，再做一条可回退测试申请的冻结／解冻。

回退限制：

- 不能把“旧代码能忽略新增字段”当作安全回退。旧代码不识别冻结，可能继续审批或办理，从而绕过冻结限制。
- 若必须回到不识别冻结的版本，应先暂停发货审批、提交、再提及其他相关写入口，再由人工安排发布。
- 本轮不自动停服，不改生产配置。
- 回退代码不会自动清除已写入的冻结标记和审计。恢复办理前需人工核对这些记录。

## 10. 业务数据保护、git diff 及 git status

本轮未对业务库 `crmneimao` 创建样本、冻结记录或执行恢复写入。订单回收既有测试在事务中回滚。业务表计数和校验和保持不变。

`git diff --check`：通过。

当前 `git diff --stat`（含开工前已有的说明书改动）：

```
 application/admin/controller/Ship.php              | 228 ++++++
 application/admin/service/ShippingApplyService.php | 816 ++++++++++++++++++++-
 application/admin/view/ship/all_ship.html          |  24 +
 application/admin/view/ship/apply_detail.html      | 244 +++++-
 application/admin/view/ship/my_ship.html           |  24 +
 application/admin/view/ship/pending_ship.html      |  16 +-
 豫工CRM_发货管理V2_开发执行与验收说明书.md         | 357 ++++++---
```

当前 `git status --short`：

```
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/all_ship.html
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/my_ship.html
 M application/admin/view/ship/pending_ship.html
 M 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? tests/shipping_apply_freeze_test.php
?? 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第二阶段实施报告.md
?? 豫工CRM_发货管理V2_订单联动与申请回收成果同步说明.md
```

实施、验证和报告已完成。未提交、未推送、未部署。等待本地验收。
