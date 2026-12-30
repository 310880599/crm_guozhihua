# 豫工CRM M4-3 补充确认并发当前读与锁后复核 最小补修实施报告

本轮按已授权范围，先用当前源码和隔离库复核问题，再完成最小补修、并发测试和本报告。未提交、未推送、未部署。补修完成后停止，等待本地验收。

---

## 1. 当前工作区、分支、HEAD 及原有改动

| 项 | 实际值 |
|---|---|
| 工作区 | `F:/phpstudy_pro/WWW/guoneizuixinone/final-version-of-crm` |
| 分支 | `master` |
| HEAD | `faaa71bfb1b18652da50dac0b429e9b090b98427` |
| 最近提交 | `faaa71b 内贸CRM：完成管理员受控取消及履约路径探测补修，本地初步验收通过` |

本轮开始时工作区已有未提交改动，全部保留，未回退、未覆盖、未清理。未执行 `git add` / `commit` / `push`。

补修开始前已存在的未提交内容包括：`Ship.php`、`ShippingApplyRoundSnapshotService.php`、`ShippingApplyService.php`、发货列表/详情模板、取消/冻结/回收/联动测试、主说明书，以及未跟踪的 M4-3 Service/模板/专项测试和既有报告。本轮未改主说明书，也未覆盖历史报告。

阅读依据：`豫工CRM_M4-3抄送与厂家清单_四类边界问题补修实施报告.md`、当前 `ShippingCcService.php`、`ShippingApplyService.php` 中补充确认/最终审批/历史补齐调用链、`tests/shipping_apply_cc_bill_test.php`。缺陷以当前源码和隔离复现为准。上一轮报告中“锁后重查管理员”的表述未直接当作本轮已验证结论。

---

## 2. 当前源码是否证实问题

**结论：当前源码证实问题 A、B 均存在。**

补修前 `ShippingCcService::insertConfirmAudit()` 的实际顺序是：

1. `beginOwnedTransaction()` 开启自有事务；
2. `requireDesignatedAdmin()`，内部对 `admin` 做普通 `SELECT`；
3. 再对 `crm_shipping_apply` 执行 `lock(true)`，即 `SELECT ... FOR UPDATE`；
4. 锁内核对状态、轮次、快照后，调用 `findValidSwitchConfirm()` / `findValidRecipientConfirm()` / `findValidConfirmLog()`，对确认日志做普通 `SELECT`。

对应源码事实：

- 事务外 `saveSwitchConfirm()` / `saveRecipientConfirm()` / `loadConfirmContext()` 仍会预检查指定管理员。这只能作为入口预检。
- 事务内管理员复核发生在申请行锁之前。
- `requireDesignatedAdmin()` 使用普通查询，不是当前读。
- `findValidConfirmLog()` 使用普通查询，不是当前读。
- 上一轮已把抄送行、清单主表改成锁内 `FOR UPDATE`，但确认依据仍走普通查询。

因此：

**问题 A 成立。** 管理员复核发生在等待申请行锁之前。等待期间若管理员被停用，取得申请锁后仍可能沿用锁前检查结果继续写入。

**问题 B 成立。** 本库隔离级别为 REPEATABLE-READ。事务内第一次普通查询会建立一致性快照。其后即使拿到申请行锁，后续普通查询仍可能读到旧快照，而不是等待期间已提交的最新确认。

隔离复现只连接已核验的 `127.0.0.1:33918` / `crm_ship_recycle_iso`。复现步骤：等待方先普通读取管理员和确认日志以建立快照，另一连接提交“停用管理员 + 新增确认日志”，等待方再 `SELECT ... FOR UPDATE` 申请行，随后分别做普通读和当前读。

| 观察 | 隔离复现结果 |
|---|---|
| 锁后普通读管理员 `is_open` | `1`（旧快照） |
| 锁后 `LOCK IN SHARE MODE` 读管理员 `is_open` | `0`（当前已提交状态） |
| 锁后普通读确认日志最大 ID | 空，看不到新日志 |
| 锁后当前读确认日志最大 ID | `1100`，与另一连接刚插入的日志一致 |

这证明：仅取得申请行锁，并不能让后续普通查询自动看到最新已提交数据。

上一轮专项测试里已有“等锁期间停用账号确认拒绝”。该用例在确认子进程写出 `.started` 后立刻停用管理员，而 `.started` 发生在 `saveSwitchConfirm()` 之前。请求可能在事务外预检阶段就被拒绝，不能证明锁后复核，也不能证明 REPEATABLE-READ 旧快照已被消除。

---

## 3. 修复前后的执行顺序

### 3.1 补充确认写事务

补修前：

1. 开启事务
2. 普通查询复核管理员
3. 申请行 `FOR UPDATE`（此处可能等待）
4. 锁内核对删除标记、状态、轮次、快照
5. 锁定本轮抄送和清单
6. 普通查询读取有效确认
7. 幂等 / 更正 / 生成后拒绝
8. 提交

补修后：

1. 事务外保留原有身份、二次确认、状态和快照预检
2. 开启自有事务；若 PDO 已在事务中则拒绝嵌套
3. 申请行 `FOR UPDATE`（同一申请的确认写入仍在此串行）
4. 申请锁取得后，按当前会话 `admin_id=1` 对管理员做 `LOCK IN SHARE MODE` 当前读，要求账号存在且 `is_open=1`
5. 锁内复核未删除、状态 10/30/50、轮次、快照 ID、schema 版本、`payload_hash`
6. 锁定本轮抄送和清单，判断是否已生成
7. 对确认日志 `FOR UPDATE` 当前读，作为幂等、是否允许更正、`previous_log_id`、`supersedes_log_id` 的唯一依据
8. 提交；COMMIT 不确定仍返回 `result_uncertain`，不自动重试

事务外预检保留，但不能代替锁后当前读复核。身份只取现有可信会话 `session('aid')`，不接受前端传入的管理员身份。

### 3.2 最终审批与历史补齐

这两条写路径原本就是先锁订单、再锁申请，申请锁之前主要是锁定读。但它们通过 `resolveRoundSwitches()` / `resolveExpectedCcRows()` 读取确认依据。为避免共用方法在写事务中继续普通查询，本轮让生成和补齐在已持有申请锁后，对确认日志使用同样的当前读。

详情页、预览、只读完整性核验仍走默认普通查询，没有给所有详情读取统一加写锁，也没有改全局隔离级别。

---

## 4. 如何保证锁后管理员状态和确认日志采用当前数据

### 4.1 管理员

- 锁后调用 `requireDesignatedAdmin(true)`。
- 当前读语句为：`SELECT admin_id,username,is_open FROM admin WHERE admin_id=? LOCK IN SHARE MODE`。
- `LOCK IN SHARE MODE` 是 InnoDB 当前读，能看到等待期间已提交的停用结果；同时阻止本事务提交前该管理员行被改写。
- 不使用锁前普通查询结果，也不使用 `isDesignatedFailedApplyAdmin()` 在锁后再做一次普通查询来代替当前读。

### 4.2 确认日志

- `findValidConfirmLog(..., $currentRead=true)` 在原查询上增加 `FOR UPDATE`。
- `insertConfirmAudit()` 在申请锁、抄送锁、清单锁之后，以当前读取得最新有效确认。
- 因此：
  - 与最新有效确认相同：幂等返回，不新增成功审计；
  - 与最新有效确认不同且尚未生成：按更正写入，`previous_log_id` / `supersedes_log_id` 指向紧邻的上一条有效确认；
  - 已有本轮抄送或清单：内容不同则拒绝，不改已生成结果。

### 4.3 未采用的做法

- 未把数据库隔离级别改成 READ-COMMITTED。
- 未给详情、预览、列表等普通读取统一加锁。
- 未在确认事务一开始就锁管理员行。确认锁序保持“先申请、后管理员当前读”。

---

## 5. 锁序及兼容性说明

相关入口现有锁序：

| 入口 | 锁序 |
|---|---|
| 补充确认 | 申请 → 管理员共享锁 → 本轮抄送 → 本轮清单 → 确认日志当前读 |
| 最终审批 | 订单 → 订单产品行 → 申请 → 本轮任务 → 申请明细 → 抄送/清单 → 确认日志当前读 |
| 历史补齐 | 订单 → 订单产品行 → 申请 → 管理员普通复核（申请锁之后）→ 生成时再当前读确认日志 |

确认入口不先锁订单，也不先锁管理员。审批/补齐仍是先订单后申请。确认在持有申请锁后再共享锁管理员，不会形成“管理员 → 申请”的反向锁序。

审批和补齐本身不锁 `admin` 行，因此不会与确认的管理员共享锁构成交叉等待。

兼容性处理：

- `findValidSwitchConfirm()`、`findValidRecipientConfirm()`、`resolveRoundSwitches()`、`resolveExpectedCcRows()` 增加可选参数 `$currentRead=false`，旧调用保持普通读。
- `persistM43ArtifactsInCurrentTx()` 生成抄送集合时传入当前读。最终审批和历史补齐都走该方法。
- `backfillCcBill()` 在申请锁后做完整性核验时，传入当前读，避免补齐判断依据过时。
- 详情只读字段 `buildApplyCcBillViewFields()` 和预览仍用默认普通读。

申请行锁继续保护同一申请的确认写入串行。后到的确认必须等前一笔提交或回滚后，才能当前读到最新有效日志。

---

## 6. 实际修改文件

| 文件 | 本轮改动 |
|---|---|
| `application/admin/service/ShippingCcService.php` | 确认事务改为先锁申请，再当前读复核管理员；确认依据改为当前读；增加写路径 `$currentRead` 参数；保留事务外预检、自有事务、嵌套拒绝和 `result_uncertain` |
| `application/admin/service/ShippingApplyService.php` | 仅调整生成/补齐读取确认依据的调用：`persistM43ArtifactsInCurrentTx()`、`verifyM43CompletenessReadonly()`、`backfillCcBill()`。原因是这些写路径与确认共用确认解析方法，必须避免生成依据过时 |
| `tests/shipping_apply_cc_bill_test.php` | 增加可观察同步的并发用例，并让确认/审批/补齐 worker 能报告“即将等待申请锁”和“持锁未提交” |

未改数据库结构，未执行 DDL，未改业务库、Redis、菜单、配置、主说明书或历史报告。未扩展 M5/M6。

---

## 7. 并发测试时序、返回结果、最终数据库记录

隔离环境：PHP 7.4.3；`127.0.0.1:33918`；库名 `crm_ship_recycle_iso`；标记 `zz_isolated_test_marker=crm_ship_recycle_iso`；数据目录 `C:\Users\Administrator\AppData\Local\Temp\crm_m43_bound_iso_20261230\data\`；REPEATABLE-READ。`SHOW DATABASES` 无 `crmneimao`。数据目录不在 `phpstudy_pro` 下。业务库 `crmneimao` 未做写测试。

同步方式：子进程写 `.held` / `.waiting`，主进程 `waitFile()` 等待这些文件出现后再停用管理员或释放持锁事务。释放使用 `hold_until` 文件，而不是固定 sleep 猜测业务完成。

### 7.1 等待申请锁期间管理员被停用

时序：

1. 持锁进程锁定申请并写出 `.held`
2. 确认请求通过事务外预检，进入写事务，写出 `.waiting`，开始等待申请锁
3. 另一连接把 `admin_id=1` 的 `is_open` 改为 0 并提交
4. 释放申请锁
5. 确认请求取得申请锁后做管理员当前读

结果：确认返回失败；该申请成功确认日志数为 0。测试结束后隔离库管理员已恢复 `is_open=1`。

### 7.2 / 7.3 / 7.4 等待期间另一事务保存新确认，旧确认不得被误判，更正链指向 L1

时序：

1. 原有效确认为 L0：开关 `1/1`
2. 另一确认事务写入内容不同的 L1：开关 `0/0`，在提交前持有申请锁并写出 `.held`
3. 当前请求提交与 L0 相同、与 L1 不同的 `1/1`，写出 `.waiting` 后等待
4. L1 提交后，当前请求继续

结果：

- 当前请求成功，且不是幂等“此前已保存”
- 确认日志共 3 条：L0、L1、L2
- L2 的 `previous_log_id` / `supersedes_log_id` 等于 L1，不等于 L0

### 7.5 相同最新确认幂等

时序与 7.2 相同，但当前请求提交与 L1 相同的 `0/1`。

结果：返回成功且 `idempotent=true`；`log_id` 等于 L1；确认日志仍为 2 条。

### 7.6 等待期间最终审批已生成，确认固化

时序：

1. 先保存确认
2. 最终审批在提交前持锁并写出 `.held`，此时本轮抄送和清单已在该未提交事务中生成
3. 内容不同的确认写出 `.waiting` 后等待
4. 审批提交后，确认取得申请锁

结果：审批成功；不同内容确认被拒绝；确认日志条数保持生成前数量；抄送和清单行数保持生成后的完整结果。

### 7.7 确认与最终审批、历史补齐并发

最终审批：L1 持锁未提交时，审批已锁定订单并等待申请锁；L1 提交后审批继续。生成结果不含 `super_admin` / `team_leader`，与 L1 的 `0/0` 一致，并生成 1 张清单。

历史补齐：先按 L0 生成再删除本轮抄送和清单，制造可补齐且仍允许确认的状态。L1 持锁期间补齐等待申请锁；L1 提交后补齐按 L1 生成，抄送不含对应角色，清单 1 张。

---

## 8. 测试结果和未测项

### 8.1 静态检查

| 项 | 结果 |
|---|---|
| `php -l` `ShippingCcService.php` | 无语法错误 |
| `php -l` `ShippingApplyService.php` | 无语法错误 |
| `php -l` `tests/shipping_apply_cc_bill_test.php` | 无语法错误 |
| `git diff --check` | 无输出 |

### 8.2 未设置隔离端口：静态 / 逻辑 / 模板 / Mock，不连业务库

| 脚本 | 结果 | 类型 |
|---|---|---|
| `tests/shipping_apply_cc_bill_test.php` | PASS=63 FAIL=0 SKIP=1 | 静态、纯逻辑、模板编译；跳过数据库 |
| `tests/shipping_apply_cancel_test.php` | PASS=110 FAIL=0 SKIP=1 | 取消回归，跳过数据库 |
| `tests/shipping_apply_freeze_test.php` | PASS=71 FAIL=0 SKIP=1 | 冻结回归，跳过数据库 |
| `tests/shipping_apply_recycle_test.php` | PASS=221 FAIL=0 SKIP=1 | 申请回收回归，跳过数据库 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS=98 FAIL=0 SKIP=1 | 订单联动回归，跳过数据库 |

### 8.3 隔离库 33918：真实数据库测试

| 脚本 | 结果 | 类型 |
|---|---|---|
| `tests/shipping_apply_cc_bill_test.php` | PASS=206 FAIL=0 SKIP=0（S24 L14 T25 D143） | 含真实隔离库并发；COMMIT 不确定仍为 Mock |
| `tests/shipping_apply_cancel_test.php` | PASS=189 FAIL=0 SKIP=0 | 受控取消回归 |
| `tests/shipping_apply_freeze_test.php` | PASS=183 FAIL=0 SKIP=0 | 冻结回归 |
| `tests/shipping_apply_recycle_test.php` | PASS=627 FAIL=0 SKIP=0 | 申请回收回归 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS=305 FAIL=0 SKIP=0 | 订单回收与发货联动回归 |

本轮新增并通过的隔离并发用例：

- 前置通过后等锁停用管理员拒绝且不写确认
- 等锁期间新确认提交后旧内容按更正处理
- 更正链 `previous_log_id` / `supersedes_log_id` 指向 L1
- 等锁后与最新确认相同则幂等不新增日志
- 等待期间生成后不同确认拒绝且结果不变
- 确认与最终审批并发时生成依据为最新确认
- 确认与历史补齐并发时生成依据为最新确认

未用 Mock 冒充上述数据库并发验证。

### 8.4 未测项

- 真实 MySQL 断线或操作系统杀连接。COMMIT 不确定仍只用 Mock 注入。
- 浏览器登录后的人工点击验收。本轮未登录业务站点，避免把写操作带进 `crmneimao`。
- 未连接线上数据库或 Redis。
- 未单独做“对象补充确认”的同等并发矩阵；对象确认与开关确认共用 `insertConfirmAudit()` 和同一套当前读方法。
- 未开发清单下发、厂家登录、接单、实发或外部通知。

---

## 9. `git diff --check` 与最终 `git status`

`git diff --check` 无空白错误输出。

交付时 HEAD 仍为 `faaa71bfb1b18652da50dac0b429e9b090b98427`。

`git status --short`：

```
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyRoundSnapshotService.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/all_ship.html
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/my_ship.html
 M tests/shipping_apply_cancel_test.php
 M tests/shipping_apply_freeze_test.php
 M tests/shipping_apply_recycle_test.php
 M tests/shipping_order_recycle_linkage_test.php
 M 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? application/admin/service/ShippingCcService.php
?? application/admin/service/ShippingFactoryBillService.php
?? application/admin/view/ship/cc_detail.html
?? application/admin/view/ship/factory_bill_detail.html
?? application/admin/view/ship/factory_bill_list.html
?? application/admin/view/ship/my_cc.html
?? docs/豫工CRM_发货管理V2_受控取消与路径探测补修成果同步说明.md
?? tests/shipping_apply_cc_bill_test.php
?? 豫工CRM_M4-3补充确认并发当前读与锁后复核_最小补修实施报告.md
?? 豫工CRM_M4-3抄送与厂家清单_四类边界问题补修实施报告.md
?? 豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第二阶段实施报告.md
```

相对 HEAD，`ShippingApplyService.php` 的累计差异仍包含此前未提交的 M4-3 内容。本轮对该文件只追加了确认依据当前读的调用。`ShippingCcService.php` 与专项测试仍为未跟踪文件。

---

## 10. 本地人工验收建议

在隔离库或明确可写的本地环境操作。不要对生产库或业务库 `crmneimao` 做写验收。

1. 用启用中的指定管理员打开一张 v1 历史申请，保存开关确认 A，再在生成前改成 B。刷新后应按 B 展示，A 的旧日志仍在。
2. 对同一申请连续两次提交与当前最新确认相同的内容，第二次应提示此前已保存，确认日志不增加。
3. 完成最终审批并生成抄送/清单后，再提交内容不同的确认，应拒绝；已生成抄送、清单和原确认日志保持不变。
4. 生成完成后，重复提交与当前依据相同的确认，应幂等返回。
5. 如需人工观察并发：先让另一会话锁住该申请，再提交补充确认；在确认等待期间停用 `admin_id=1` 并提交，然后释放申请锁。确认应失败，且不新增成功确认日志。验收后立即恢复该管理员启用状态。
6. 回归受控取消、冻结、申请回收：已生成清单的申请仍可按原规则取消并作废清单；冻结和订单回收期间不能补齐。

---

## 11. 未改结构、未提交、等待验收

本轮未修改数据库结构、业务库数据、Redis、菜单、配置、主说明书或历史报告。未执行 `git add`、`commit`、`push`、部署或生产服务操作。

请按第 10 节做本地验收。验收完成前保持当前未提交工作区。当前状态：待本地验收。
