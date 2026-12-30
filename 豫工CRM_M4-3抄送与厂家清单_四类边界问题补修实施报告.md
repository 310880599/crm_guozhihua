# 豫工CRM M4-3 抄送与厂家清单 四类边界问题补修实施报告

本轮按已定位的四类边界问题完成源码核对、隔离复现、代码补修、隔离测试与本报告。未提交、未推送、未部署。补修、测试和本报告完成后停止，等待本地验收。

---

## 1. 实际工作区、分支、HEAD 及原有改动

| 项 | 实际值 |
|---|---|
| 工作区 | `F:/phpstudy_pro/WWW/guoneizuixinone/final-version-of-crm` |
| 分支 | `master` |
| HEAD | `faaa71bfb1b18652da50dac0b429e9b090b98427` |
| 最近提交 | `faaa71b 内贸CRM：完成管理员受控取消及履约路径探测补修，本地初步验收通过` |

本轮开始时 HEAD 与补修前记录一致。未执行 `git add` / `commit` / `push`。

补修开始前已存在、本轮完整保留的未提交改动：

- 已修改：`application/admin/controller/Ship.php`、`ShippingApplyRoundSnapshotService.php`、`ShippingApplyService.php`、`all_ship.html`、`apply_detail.html`、`my_ship.html`
- 已修改：`tests/shipping_apply_cancel_test.php`、`shipping_apply_freeze_test.php`、`shipping_apply_recycle_test.php`、`shipping_order_recycle_linkage_test.php`
- 已修改：`豫工CRM_发货管理V2_开发执行与验收说明书.md`（本轮未再改写）
- 未跟踪：`ShippingCcService.php`、`ShippingFactoryBillService.php`、抄送/清单模板、`tests/shipping_apply_cc_bill_test.php`、M4-3 第一/第二阶段报告、取消补修同步说明

读取依据：M4-3 第一阶段只读分析报告、第二阶段实施报告、当前 Service / Ship 控制器与相关模板、`tests/shipping_apply_cc_bill_test.php`。缺陷以当前源码和隔离复现为准。第二阶段报告中的“已覆盖”未直接当作本轮边界已验证。

---

## 2. 四类问题的源码核对与复现证据

隔离复现只连接已校验的 `127.0.0.1:33918` / `crm_ship_recycle_iso`。业务库 `crmneimao` 未做写测试。

### 2.1 问题一：补充确认可在生成后改变，锁内校验不完整

补修前 `ShippingCcService::insertConfirmAudit()` 取得申请行锁后只核对轮次和软删除。未重查指定管理员启用状态、申请状态 10/30/50、快照 ID/版本/哈希，也未按锁内抄送/清单判断生成是否已完成。

隔离复现（v1 快照、确认 A、最终审批生成后再保存开关 `0/0`）：

| 观察 | 补修前结果 |
|---|---|
| `saveSwitchConfirm` | `code=0`，消息“抄送开关补充确认已保存” |
| 确认审计条数 | 1 → 2 |
| 后续解析到的最新确认 | `cc_super_admin=0` |
| 已生成抄送/清单行数、快照哈希 | 保持不变 |
| 申请状态 | 仍为 50 |

已生成名单与新确认可以互相冲突。

### 2.2 问题二：已有清单主表但缺少明细时无法补齐

补修前 `persistExpectedBillsInCurrentTx()` 发现已有主表后立刻调用 `assertExistingBillMatches()`。明细少一条即抛出“已有厂家清单明细数量不一致”。

隔离复现：主表 `item_count=2`，删除 1 条明细后补齐：

| 观察 | 补修前结果 |
|---|---|
| 补齐 | `code=-200`，`已有厂家清单明细数量不一致` |
| 明细行数 | 仍为 1 |
| 保留的原明细主键 | 仍在，未被补齐 |

### 2.3 问题三：完整性核验缺少重要业务字段

第一轮复现在“生成后改确认”污染下，核验失败原因是“抄送集合不完整”，不能当作字段核验结论。随后在干净 v2 已生成申请上单独篡改字段，补修前 `verifyM43CompletenessReadonly()` 仍返回 `ok=true`：

- 清单收货地址改为“被篡改地址”
- 明细产品名称、规格改为其他值
- 清单厂家名称改为其他值
- 清单 `order_id`、明细 `order_item_id` 被改错
- 锁内申请明细品名被改

数量和金额未变时，地址、品名、关联错误仍被当成完整。

### 2.4 问题四：新增写事务缺少提交不确定处理及锁内身份保护

补修前源码检索：

| 检查 | 补修前 |
|---|---|
| `backfillCcBill` 含 `result_uncertain` | 否 |
| `insertConfirmAudit` 锁内检查 `status` | 否 |
| `markMyCcRead` 含 `result_uncertain` | 否 |
| `backfillCcBill` 锁后重查管理员 `is_open` | 否 |

补齐在事务内直接 `Db::commit()`，COMMIT 抛错时按普通失败返回。确认、已读同类。身份只在事务外预检查。

---

## 3. 修复方式和实际文件

| 问题 | 修复位置 | 做法 |
|---|---|---|
| 一 | `ShippingCcService::insertConfirmAudit()`、`saveSwitchConfirm()`、`saveRecipientConfirm()` | 自有事务；锁后重查管理员、删除标记、状态、轮次、快照绑定；用锁内抄送/清单判断是否已生成；相同确认幂等；生成前更正写新旧关系 |
| 一 | `ShippingApplyService::buildApplyCcBillViewFields()`、`apply_detail.html` | 本轮已有抄送或清单时，详情页关闭补充确认按钮。写入口仍以锁内校验为准 |
| 二 | `ShippingFactoryBillService::persistExpectedBillsInCurrentTx()`、`fillMissingItemsOnExistingBill()` | 锁主表和明细；主表身份与汇总一致时只插入缺失明细；异常拒绝；补齐后复核完整集合 |
| 三 | `buildExpectedBills()`、`assertApplyMatchesSnapshotHeader()`、`assertSnapshotMatchesLockedItems()`、`assertBillHeaderMatches()`、`assertBillItemMatches()` | 建立身份、不可变快照、运行状态三类比较；金额定点比较 |
| 四 | `backfillCcBill()`、`insertConfirmAudit()`、`markMyCcRead()` | 拒绝意外嵌套；锁内重查管理员；补齐复核锁定订单与申请 `order_id`；区分提交前失败与 COMMIT 不确定 |
| 四 | `apply_detail.html`、`cc_detail.html` | 识别 `result_uncertain`，提示刷新核验，提交中防重复，刷新后不自动再确认或再补齐 |

`Ship.php` 本轮未改。确认、补齐、已读接口原本就把 Service 结果原样 JSON 返回，不确定结构可透传。

未改数据库结构、菜单、配置。未新增绕过入口。

---

## 4. 补充确认何时允许变更、何时固化

允许写入新确认的条件，须在取得申请行锁后同时成立：

- 当前会话对应启用中的指定管理员 `admin_id=1`
- 申请未删除
- 状态仍为 10 / 30 / 50
- 轮次未变
- 快照 ID、schema 版本、payload 哈希与本次提交一致
- 本轮尚无抄送行，也无本轮厂家清单

允许的内容变化：

- 尚未生成任何抄送或清单时，可以更正。新审计写入 `previous_log_id` / `supersedes_log_id`，旧日志保留。
- 预览、生成、补齐、完整性核验都通过 `findValidSwitchConfirm()` / `findValidRecipientConfirm()` 取同一条：当前轮次、当前快照绑定下、按日志 ID 最新且字段完整的确认。
- 相同且仍适用于当前轮次的重复确认，幂等返回，不新增成功审计。

生成后固化：

- 已有任何抄送或部分/全部清单时，内容不同的确认拒绝，消息为“该轮抄送或厂家清单已生成，不能再改变补充确认依据”，不写成功审计。
- 生成判断使用锁内 `lockCcRows()` 与 `lockBillsForApply()` 结果。REPEATABLE-READ 下不用无锁 `count()` 作为锁后依据。
- 申请已取消、轮次变化、快照不符、账号停用时拒绝，不写成功审计。
- 对象确认只影响抄送依据，不改审批任务或历史审批人。
- 不覆盖旧日志，不改写旧快照，不删除既有抄送。

---

## 5. 已有部分清单的安全补齐规则

在原外层事务中：

1. 按申请、轮次、厂家锁定已有主表；锁定其明细。
2. 用已核验的轮次快照和锁内申请明细构建完整预期集合。
3. 先核对已有主表的业务身份和快照内容，包括汇总字段 `item_count`、`purchase_amount_total`、清单编号。主表汇总与完整预期不一致时拒绝，不以补齐名义改写历史合计。
4. 已有明细若与预期一致，保留原记录和原主键。
5. 只插入快照可完整确定、且当前确实缺失的明细。
6. 多余行、重复关联、字段冲突、未知状态、补齐路径上的已作废主表：拒绝，不覆盖。
7. 不删除重建已有清单，不改 `bill_no`、`generated_at`、正常明细主键。
8. 缺失全部插入后，重新锁定并核验完整集合。
9. 任一条明细插入或后续审计失败，整笔补齐回滚。
10. 唯一键 `uniq_apply_round_factory`、`uniq_bill_apply_item` 与事务共同防重；冲突后重新锁定核验，内容一致则保留已有行。
11. 已有完整结果走幂等返回，不重写清单，不重置抄送已读和首次 `read_time`。

多厂家时允许：部分厂家清单完整、部分缺明细、部分整张缺失。整张缺失仍按原规则插入新主表和全部明细。

---

## 6. 完整业务字段比较清单

### 6.1 业务身份

申请主表与轮次快照：申请 ID、申请编号、轮次、订单 ID。

清单主表：申请 ID、申请编号、轮次、订单 ID、厂家 ID、清单编号。

清单明细：所属申请、申请明细主键、订单产品行 ID、申请行号。

### 6.2 不可变审批快照内容

申请主表与快照：收货人、电话、地址、预计发货日期、发货方式、备注。

锁内申请明细与快照明细：厂家 ID、产品名称、规格、单位、数量、采购单价、采购金额、备注。

清单主表：厂家名称、收货人、电话、地址、预计发货日期、发货方式、备注、明细行数、采购金额合计。

清单明细：产品名称、规格、单位、数量、采购单价、采购金额、备注。

金额使用 `requireMoney()` 规范化后 `bccomp(..., 2)`。`100.0` 与 `100.00` 视为同一金额。空金额拒绝。

### 6.3 允许变化的运行状态和审计字段

不把下列变化当成快照损坏：合法作废状态 60、作废人/时间/原因、抄送已读与首次 `read_time`、`generated_by` / `generated_at`、`create_time` / `update_time`。

补齐路径要求主表仍为有效未下发 10。取消后的历史核验允许 10 或 60，未知状态拒绝。

### 6.4 文本规范化

- 产品名称、地址、收货人、电话、发货方式、备注：按原文比较，不做宽松忽略。
- 规格、单位、备注：仅在这三类既有可空字段上，NULL 与空字符串视为等价。
- 预计发货日期：比较到 `Y-m-d`。
- 申请明细相对快照被改空或改成其他值：拒绝。核验失败不改快照、哈希或已有清单。
- 失败消息返回字段类别，例如“已有厂家清单与预期不一致：收货地址”。无权查看者仍走原拒绝口径。

---

## 7. 事务、锁内权限及不确定结果处理

事务所有者：

- `backfillCcBill()` 自己开启补齐事务。PDO 已在事务中则拒绝，不提交调用方外层事务。
- `insertConfirmAudit()`、`markMyCcRead()` 同样检查 PDO `inTransaction()`，拒绝意外嵌套。
- 最终审批生成抄送和清单仍走原外层审批事务，`persistExpectedBillsInCurrentTx()` 不自行提交。

锁内身份：

- 补齐和确认在取得申请锁后再次调用指定管理员校验，要求当前会话管理员仍启用。
- 补齐在锁定申请后比较当前 `order_id` 与事务外预读并用于锁订单的 `order_id`。不一致则拒绝。

提交结果：

| 阶段 | 处理 |
|---|---|
| COMMIT 之前的业务/SQL/审计失败 | 回滚本事务，按普通失败返回，`result_uncertain=false` |
| 已尝试 COMMIT 后抛错 | 不认定“没写入”，不在当前连接上盲目复查，不自动重试，不补写审计 |
| 不确定返回 | `code=-200`，`data.result_uncertain=true`，`reason=result_uncertain`，提示刷新核验、勿重复操作 |
| 诊断日志失败 | 吞掉，不覆盖原业务结果 |

不确定文案：

- 补齐：`补齐结果待确认，请刷新后核验，勿重复操作`
- 确认：`补充确认结果待确认，请刷新后核验，勿重复操作`
- 已读：`已读结果待确认，请刷新后核验，勿重复操作`

前端：`apply_detail.html` 的确认/补齐、`cc_detail.html` 的已读，识别不确定后只提示并刷新。刷新走 GET，详情不自动已读，也不会自动补齐或再次确认。网络失败同样按结果未确认处理，不重发。

已读仍限定本人、本轮。重复已读保持首次 `read_time`。

COMMIT 成功后模拟抛错属于测试 Mock 注入，不是真实 MySQL 断线。

---

## 8. 补修前基线、补修后测试和未测项

环境：PHP 7.4.3。隔离实例 `127.0.0.1:33918`，库 `crm_ship_recycle_iso`，标记 `zz_isolated_test_marker=crm_ship_recycle_iso`，数据目录 `C:\Users\Administrator\AppData\Local\Temp\crm_m43_bound_iso_20261230\data\`，REPEATABLE-READ。`SHOW DATABASES` 无 `crmneimao`。数据目录不在 `phpstudy_pro` 下。未设置 `CRM_SHIP_ISO_PORT` 时，脚本跳过数据库用例，不连业务库。

并发用子进程和 `.held` / `.started` 文件同步。`waitFile` 只等待同步文件出现，不用固定 sleep 猜测业务完成。

### 8.1 补修前基线（本轮改代码前实测）

未设隔离端口：

| 脚本 | 结果 |
|---|---|
| `tests/shipping_apply_cc_bill_test.php` | PASS=54 FAIL=0 SKIP=1 |
| `tests/shipping_apply_cancel_test.php` | PASS=110 FAIL=0 SKIP=1 |
| `tests/shipping_apply_freeze_test.php` | PASS=71 FAIL=0 SKIP=1 |
| `tests/shipping_apply_recycle_test.php` | PASS=221 FAIL=0 SKIP=1 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS=98 FAIL=0 SKIP=1 |

隔离 33918：

| 脚本 | 结果 |
|---|---|
| `tests/shipping_apply_cc_bill_test.php` | PASS=139 FAIL=0 SKIP=0 |
| `tests/shipping_apply_cancel_test.php` | PASS=189 FAIL=0 SKIP=0 |
| `tests/shipping_apply_freeze_test.php` | PASS=183 FAIL=0 SKIP=0 |
| `tests/shipping_apply_recycle_test.php` | PASS=627 FAIL=0 SKIP=0 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS=305 FAIL=0 SKIP=0 |

补修前隔离专项通过，只说明当时已有用例未覆盖这四类边界。随后用独立复现脚本确认四类缺陷存在。

### 8.2 补修后本轮实测

未设隔离端口：

| 脚本 | 结果 |
|---|---|
| `tests/shipping_apply_cc_bill_test.php` | PASS=61 FAIL=0 SKIP=1（S22 L14 T25；跳过 DB） |
| `tests/shipping_apply_cancel_test.php` | PASS=110 FAIL=0 SKIP=1 |
| `tests/shipping_apply_freeze_test.php` | PASS=71 FAIL=0 SKIP=1 |
| `tests/shipping_apply_recycle_test.php` | PASS=221 FAIL=0 SKIP=1 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS=98 FAIL=0 SKIP=1 |

隔离 33918：

| 脚本 | 结果 | 证据类型 |
|---|---|---|
| `tests/shipping_apply_cc_bill_test.php` | PASS=196 FAIL=0 SKIP=0（S22 L14 T25 D135） | 静态、纯逻辑、模板编译、真实隔离库、并发、Mock |
| `tests/shipping_apply_cancel_test.php` | PASS=189 FAIL=0 SKIP=0 | 受控取消回归 |
| `tests/shipping_apply_freeze_test.php` | PASS=183 FAIL=0 SKIP=0 | 冻结回归 |
| `tests/shipping_apply_recycle_test.php` | PASS=627 FAIL=0 SKIP=0 | 申请回收回归 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS=305 FAIL=0 SKIP=0 | 订单回收与发货联动回归 |

审批、快照、补齐、取消作废相关用例包含在抄送清单专项隔离跑次中。

本轮四类边界在隔离库上通过的主要用例：

- 未生成前允许更正，并保留新旧关系；相同确认幂等
- 确认 A → 生成完成 → 改 B 拒绝，原结果完整；完成后重复确认 A 幂等且不新增审计
- 仅有部分抄送时也不能改依据
- 已有主表缺 1 条明细、主表尚无明细、多厂家混合缺失均可补齐；保留原明细主键、编号、生成时间
- 明细冲突、多余行、错误关联拒绝；第二条补插失败整体回滚；两路补齐并发不重复插入
- 地址、品名、规格、单位、备注、`order_item_id`、订单/厂家/发货要求不一致拒绝
- 金额等价格式通过定点比较；合法作废后历史核验通过；v1/v2 快照哈希保持
- 提交前异常、审计失败按未提交失败；COMMIT 成功后 Mock 抛错返回不确定
- 外层事务保护；等锁期间取消、换轮次、停用账号后确认拒绝；补齐等锁停用、订单关联变化拒绝
- 确认与最终审批并发后，生成依据与最终确认一致
- 已读不确定不承诺未保存；再次已读保持首次时间

`php -l`：本轮修改的 Service、`Ship.php`、专项测试均无语法错误。模板由专项测试做真实 ThinkPHP 渲染、编译缓存和生成 PHP 语法检查。`git diff --check` 无输出。

### 8.3 未测项

- 真实 MySQL 断线或操作系统杀连接。COMMIT 不确定只用 Mock 注入，用例名称已标明。
- 浏览器登录后的人工点击验收。本轮未登录业务站点，避免把 Session 或业务库写操作带进 `crmneimao`。
- 未连接线上数据库或 Redis。
- 未开发清单下发、厂家登录、接单、实发或外部通知，这些路径本轮无测试。

---

## 9. 本地人工验收步骤

在隔离或明确可写的本地环境操作。不要对生产库做写验收。

1. 用指定管理员打开一张历史开关为 NULL、状态仍为 10 或 30 的申请。先保存补充确认 A，再在生成前改成 B。刷新后应只按最新确认展示依据，旧确认日志仍在。
2. 完成最终审批。确认抄送和厂家清单已生成、清单为未下发。再尝试把确认改成另一组开关或对象，应拒绝，已生成结果保持不变。
3. 对已生成申请重复提交与当前依据相同的确认，应提示此前已保存，不新增确认日志。
4. 制造“清单主表在、缺 1 条明细”的隔离样本后执行受控补齐。应补回缺失行，原明细主键、清单编号、生成时间保持不变。
5. 对已有明细内容冲突或多余行的样本补齐，应明确失败，不覆盖原行。
6. 只改清单收货地址或明细产品名称后做完整性查看或补齐，应失败并指出字段类别。
7. 确认、补齐、已读若返回“结果待确认”，页面应提示刷新核验，且刷新后不会自动再提交。
8. 用抄送收件人打开详情，GET 不应自动已读；手动已读后重复操作，首次已读时间保持。
9. 回归受控取消、冻结、申请回收：有清单的已通过申请仍可按原规则取消并作废清单；冻结和订单回收期间不能补齐。

---

## 10. 本轮独立差异与累计未提交差异

相对补修开始前备份（`%TEMP%\crm_m43_bound_iso_20261230\pre_patch_src\`）的本轮独立差异：

| 文件 | 独立差异 |
|---|---|
| `application/admin/service/ShippingCcService.php` | +238 / -39 |
| `application/admin/service/ShippingFactoryBillService.php` | +351 / -48 |
| `application/admin/service/ShippingApplyService.php` | +104 / -18 |
| `application/admin/view/ship/apply_detail.html` | +30 / -1 |
| `application/admin/view/ship/cc_detail.html` | +20 / -2 |
| `tests/shipping_apply_cc_bill_test.php` | +399 / -1 |
| `Ship.php`、`ShippingApplyRoundSnapshotService.php` | 本轮未改 |

相对 HEAD 的累计未提交差异仍包含上一轮 M4-3 及更早未提交内容。`git diff --stat` 对已跟踪文件：

```
 application/admin/controller/Ship.php              | 245 +++++++
 .../service/ShippingApplyRoundSnapshotService.php  | 185 +++++-
 application/admin/service/ShippingApplyService.php | 735 ++++++++++++++++++++-
 application/admin/view/ship/all_ship.html          |   4 +
 application/admin/view/ship/apply_detail.html      | 153 +++++
 application/admin/view/ship/my_ship.html           |   3 +
 tests/shipping_apply_cancel_test.php               |  29 +-
 tests/shipping_apply_freeze_test.php               |   3 +
 tests/shipping_apply_recycle_test.php              |   3 +
 tests/shipping_order_recycle_linkage_test.php      |   4 +
 豫工CRM_发货管理V2_开发执行与验收说明书.md         | 290 +++++---
 11 files changed, 1526 insertions(+), 128 deletions(-)
```

未跟踪且本轮保留：M4-3 Service/模板/专项测试、第一第二阶段报告、取消同步说明，以及本补修报告。

主说明书和旧报告保持补修开始时的内容。本轮新增的只有本报告。

---

## 11. 数据保护、`git diff --check` 和 `git status`

写测试和复现只在校验通过的隔离库执行。连接前核对端口 33918、库名 `crm_ship_recycle_iso`、隔离标记、数据目录。拒绝与业务库同端口。未对 `crmneimao` 做写测试，也未使用业务库事务回滚式写测试。未改 Redis 键、业务 Session 或异步任务。未改表结构、菜单、配置。

补修后 `git diff --check` 无空白错误输出。

交付时 `git status --short`：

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
?? 豫工CRM_M4-3抄送与厂家清单_四类边界问题补修实施报告.md
?? 豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第二阶段实施报告.md
```

HEAD 仍为 `faaa71bfb1b18652da50dac0b429e9b090b98427`。

---

## 12. 未改结构、未提交、等待验收

本轮未修改数据库结构、业务库数据、Redis、菜单、配置、主说明书或历史报告。未执行 `git add`、`commit`、`push`、部署或生产服务操作。

请按第 9 节做本地验收。验收完成前保持当前未提交工作区。
