# 豫工CRM 发货管理V2｜M4-2C-6-4 管理员受控取消 第二阶段实施报告

- 实施日期：2026-12-29
- 性质：按第一阶段推荐方案及用户已确认的 Q1～Q9、补充要求，完成代码修改、隔离测试和本报告。未执行 `git add`、commit、push、部署或生产服务操作。
- 结论摘要：已落地首期「内部审批完成、尚未进入厂家履约的受控取消」。指定启用的 `admin_id=1` 可在统一详情将未软删除、`status=50` 的申请改为 `status=60`，`is_deleted` 保持 0。取消释放该申请动态占量，保留审批历史和原订单数据。本阶段**没有**实现厂家清单、接单、实发核验或清单作废，也**不得**把本阶段写成厂家履约全流程已验收。

下文简称：

- `Ship` = `application/admin/controller/Ship.php`
- `Svc` = `application/admin/service/ShippingApplyService.php`

---

## 1. 实际基线及保留的原有改动

| 项目 | 实际值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 根目录 | 同上 |
| 项目身份 | 豫工内贸 CRM，业务代码位于 `application/` |
| 分支 | `master` |
| 完整 HEAD | `0ce0d6d9f8aae74691facb6d47fa91d10f2eaadb` |
| 最近提交 | `0ce0d6d` 全部发货申请页面默认显示全部正式申请 |
| 提示词基线核对 | 与最近已知基线一致，以实际工作区为准 |

开工时及本轮结束时均保留、未回退、未覆盖的原有未提交改动：

- 修改：`豫工CRM_发货管理V2_开发执行与验收说明书.md`
- 根目录多份历史报告显示为删除，对应文件已出现在 `docs/` 未跟踪目录中
- 未跟踪：`docs/` 下既有说明书同步说明、冻结／回收／订单联动报告
- 未跟踪：`豫工CRM_发货管理V2_M4-2C-6-4管理员受控取消_第一阶段只读分析报告.md`
- 未跟踪：`docs/豫工CRM_发货管理V2_冻结解冻与默认筛选成果同步说明.md`

本轮未改主说明书、历史报告、数据库结构、菜单、权限数据、字符集配置或订单回收服务。未连接线上数据库或 Redis。写测试只连接本机隔离 MySQL `127.0.0.1:33918`、库名 `crm_ship_recycle_iso`，并校验隔离标记；拒绝业务库端口 `3306` 和 `phpstudy_pro` 数据目录。

---

## 2. 已确认规则的落实位置

| 规则 | 落实 |
|---|---|
| 首期仅未软删除、`status=50` | `Svc::CANCEL_APPLY_STATUSES`；事务锁内再次判定 |
| 成功转为 `status=60`，`is_deleted` 保持 0 | `updateCancelApplyRow()` 只改状态、冻结字段、`freeze_seq`、`update_time` |
| 仅当前启用的 `admin_id=1` | Controller `cancelApply()` 与 Service `resolveCancelApplyAdmin()` 双重校验；口径复用 `isDesignatedFailedApplyAdmin()`，不因用户名、`group_id=1`、菜单或订单白名单 `[1,393]` 放行 |
| 冻结中的 50 可直接取消 | 锁内不把 `is_frozen=1` 当作失败条件 |
| 关联订单已回收仍可取消 | `classifyCancelOrderEligibility()` 允许 `is_deleted=1`，但仍要求 `check_status=2` |
| 订单不存在、审核不合格或状态无法确认则拒绝 | 订单缺失、`check_status!=2`、标志无法解析一律拒绝 |
| 原因、二次确认、审计 | `normalizeCancelReason()`；详情弹窗二次确认；`crm_shipping_approval_log.action=cancel_apply` |
| 原因去空白后 1～200 字 | 与冻结原因同一安全规范：去 HTML 标签和控制字符，保留换行与引号 |
| 取消为终态 | 不提供撤销或恢复；解冻、冻结、编辑、再提、申请恢复均拒绝 60 |
| 不改订单金额、数量、审核结果、软删除 | 取消事务只锁订单用于并发边界，不写订单表 |
| 不改轮次、任务、快照、`approved_time`、明细数量价格 | 更新语句不包含这些字段；隔离测试核对前后快照 |
| `current_stage` 保持结束态；异常不静默修复 | 锁内要求 `current_stage=0`，否则拒绝且不改库 |
| 不新增字段，不执行 DDL | 复用现有状态 60、冻结字段和审批日志表 |

---

## 3. 实际修改／新增文件

修改：

- `application/admin/controller/Ship.php`
- `application/admin/service/ShippingApplyService.php`
- `application/admin/view/ship/apply_detail.html`

新增：

- `tests/shipping_apply_cancel_test.php`
- `豫工CRM_发货管理V2_M4-2C-6-4管理员受控取消_第二阶段实施报告.md`

未改：`all_ship.html`、`my_ship.html`、`pending_ship.html`。取消后冻结标记被清空，列表继续用既有「已取消」筛选和冻结列展示；默认 `status=all`、重置和操作列宽度保持原样。无额外生产文件。

---

## 4. 首期履约范围、人工确认和结构闸门

### 4.1 范围表述

当前厂家清单、接单、实发模块尚未建设。本阶段资格只能写成：

> 内部审批完成、尚未进入厂家履约的受控取消。

不能把「本系统没有接单或实发记录」写成「现实中没有履约」。人工确认是管理员声明，不是系统核验出的履约事实。

### 4.2 人工确认

1. 详情弹窗和二次确认均展示：「请确认该申请尚未通过电话、微信或其他线下方式进入厂家履约。取消将释放数量占用，原申请不能继续办理。」
2. 人工确认复选框默认不选中。
3. 客户端提交专用参数 `offline_unfulfilled_confirmed`。服务端只接受整数 `1` 或字符串 `"1"`；缺失、`false`、非法类型或值一律拒绝。
4. 审计记录范围码 `phase1_internal_approved_pre_fulfillment`、人工确认值和操作人。

### 4.3 结构闸门

集中方法：`Svc::probeCancelFulfillmentStructure()`。

规划表清单（精确表名，不做模糊匹配）：

- `crm_shipping_factory_bill`
- `crm_shipping_factory_bill_item`
- `crm_shipping_delivery`
- `crm_shipping_delivery_item`
- `crm_shipping_attachment`
- `crm_supplier_admin`

规划模块文件：

- `ShippingFactoryBillService.php` / `ShippingFactoryBill.php`
- `ShippingDeliveryService.php` / `ShippingDelivery.php`
- `ShippingFactoryAcceptService.php` / `ShippingFactoryAccept.php`

处理规则：

- 探测查询失败、权限不足、未知结果：拒绝取消。
- 任一规划表或模块文件已存在，且 `CANCEL_FULFILLMENT_FULL_CHECK_CONNECTED` 仍为 `false`：拒绝取消。
- 即使该常量被误改，本轮也没有实现完整清单／接单／实发核对，仍拒绝，不写假成功。
- 无 HTTP 参数可绕过探测。
- 本轮隔离库实测：当前规划表和模块文件均不存在，首期范围可放行；临时创建 `crm_shipping_factory_bill` 后取消被拒绝，删除该表后恢复首期探测。

`crm_shipping_cc` 属于抄送预留表，不纳入本轮履约闸门清单。

---

## 5. 状态、占量、冻结信息、版本及审计

### 5.1 状态

唯一合法迁移：未删除且 `status=50` → `status=60`。其他状态、已删除、重复取消一律拒绝，不写成功审计。

### 5.2 占量

占量仍按状态动态汇总，`occupiedStatuses=[10,30,50]`，`status=60` 不占量。50 转 60 后该申请数量自然退出汇总。未扣减订单数量，未新增累计字段，未改其他申请或明细，未调整既有软删除过滤口径。

隔离验证：

- 一张申请两行产品，取消后占量减少该申请合计数量。
- 同一订单另一张 50 申请占量不变。
- 取消后新申请仍走原提交资格和数量校验，并可使用已释放数量。

### 5.3 冻结与版本

取消成功时：

- `is_frozen=0`
- `frozen_by=NULL`
- `frozen_at=NULL`
- `freeze_reason=''`
- `freeze_seq` 递增 1

即使原本未冻结，也递增 `freeze_seq`，使旧管理页面失效。版本解析沿用冻结规则：拒绝负数、非十进制、溢出；达到 `2147483647` 时拒绝继续递增，不归零。

清除当前冻结信息不是解冻，不另写 `unfreeze_apply`。取消前的冻结标记、冻结人、时间、原因和版本写入取消审计。取消后 `hasAbnormalFreezeMark()` 对正常 60 返回 false，列表不显示「冻结异常」。

版本保护组合：锁内 `status=50` + `is_deleted=0` + `expected_freeze_seq`；更新条件再次限定 `id`、`status=50`、`is_deleted=0`、当前版本，影响行数必须为 1。不新增独立取消版本字段。

### 5.4 审计

复用 `crm_shipping_approval_log`：

- `action=cancel_apply`
- `task_id=NULL`
- `before_status=50`
- `after_status=60`
- `opinion` 保存申请编号、操作人、原因、前后状态、轮次、阶段、取消前冻结信息、前后版本、订单 ID 与关联状态、首期范围码、人工确认、占量释放方式、明细行数和释放数量合计

不把全部产品行数量数组写入 `VARCHAR(1000)`。按最终 JSON **字符数**检查上限 1000，并保留 UTF-8 与编码失败检查；另加 utf8mb4 单字符最多 4 字节的保守上限。超长或编码失败明确失败并回滚，不截断。

隔离实测：取消原因 200 汉字 + 取消前冻结原因 200 汉字可完整保存。200 个引号 + 200 个反斜杠在转义后超过 1000 字符，整单回滚。

普通详情展示「管理员已受控取消」及可读原因，不输出原始 JSON。已取消详情展示取消人、时间、原因；审计缺失或损坏时显示无法完整确认，不编造历史。删除／恢复日志原隐藏规则保持不变。取消记录不改写原审批历史。

---

## 6. 事务、并发、失败回滚和终态保护

### 6.1 锁序

1. 事务外完成身份、CSRF、申请 ID、原因、人工确认、版本格式预检。
2. 预读 `order_id`，只用于确定加锁目标。
3. 若当前连接已在其他事务中，拒绝开启取消事务。
4. 锁订单。
5. 按 ID 升序锁该订单全部产品行。
6. 锁申请。
7. 按 ID 升序锁申请明细。
8. 锁内重核管理员启用、申请仍属已锁订单、未删除且仍为 50、阶段为 0、版本匹配且可递增、订单资格、明细关系、履约结构闸门和人工确认。
9. 状态／冻结字段更新与取消审计同一事务。
10. 失败全部回滚。
11. `COMMIT` 抛错时返回结果待确认，不误报成功，不自动重试，不在同连接盲目复查。
12. 诊断日志失败不覆盖业务结果。

冻结／解冻仍只锁申请；取消先锁订单再锁申请，不引入反向锁。

### 6.2 终态保护

已取消后隐藏审批、冻结、解冻、取消入口。后端继续拒绝：

- 冻结、解冻
- 失败编辑、保存、再次提交
- 申请回收恢复
- 重复取消

订单恢复后申请保持 60，占量不恢复。指定管理员不因此获得代编辑、代审批、代提交或代再次提交权限。`allShip` 继续拒绝未知 `op`，不转发取消。

### 6.3 页面

统一详情：

- 仅有资格的指定管理员看到「受控取消」。
- `readonly=1` 不直接关闭取消；订单回收引起的只读与取消分别判定。隔离测试中，已回收订单的 `readonly=1` 详情仍签发取消 CSRF。
- 回收详情强制 `can_cancel=0`，不签发取消 CSRF。
- 弹窗包含原因、默认未选中的线下履约人工确认、取消后果；已冻结时说明取消将结束申请，而非临时解除冻结；随后二次确认。
- 成功后刷新详情，并尝试刷新待审、我的申请、全部申请列表。
- 网络失败、解析失败或结果不确定时提示刷新核对，不自动重发。
- 前端隐藏不能代替后端校验。脱敏、原查看权限保持。

---

## 7. 测试结果、基线失败及未测项

隔离实例：`127.0.0.1:33918`，库 `crm_ship_recycle_iso`，标记 `crm_ship_recycle_iso`，`REPEATABLE-READ`。样本只写隔离库。Session、缓存、日志、模板缓存使用脚本自建临时目录。

### 7.1 新增专项 `tests/shipping_apply_cancel_test.php`

| 条件 | 结果 |
|---|---|
| 未设置 `CRM_SHIP_ISO_PORT` | PASS 77，FAIL 0，SKIP 1（隔离库集成与并发未执行）。分类：S 15、L 36、M 13、T 13 |
| 设置隔离端口 | PASS 153，FAIL 0，SKIP 0。分类：S 15、L 36、M 13、T 13、D 65、C 11 |

覆盖包括：

- 正常 50 取消为 60，`is_deleted=0`
- 其他状态、已删除、无权、停用、未登录拒绝
- 人工确认缺失或非法、CSRF、GET、方法伪装
- 冻结中 50 直接取消；200+200 汉字审计完整
- 订单已回收可取消；订单缺失或审核不合格拒绝
- 取消为终态，旧编辑、再提、解冻、恢复不能复活
- 占量只释放一次，同订单其他申请不受影响
- 多产品行不把明细数组写入审计
- 结构探测失败、履约表出现但未接入时拒绝
- 转义超长、审计失败回滚
- Mock 与隔离库 COMMIT 不确定处理
- 原订单、任务、快照、明细不变
- 模板真实编译及生成 PHP 语法
- 已取消筛选可用，取消后无冻结异常

并发使用进程同步：持锁进程在提交前写 `.held` 文件，另一方等待该文件后再发起，不靠固定 sleep 猜测先后。已覆盖：

- 重复取消
- 冻结先成功后，旧版本取消失败
- 取消先成功后冻结失败
- 取消先成功后解冻失败
- 取消与另一申请提交
- 取消与再次提交
- 取消与订单回收

### 7.2 既有回归

隔离端口下：

| 脚本 | 本轮结果 | 对照 |
|---|---|---|
| `tests/shipping_apply_freeze_test.php` | PASS 183，FAIL 0，SKIP 0 | 与补修后报告 183/0 一致 |
| `tests/shipping_apply_recycle_test.php` | PASS 627，FAIL 0，SKIP 0 | 与既有隔离全量 627/0 一致 |
| `tests/shipping_order_recycle_linkage_test.php` | PASS 305，FAIL 0，SKIP 0 | 与既有 305/0 一致 |

未运行 `tests/order_recycle_phase2_test.php`：该脚本会写业务库，本轮禁止业务库写测试。

直接相关历史审批 Mock 目录 `runtime/m4_2b_2b_2a_tests/` 当前工作区未找到，本轮未重跑，记为未测，不冒用旧数字作为本轮通过。

### 7.3 语法与空白检查

- `php -l`：`Ship.php`、`ShippingApplyService.php`、`tests/shipping_apply_cancel_test.php` 通过
- `apply_detail`、`all_ship`、`my_ship`、`pending_ship` 经真实 ThinkPHP 引擎编译，生成 PHP 语法通过
- `git diff --check` 通过

### 7.4 未测项

- 真实浏览器登录后的按钮、弹窗、二次确认、刷新和旧页面操作。本机浏览器访问 `http://guoneizuixinone.hnyugong.com/admin/login` 时连接被重置。未使用账号登录，也未在业务库做取消写入。
- 真实 MySQL `COMMIT` 失败注入。当前 COMMIT 不确定由 Mock 以及「提交成功后模拟抛错」覆盖，不是数据库端故障注入。
- 线上库结构复核。
- 厂家清单、接单、实发的真实记录核验与清单作废。这些模块本轮不存在。
- 未来接单／实发与取消的并发。须待对应模块实现后执行。

模板编译、隔离自动化和真实浏览器不能互相替代。

---

## 8. 本地浏览器人工验收清单

请使用本地站点，并用可重建测试申请。不要对重要业务单做取消。本清单待用户本地验收，本轮未执行。

1. 用启用的 `admin`（`admin_id=1`）登录，打开一条未删除、`status=50` 的申请详情，确认可见「受控取消」。
2. 打开弹窗，确认人工确认框默认未勾选；不填原因或未勾选时应被拒绝。
3. 确认提示包含：「请确认该申请尚未通过电话、微信或其他线下方式进入厂家履约。取消将释放数量占用，原申请不能继续办理。」
4. 填写原因、勾选确认并完成二次确认后，状态变为已取消；详情展示取消人、时间和原因。
5. 已取消后审批、冻结、解冻、取消入口消失；解冻或旧办理链接不能复活。
6. 对已冻结的 50 直接取消。取消后详情和列表不出现「冻结异常」，解冻失败。
7. 关联订单已回收的 50，以 `readonly=1` 打开详情，指定管理员仍可取消。订单恢复后申请仍为已取消。
8. 取消后，我的申请／全部申请可用「已取消」筛到该单；全部申请重置仍回到全部正式申请。
9. 申请人仍可只读查看历史，不能再办理。
10. 其他账号、账号 393、停用 admin 直接请求取消接口应被拒绝。
11. 网络失败或结果待确认时，页面不自动重发。
12. 回归冻结／解冻、订单回收联动、申请回收。

---

## 9. 当前未实现的厂家核验及未来接入要求

本轮未实现、也未假装完成：

- 厂家清单生成、下发、作废
- 厂家接单／拒单核验
- 实际发货记录核验
- 取消与接单、实发的共同锁定

未来厂家模块上线前，必须接入该申请下**全部**清单、接单、实发资格核验及并发保护。不能仅凭当前结构探测承诺兼容任何未来模块。履约表或模块一旦出现而完整检查尚未替换，必须继续阻断取消，不得回退到「当作未接单」。

已接单或已实发后的处理仍待另行制定，不自动取消。

---

## 10. 发布和回退限制

存在取消记录后，旧代码若缺少对 `status=60` 的终态保护，不得直接恢复写业务。至少需要保证：

- 已取消申请不能被解冻、编辑、提交、再提、审批、申请恢复重新办理
- 占量查询继续排除 60
- 详情和列表能识别已取消，且取消后无冻结残留时不误报冻结异常

回退到本阶段之前的代码前，须先评估已产生的 60 记录。本轮未提交、未推送、未部署。

---

## 11. 业务库与 Redis 保护情况

- 未对业务库 `crmneimao` 执行取消、冻结或其他写测试，也未做「开启事务后回滚」式业务库写测试。
- 隔离测试连接前校验库名、端口、标记，并确认实例内不存在业务库名。
- 专项测试使用临时 Session 和文件缓存，不访问 Redis，不修改原有 Redis 业务键、Session 或异步任务。
- 未改 `config/database.php` 字符集。业务连接仍为既有 `utf8` 事实；隔离测试连接使用 `utf8mb4`。

---

## 12. git diff 摘要、git diff --check 及 git status

### 12.1 本轮代码 diff 摘要

```text
 application/admin/controller/Ship.php              | 201 +++++
 application/admin/service/ShippingApplyService.php | 977 ++++++++++++++++++++-
 application/admin/view/ship/apply_detail.html      | 190 ++++
 3 files changed, 1366 insertions(+), 2 deletions(-)
```

另有未跟踪文件：

- `tests/shipping_apply_cancel_test.php`
- 本报告

### 12.2 git diff --check

通过，无输出。

### 12.3 撰写本报告前 git status --short

```text
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/apply_detail.html
 D 内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md
 D 豫工CRM_发货申请回收_第一阶段只读分析报告.md
 D 豫工CRM_发货申请回收_第二阶段实施报告.md
 D 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第一阶段只读分析报告.md
 D 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第二阶段实施报告.md
 D 豫工CRM_发货管理V2_实际开发进度与计划书差异_第一阶段只读核查报告.md
 M 豫工CRM_发货管理V2_开发执行与验收说明书.md
 D 豫工CRM_发货管理V2_计划书进度同步更新说明.md
 D 豫工CRM_发货管理V2_订单联动与申请回收成果同步说明.md
 D 豫工CRM_管理员手动冻结与解冻_两处边界问题补修实施报告.md
 D 豫工CRM_订单回收与现有发货流程联动专项_第一阶段只读分析报告.md
 D 豫工CRM_订单回收与现有发货流程联动专项_第二阶段实施报告.md
?? docs/内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md
?? docs/豫工CRM_发货申请回收_第一阶段只读分析报告.md
?? docs/豫工CRM_发货申请回收_第二阶段实施报告.md
?? docs/豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第一阶段只读分析报告.md
?? docs/豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第二阶段实施报告.md
?? docs/豫工CRM_发货管理V2_冻结解冻与默认筛选成果同步说明.md
?? docs/豫工CRM_发货管理V2_实际开发进度与计划书差异_第一阶段只读核查报告.md
?? docs/豫工CRM_发货管理V2_计划书进度同步更新说明.md
?? docs/豫工CRM_发货管理V2_订单联动与申请回收成果同步说明.md
?? docs/豫工CRM_管理员手动冻结与解冻_两处边界问题补修实施报告.md
?? docs/豫工CRM_订单回收与现有发货流程联动专项_第一阶段只读分析报告.md
?? docs/豫工CRM_订单回收与现有发货流程联动专项_第二阶段实施报告.md
?? tests/shipping_apply_cancel_test.php
?? 豫工CRM_发货管理V2_M4-2C-6-4管理员受控取消_第一阶段只读分析报告.md
```

本报告写入后将新增未跟踪文件 `豫工CRM_发货管理V2_M4-2C-6-4管理员受控取消_第二阶段实施报告.md`。未执行 `git add`、commit、push。

本阶段完成后停止，等待用户本地验收。
