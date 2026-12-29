# 豫工CRM 订单回收与现有发货流程联动专项——第一阶段只读分析报告

- 分析日期：2026-12-28
- 阶段性质：只读分析。本报告中的方案均为待评审建议，尚未实施。
- 证据口径：当前源码静态追踪 + 本地数据库只读查询。未运行页面、写接口或测试脚本。

---

## 1. 工作区、基线与环境

### 1.1 工作区与 Git

| 项目 | 核验结果 |
|---|---|
| 实际工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 当前分支 | `master`，跟踪 `github3/master` |
| 完整 HEAD | `30e230ee119f4cd5f3aeb17c9a28465ea7479208` |
| 最近提交 | 2026-12-26 14:56:47 +0800，`内贸CRM：供应链产品排行新增单数，支持单数排序并同步Excel导出` |
| 代码与配置改动 | 无。已有未提交改动全部为文档 |

### 1.2 分析前 git status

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
```

### 1.3 分析后 git status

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

唯一新增项为本报告。

### 1.4 豫工内贸版确认与本地连接目标

| 项目 | 证据 |
|---|---|
| 豫工内贸版 | `application/admin/controller/Common.php:13-18` 的 `ORG` 含 `豫工`；`OrderRecycleService.php:11` 注明内贸 CRM；最近提交说明以“内贸CRM”开头；库名为 `crmneimao` |
| 数据库 | `config/database.php`：MySQL `127.0.0.1:3306`，库 `crmneimao`，表前缀为空 |
| 实际连接 | `DATABASE()=crmneimao`，`@@hostname=HK2202`，MySQL `5.7.26`，`REPEATABLE-READ`，`innodb_lock_wait_timeout=120` |
| 缓存 | `config/cache.php:31-45`：Redis `127.0.0.1:26739`，select 1，前缀 `crm_in_` |
| Session | `config/session.php:21-31`：Redis `127.0.0.1:26739`，select 1 |
| 队列 | `config/queue.php:6-9`：Redis `127.0.0.1:26739`，select 1 |
| 提交开关 | `config/shipping_submit.php`：`enabled=true`（本地事实） |
| 订单回收授权 | `config/order_recycle.php`：`super_admin_id=1`，`approved_delete_whitelist_ids=[1, 393]` |

数据库核验使用独立 PDO 连接，只执行 `SELECT`、`SHOW`、`EXPLAIN`，没有启动 ThinkPHP 应用。Redis 仅核对配置，未建立连接。未连接线上数据库或生产 Redis。

### 1.5 需求依据读取情况

| 文档 | 位置 | 行数 | Git blob |
|---|---|---|---|
| 豫工CRM_发货管理V2_开发执行与验收说明书.md | 项目根目录 | 3485 | `95549c19b301f349226eef59c79be894777b211c` |
| 内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md | 项目根目录 | 581 | `91b74e2fb5b7555df0bdd1c757f2f0638323c446` |
| 豫工CRM_发货管理V2_实际开发进度与计划书差异_第一阶段只读核查报告.md | 项目根目录 | 512 | `4adfde03a6da03d159b1c68727cd403adb89287a` |
| 豫工CRM_发货管理V2_计划书进度同步更新说明.md | 项目根目录 | 219 | `3fa743c7b3309f09ff9e603b6208455c0bb70174` |

以上四份文档已分段完整读取。说明书为 V1.6，最近一次归档为 2026-12-28。三份旧报告形成于 2026-12-26，基线同为当前 HEAD，本轮仅作为线索并回到源码复核。

说明书当前执行指令（第 13 章，3472 行起）和 0.0 节仍写“下一阶段开展 M4-2C-6-3”。本轮按用户最新确认的顺序，先执行订单回收联动专项。该差异留待专项完成后统一更新计划书。

---

## 2. 已确认规则与阶段范围

### 2.1 规则对应表

| 规则 | 内容 | 本专项 | 后续阶段 |
|---|---|---|---|
| BR-25（说明书 270 行） | 回收后草稿、审核失败申请只读；禁止编辑、保存、提交、再次提交 | 实施 | — |
| BR-26（279 行） | 进行中审批暂停，保留状态、轮次、记录、占量；恢复后重新校验 | 实施 | — |
| BR-27（290 行） | 已审批通过且未履约的申请由指定 admin 受控取消 | 不实施 | M4-2C-6-4 |
| BR-28（302 行） | 回收后暂停厂家履约推进 | 仅登记接入要求 | M4-3 / M5 |
| BR-29（312 行） | 恢复不自动执行业务动作；已取消申请不恢复 | 保持并验收 | 6-4、M4-3、M5 继续约束 |
| BR-01 与 3.4 | 新建资格 `check_status=2 AND is_deleted=0`，保留归属与脱敏 | 保持 | — |
| BR-11、BR-12 | 草稿不占量；占量状态 10/30/50 | 保持 | 取消释放属 6-4 |
| 管理员手动冻结／解冻 | 独立能力 | 不实施 | M4-2C-6-3 |
| D-15 | 已接单或已实发后的回收处理 | 不决定 | 后续另行制定 |

### 2.2 本轮范围

目标为最小修改落实：回收订单关联草稿和审核失败申请的只读查看；待审申请的后端审批阻断；暂停期间数据与占量保留；恢复后人工操作前重新校验；历史详情、正常流程和脱敏保持有效。

不调整订单软删除授权及允许删除的业务范围。

### 2.3 当前进度

M3 代码已实现、整体待测试。M4 开发中，最后完成节点为 M4-2C-6-2。M4-2C-6-3、6-4、M4-3、发货导出、M5～M8 未开发。M4-2D 待执行。

### 2.4 说明书 9.1 待评审问题的处理

| 编号 | 问题 | 本报告处理 |
|---|---|---|
| T-01 | 是否新增数据库字段或表 | 本专项建议不新增，见第 10 节 |
| T-02 | 回收暂停与管理员冻结是否共用字段 | 建议分离。回收暂停由订单状态推导，6-3 另行设计 |
| T-03 | 恢复订单是否影响管理员冻结 | 建议互不影响，留 6-3 评审 |
| T-04 | 取消、接单、实发的并发锁 | 留 6-4 / M5 / M6，仅登记锁序建议 |
| T-05 | 已接单或已实发的回收处理 | 不决定 |
| T-06 | 通知、抄送、厂家清单表结构 | 留 M4-3 |
| T-07 | 只读入口、暂停与取消接口 | 本报告给出只读与暂停方案；取消留 6-4 |
| T-08 | 回收期间软删除与受控取消是否可执行 | 软删除列入待确认；受控取消留 6-4 |

---

## 3. 当前调用链与源码证据

下文简称：

- `Ship` = `application/admin/controller/Ship.php`
- `Svc` = `application/admin/service/ShippingApplyService.php`
- `Recycle` = `application/admin/service/OrderRecycleService.php`
- `Order` = `application/admin/controller/Order.php`
- `Privacy` = `application/admin/service/PhonePrivacyService.php`
- 视图目录 = `application/admin/view/ship/`

### 3.1 路由、菜单与模型

- `route/route.php` 没有发货专用路由，使用 ThinkPHP 默认 `admin/Ship/<action>`。
- `Common::initialize`（`Common.php:35-83`）校验登录；`aid!=1` 时按 `auth_rule.href` 检查节点权限。未登记节点的动作只受登录和业务层校验约束。
- 菜单：372 发货管理，373 `Ship/createShip`，374 `Ship/myShip`，375 `Ship/pendingShip`，376 `Ship/failedShip`，377 `Ship/draftShip`，378 `Ship/allShip`，379 `Ship/exportShip`，380 `Ship/configShip`，386 `Order/recycleindex`。
- `applyDetail`、`decideApply`、`submitApply`、`editRejectedShip`、`saveRejectedApply`、`resubmitRejectedApply`、`deleteRejectedApply`、`failedShipBadgeCount` 未登记为节点。
- `application/admin/model/ShippingApply.php`、`ShippingApplyItem.php` 仅为表映射。`Svc` 引入了这两个类，但实际查询全部使用 `Db::name()`。
- 身份口径：`isShippingApplySuperAdmin`（`Svc:65`）为 `admin_id==1` 或 `group_id==1` 或用户名 admin；`isDesignatedFailedApplyAdmin` / `isDesignatedAllApplyAdmin`（`Svc:104`、`155`）仅 `admin_id=1` 且 `is_open=1`。

### 3.2 新建发货申请、选单、订单与产品读取

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 新建页 | 菜单 373 → `Ship::createShip` GET（112）→ `create_ship.html` | 登录 + 节点 | 渲染新建表单，签发提交 CSRF（145-153） |
| 选单 | `create_ship.html:1148/1174` → POST `createShip` `op=search_orders`（121）→ `Svc::searchOrdersForApply`（190） | `o.check_status=2`、`o.is_deleted=0`（204-205）；非超管限 `pr_user_id` 或 `at_user_id`（207-211） | 返回订单摘要，客户名经 `maskCustomerNameForShipping`（234） |
| 订单详情 | `create_ship.html:1102` → POST `op=get_order_detail`（123）→ `Svc::getOrderDetailForApply`（256）→ `assertOrderAccessible`（1412）→ `validateOrderForApply`（1429） | 实时读取订单；要求未回收、已审核通过、归属或超管 | 读取 `crm_order_item`（269），无明细即失败（275）；`calcAppliedQtyMap`（283）算剩余量；输出经 `Ship::maskShippingOutput`（125） |
| 厂家选项 | `create_ship.html:1061` → POST `op=list_factories`（128）→ `Svc::listFactories`（1033） | 登录；不涉及订单 | 只读 `crm_product_category` |

`validateOrderForApply`（`Svc:1429-1447`）依次检查：`is_deleted` 存在且为 0；`check_status=2`；超管放行，否则须为 `pr_user_id` 或 `at_user_id`。

### 3.3 草稿箱、草稿详情、继续编辑与回填

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 草稿列表 | `draft_ship.html:136` → POST `Ship::draftShip` `op=list`（189）→ `Svc::listDrafts`（1080） | 申请 `status=0` 且申请 `is_deleted=0`；非超管仅本人（1105-1112）。不读取订单状态 | 返回申请已保存字段，`maskShippingApplyList`（1168） |
| 草稿详情 | 无独立入口。列表只有“继续编辑”“提交审核”“指定替代经理”“删除草稿”（`draft_ship.html:85-92`） | — | 回收后没有可查看草稿内容的页面 |
| 继续编辑 | `draft_ship.html:320` → GET `createShip?id=`（135-142）→ `Svc::getDraftForEdit`（371） | 草稿有效；申请人或超管（385-395）；随后调用 `getOrderDetailForApply`（397） | 订单不可用时返回 null。页面仍渲染 `create_ship.html`，前端提示“草稿不存在或无权编辑”（`create_ship.html:3332-3333`），并停留在空白新建表单 |
| 提交审核引导 | `draft_ship.html:326-330` | 同上 | 只跳转到编辑页 |
| 回填 | `getDraftForEdit` 429-631 → `applyDraftData`（`create_ship.html:3155`） | 依赖实时订单与实时产品行 | 有效行优先用实时订单产品；旧草稿空价格显示建议值（462-486）；`items` 为整单订单源产品（621） |

### 3.4 保存草稿、新建直接提交、草稿提交

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 保存草稿 | `create_ship.html:1370` → POST `createShip` `op=save_draft`（126）→ `Svc::saveDraft`（640） | 事务内锁订单（686）后 `validateOrderForApply`（694）；已有草稿须申请人或超管且 `order_id` 一致（703-722） | 占量校验（764、815-831）；写申请主表并重建明细（915-974） |
| 新建直接提交 | `create_ship.html:419` → POST `Ship::submitApply`（1174）→ `Svc::submitApply`（5346）→ `executeSubmitApplyInTransaction`（5753） | 开关、POST、CSRF；申请人启用（5512）；锁订单（5764）并校验（5765）；`validateSubmitPayloadForCommit` 再校验（3664） | 新建申请为 10、轮次 1，写明细、任务、日志、轮次快照（6159） |
| 草稿提交 | 同一 `submitApply`，带 `apply_id` | 事务外预读核对订单（5374-5384）；锁内仅原申请人，超管不得代提（5786-5805） | 复用原 ID 与编号，条件更新（5984-5990） |

已成功提交的同 token 重放由 `resolveIdempotentSubmitResult`（5687）在锁订单前返回历史成功（5403-5414），不产生新写入。

### 3.5 我的发货申请、审核失败列表与统一详情

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 我的发货申请 | `my_ship.html:140` → `Ship::myShip`（213）→ `Svc::listMyApplies`（6692） | 本人、申请未删、状态 10/30/50/60（6774-6776）；不读订单状态 | 只读列表，脱敏（6862），仅“查看详情” |
| 审核失败列表 | `failed_ship.html:190` → `Ship::failedShip`（316）→ `Svc::listFailedApplies`（6882） | 状态 20/40、申请未删；普通账号仅本人，指定 admin 看全部（6967-6970）；不读订单状态 | `can_edit_rejected` 只看本轮快照存在且为本人（7035）；`can_delete` 仅指定 admin（7037）；脱敏（7060） |
| 全部发货申请 | `all_ship.html:148` → `Ship::allShip`（242）→ `Svc::listAllApplies`（7085） | 指定 admin；正式状态且申请未删（7261-7262）；不读订单状态 | 只读列表，脱敏（7364） |
| 失败角标 | `public/static/admin/js/failed_ship_badge.js` → `Ship::failedShipBadgeCount`（466）→ `Svc::countFailedAppliesForBadge`（7396） | 同失败列表口径（7407-7410） | 只读计数 |
| 统一详情 | 各列表 → GET `Ship::applyDetail`（922）→ `Svc::getApplyDetailForView`（11997） | 申请未删（12025）；状态须在 `HISTORICAL_SUBMIT_SUCCESS_STATUSES`（12029），草稿被排除；`resolveApplyViewAccess`（12667） | 读取申请主表、明细、本轮任务、日志；`maskShippingOutput`（952）；仅 `can_approve` 时签发审批 CSRF（968-984） |

统一详情查看权限（`Svc:12667-12761`）：

- 申请人：可看，采购价全开。
- 产品经理：状态 10 且持有本轮有效任务，仅看自己负责行的采购价。
- 产品总监：状态 30 且持有本轮有效任务，采购价全开。
- 指定 admin：可只读查看全部有效正式申请。
- 其他账号拒绝。

统一详情展示的是 `crm_shipping_apply` 与 `crm_shipping_apply_item` 当前保存的数据，不读取 `crm_shipping_apply_round_snapshot`，也不读取 `crm_order_item`。审核失败态页面提示“此处展示当前工作数据”（`apply_detail.html:144-146`、`275-278`）。

### 3.6 审核失败申请编辑、保存、再次提交

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 编辑页 | `failed_ship.html:264` → GET `Ship::editRejectedShip`（545）→ `Svc::getRejectedApplyForEdit`（8044） | 严格本人（10911）；本轮快照完整（10944）；再调 `getOrderDetailForApply`（8067） | 订单回收时返回“该订单已移入订单回收或已删除，不能创建或提交发货申请。”并由 `$this->error` 输出（`Ship:564-570`）。成功则复用 `create_ship.html` 的 `rejected_edit` 模式 |
| 保存修改 | POST `Ship::saveRejectedApply`（789）→ `Svc::saveRejectedApply`（8115） | CSRF；事务外预读 `order_id`（8194）；锁订单（8211）并校验（8218）；锁申请后核对本人、状态、订单一致（8227-8243）；快照与 work_hash 门禁 | 保持原状态和轮次，更新工作数据并写 `edit_rejected` 日志 |
| 再次提交 | POST `Ship::resubmitRejectedApply`（618）→ `Svc::resubmitRejectedApply`（8493）→ `executeResubmitRejectedApplyInTransaction`（8706） | 开关、CSRF、申请人启用；事务外预读订单（8559）；锁订单（8717）并校验（8718）；本人、失败态、轮次（9143） | 轮次 +1，状态回到 10，重建明细，生成新轮任务和新轮快照（8928-9127） |

### 3.7 待我审核、审批详情、通过与驳回

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 待审列表 | `pending_ship.html:128` → `Ship::pendingShip`（895）→ `Svc::listPendingApplies`（11792） | 本人有效任务、当前轮次、10 对经理 / 30 对总监、申请未删（11853-11865）；不读订单状态 | 只读列表，仅“查看详情”，脱敏（11963） |
| 审批详情 | `Ship::applyDetail` → `getApplyDetailForView` → `resolveViewerApprovalActionContext`（12197） | 账号启用且唯一有效任务；不读订单状态 | 订单回收后仍返回 `can_approve=true` 并签发审批 CSRF |
| 通过／驳回 | `apply_detail.html:527-578` → POST `Ship::decideApply`（1002）→ `Svc::decideApply`（12890）→ `executeDecideApplyInTransaction`（13000） | POST、CSRF、审批人启用（14153）；锁申请（13010）与本轮任务（13023）；校验任务归属、轮次、状态与类型（13043-13103）。全程不读 `crm_client_order` | `planApprovalDecisionMutations`（13131）规划，`applyApprovalDecisionMutations`（13410）更新任务、申请状态并写日志 |

`Svc::approveApply`（12867）与 `rejectApply`（12878）只是 `decideApply` 的包装，没有独立 HTTP 入口。审批不修改明细和轮次快照。

### 3.8 异常产品经理替代授权

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 查看授权 | `draft_ship.html:502` → POST `draftShip` `op=list_pm_substitutes`（192）→ `Svc::listDraftPmSubstituteTargets`（2178） | 超管；有效草稿；不检查订单回收 | 读取 `crm_order_item` 的经理与名称（2243），返回授权状态和 `can_authorize` |
| 候选人 | `op=list_substitute_candidates`（194）→ `Svc::listPmSubstituteCandidates`（2314） | 超管；不涉及订单 | 只读候选人 |
| 指定／修改 | `op=authorize_pm_substitute`（196）→ `Svc::authorizePmSubstitute`（2387）→ `lockPmSubstituteDraftContext`（2748） | 超管；锁订单（2762），`is_deleted!=0` 拒绝（2769） | 写替代授权与审计 |
| 撤销 | `op=revoke_pm_substitute`（198）→ `Svc::revokePmSubstitute`（2599）→ 同一锁上下文（2629） | 同上 | 撤销授权并审计 |

### 3.9 发货草稿软删除与审核失败申请受控软删除

| 入口 | 调用链 | 权限与订单状态 | 行为 |
|---|---|---|---|
| 草稿软删除 | `draft_ship.html:271` → POST `draftShip` `op=delete_draft`（190）→ `Svc::deleteDraft`（1185） | 申请人或超管；只锁申请（1208）；不读订单 | 申请 `is_deleted=1`，写 `delete_draft` 日志，明细保留 |
| 失败申请软删除 | `failed_ship.html:348` → POST `Ship::deleteRejectedApply`（365）→ `Svc::softDeleteRejectedApply`（7449） | 指定 admin、CSRF、原因必填；只锁申请（7487、7956）；不读订单 | 申请 `is_deleted=1`，写 `delete_rejected` 日志，状态、轮次、明细、任务、快照保留 |

### 3.10 原订单软删除、恢复与永久删除

| 入口 | 调用链 | 权限 | 行为 |
|---|---|---|---|
| 订单删除 | `order/index.html:793` 等订单列表 → POST `Order::del`（3842）→ `Recycle::deleteOrder`（514） | CSRF + 白名单 `[1, 393]` 且账号启用 | 审核通过订单锁订单行（537）后置 `is_deleted=1`（578-586），写 `crm_operation_log`。不检查、不修改发货数据。审核失败订单物理删除前做关联阻断（631） |
| 回收列表 | 菜单 386 → `Order::recycleindex`（3868）→ `Recycle::searchRecycleList`（774） | 白名单 | 只读 |
| 回收详情 | `Order::recycleDetails`（3560）→ `Recycle::getRecycleOrderForReadonlyDetail`（963） | 白名单 | 只读 |
| 恢复 | `order/recycleindex.html:241` → POST `Order::restore`（3899）→ `Recycle::restoreOrder`（1022） | CSRF + 白名单 | 锁订单（1040），清空删除字段（1066-1074），写审计。不触发任何发货动作 |
| 永久删除 | `order/recycleindex.html:299` → POST `Order::forceDelete`（3925）→ `Recycle::forceDeleteOrder`（1122） | 仅 admin(1)、CSRF、完整订单号确认 | 锁订单与明细后 `checkPhysicalDeleteBlockers`（433），存在任何发货关联即拒绝 |
| 订单草稿删除 | `Order::deleteDraft`（6142）→ `Recycle::deleteDraft`（684）；定时 `public/cron/clear_order_drafts.php` → `cleanExpiredDraftsBatch`（1256） | 本人草稿 / 定时任务 | 同样经过关联阻断 |

### 3.11 其他入口排查

| 入口 | 结论 |
|---|---|
| `Ship::configShip`（78）→ `ShippingConfigService::saveConfig` | 只改发货配置，不推进具体申请 |
| `Ship/exportShip` | 菜单存在，Controller 无此方法 |
| `ShippingApplyRoundBackfillService` | `WRITE_CAPABILITY_ENABLED=false`（33 行），无 HTTP 入口 |
| `ShippingApplyRoundSnapshotService` | 只在提交、再提事务内写快照 |
| 其他模块 | 全项目检索 `crm_shipping_` 与 `ShippingApplyService`，生产代码仅上述文件引用 |
| `Client::submitApply` 与备份副本 | 非发货运行入口 |

### 3.12 脱敏

- `Ship::maskShippingOutput`（2030-2068）从 `order_id`、`order.id` 或 `apply.order_id` 定位订单，经 `Privacy::loadOrderOwnerRow`（1197）读取负责人。该查询不过滤 `is_deleted`，回收订单仍按原负责人判断；订单缺失时回退 `pr_user_id=0`。
- `Privacy::canViewFullOrderPhoneForIdentity`（239-256）：特权账号 `[1, 395]` 或订单 `pr_user_id` 本人可见完整信息。
- `Privacy::maskShippingHeader`（967-998）处理电话字段和客户名称；`maskCustomerName`（315）隐藏第 4～7 位数字。
- `Privacy::maskShippingApplyList`（1006-1050）批量脱敏列表客户名。
- `Svc::resolveProtectedReceiverPhone`（14659）在保存时保护收货电话。

### 3.13 绕过检查

| 场景 | 当前结果 |
|---|---|
| 直接调用 `get_order_detail`、`save_draft`、`submitApply`、`saveRejectedApply`、`resubmitRejectedApply` | 后端按订单当前状态拒绝 |
| 保存或提交时把回收订单草稿的 `order_id` 换成其他正常订单 | 订单一致性校验拒绝（`Svc:720`、`5381`、`5803`、`8203`、`8238`）；再提忽略客户端 `order_id`（8514） |
| 直接访问 `createShip?id=` 或 `editRejectedShip?id=` | 不返回编辑数据 |
| 旧编辑页在回收后保存或提交 | 锁内校验拒绝 |
| 旧审批页或伪造请求调用 `decideApply` | 持有有效任务和 CSRF 的审批人仍可成功通过或驳回 |
| 非审批人伪造 `apply_id` / `task_id` | 任务归属校验拒绝 |

---

## 4. 各入口当前行为与目标行为对照

| 入口 | 订单回收后当前行为 | 目标行为 | 处理 |
|---|---|---|---|
| 选单、订单详情 | 排除或拒绝 | 保持 | 不改 |
| 草稿列表 | 正常列出，显示编辑和提交按钮 | 标记已回收，提供只读查看，隐藏编辑和提交 | 修改 |
| 草稿内容查看 | 无入口 | 原草稿查看主体可只读查看已保存数据 | 新增分支 |
| `createShip?id=` | 提示草稿不存在或无权编辑，停留空白新建页 | 有权查看者转入只读详情 | 修改 |
| 保存草稿 | 锁内拒绝 | 保持 | 不改 |
| 直接提交、草稿提交 | 锁内拒绝 | 保持 | 不改 |
| 审核失败列表 | 可看详情，仍显示“编辑” | 保留详情，关闭编辑并说明原因 | 修改 |
| `editRejectedShip` | 报错拒绝 | 本人转入只读详情 | 修改 |
| 失败申请保存、再提 | 锁内拒绝 | 保持 | 不改 |
| 统一详情 | 可看，无回收提示，待审仍可审 | 显示回收与只读／暂停原因，关闭审批按钮 | 修改 |
| 待审列表 | 正常列出，无提示 | 保留条目并标记暂停 | 修改 |
| 审批通过／驳回 | 可执行 | 后端锁内拒绝，数据不变 | 修改 |
| 我的申请、全部申请、角标 | 正常显示 | 保持 | 不改 |
| 草稿软删除 | 可执行 | 待确认 | 见 14.2 |
| 失败申请软删除 | 可执行 | 待确认 | 见 14.2 |
| 替代授权写入 | 锁内拒绝 | 待确认，建议保持拒绝 | 见 14.2 |
| 替代授权查看 | 可打开且显示操作按钮 | 随上项确认后对齐 | 见 14.2 |
| 订单软删除、恢复、永久删除 | 不触碰发货数据 | 保持 | 不改 |
| 占量计算 | 不受订单回收影响 | 保持 | 不改 |

---

## 5. 已经正确、无需修改的部分

1. 新建选单与订单详情的资格、归属和脱敏。
2. `saveDraft`、`submitApply`、`saveRejectedApply`、`resubmitRejectedApply` 在订单行锁内的资格校验。
3. `getDraftForEdit`、`getRejectedApplyForEdit` 作为编辑读取入口继续拒绝回收订单。
4. 统一详情对正式申请（含审核失败）的历史查看，以及其查看权限和采购价控制。
5. 审批人权限沿用任务归属，不要求审批人是订单负责人或协同人。
6. 占量状态集合与占量查询不关联订单回收状态。
7. 订单软删除和恢复只改订单删除字段并写审计，不自动推进发货流程。
8. 永久删除对任何发货关联的阻断。
9. 列表与详情的手机号、客户名称脱敏。
10. 已取消申请（60）不进入编辑、再提、审批路径。

---

## 6. 确认缺口、风险、影响及优先级

| 编号 | 缺口 | 证据 | 影响 | 优先级 |
|---|---|---|---|---|
| G-01 | 审批写入口不检查关联订单状态 | `Svc:13000-13122` | 回收期间可通过或驳回，改变状态、任务和占量 | P0 |
| G-02 | 草稿没有只读查看路径 | `Svc:397-400`、`12029`；`draft_ship.html:85-92` | 回收后无法查看草稿内容 | P1 |
| G-03 | 草稿列表仍提供编辑和提交入口 | `draft_ship.html:86-87` | 用户点击后失败，无法区分查看与编辑 | P1 |
| G-04 | 审核失败列表仍显示“编辑” | `Svc:7035`；`failed_ship.html:171-175` | 点击后报错；若只关闭开关，会误显示快照缺失原因 | P1 |
| G-05 | 统一详情无回收提示，仍开放审批按钮 | `Svc:12140`、`12175` | 审批人看不到暂停原因 | P1 |
| G-06 | 直接打开编辑链接时提示不准确 | `Ship:135-142`、`563-570`；`create_ship.html:3332` | 旧链接或旧列表进入后体验混乱 | P2 |
| G-07 | 待审列表无暂停标识 | `Svc:11939-11961` | 审批人需进入详情才知道暂停 | P2 |

---

## 7. 推荐最小方案与取舍

### 7.1 只读查看方案比较

| 方案 | 做法 | 优点 | 缺点 | 结论 |
|---|---|---|---|---|
| A. 复用统一详情 | 在 `getApplyDetailForView` 增加草稿只读分支，沿用 `Ship/applyDetail` 与 `apply_detail.html` | 不新增路由；复用脱敏、转义、明细展示；失败申请已覆盖 | 需隔离草稿权限并隐藏审批字段 | 推荐 |
| B. 独立只读接口与页面 | 新增 Controller 动作、Service 方法和模板 | 与正式详情完全隔离 | 新增文件和路由，重复脱敏与展示逻辑 | 不推荐 |
| C. 编辑页只读模式 | 让 `create_ship.html` 进入只读态 | 外观接近编辑页 | 编辑页约 3300 行，含保存、提交和本地意图恢复；容易混入实时订单数据和建议价 | 不推荐 |
| D. 放宽 `getOrderDetailForApply` | 去掉资格校验 | 改动表面最少 | 放开新建订单详情读取，泄露实时订单和整单产品 | 禁止 |

### 7.2 审批暂停方案比较

| 方案 | 做法 | 结论 |
|---|---|---|
| A. 按关联订单当前状态推导 | 审批事务内先锁订单，写入前校验 | 推荐 |
| B. 新增暂停字段并在回收、恢复时同步 | 改 `OrderRecycleService` 和表结构 | 不推荐。需要 DDL、历史补存，并引入双写不一致风险 |
| C. 仅隐藏前端按钮或事务外检查 | 不加锁 | 禁止。可被直接请求或并发绕过 |

---

## 8. 详细方案

### 8.1 关联订单状态判定

在 `Svc` 内新增内部辅助方法，按主键批量读取 `crm_client_order` 的 `id, check_status, is_deleted`，归类为：

| 状态 | 条件 | 页面文案建议 |
|---|---|---|
| `normal` | 存在，`is_deleted=0`，`check_status=2` | 不提示 |
| `recycled` | `is_deleted=1` | 关联订单已移入订单回收 |
| `missing` | 订单不存在或 `order_id` 无效 | 关联订单不存在 |
| `ineligible` | `is_deleted` 异常或 `check_status!=2` | 关联订单当前不是审核通过状态 |
| `unknown` | 查询异常 | 暂时无法确认关联订单状态 |

只输出状态码和固定文案。不输出 `delete_reason`、`deleted_by`、订单联系方式或实时产品数据。`delete_reason` 目前只在订单回收白名单页面展示。

### 8.2 只读详情

**审核失败申请**：继续使用现有统一详情。鉴权通过后读取订单状态，附加只读原因。不改变 `resolveApplyViewAccess`。

**草稿**：在 `getApplyDetailForView` 的状态判断处增加独立草稿分支。

- 条件：申请 `status=0` 且申请 `is_deleted=0`。
- 权限：申请人本人或 `isShippingApplySuperAdmin`，与 `listDrafts`、`getDraftForEdit` 的主体一致。不走 `resolveApplyViewAccess`，否则非 1 号超管会被拒绝。
- 采购价：草稿编辑页已向这两类主体展示采购价，分支内按全开处理。
- 数据：只取申请主表和 `crm_shipping_apply_item` 已保存字段。
- 固定 `can_approve=false`、`approval_task_id=0`。
- 审批进度返回空；历史操作沿用 `formatApprovalLogsForView`，内部替代授权审计继续被过滤。
- 草稿的 `approval_threshold`、`approval_route` 是数据库默认值（10000.00、1），页面应隐藏这两项及正式提交时间、审批轮次，改显示创建时间和最近修改时间。
- 开放时机：建议该分支对上述主体始终可用，列表只在订单不可办理时显示入口。若订单已恢复后用户打开旧的只读链接，页面继续只读并提示“关联订单已恢复，可返回草稿箱继续编辑”。这样不增加新的查看主体。

**详情页表现**（`apply_detail.html`）：

- 顶部增加提示条，说明订单已回收及当前只读或暂停原因。
- 草稿、审核失败：说明不能编辑、保存、提交或再次提交。
- 待审：说明审批已暂停，订单恢复后由原审批人继续办理。
- 审批通过：仅提示订单已回收，不承诺后续履约处理。
- 已取消：仅提示订单已回收。

**审批按钮**：`getApplyDetailForView` 在计算 `resolveViewerApprovalActionContext` 后，若订单状态不是 `normal`，将 `can_approve` 置为 false 并清空任务 ID。`Ship::applyDetail` 因此不会签发审批 CSRF。

**草稿列表**：`listDrafts` 批量附加订单状态和 `can_edit_draft`。`draft_ship.html` 在不可编辑时显示“查看详情”，隐藏“继续编辑”和“提交审核”，并补充固定列样式（27-37 行）。

**审核失败列表**：`listFailedApplies` 在订单不可办理时把 `can_edit_rejected` 置 0，并返回不可编辑原因。`failed_ship.html` 按原因显示提示，保留原有快照缺失提示。

**旧编辑链接**：`Ship::createShip` 在 `getDraftForEdit` 返回 null 时，调用 Service 判断当前用户是否有权查看该草稿且订单不可办理，满足则跳转 `Ship/applyDetail`。`Ship::editRejectedShip` 失败时同样处理，仅限原申请人。其他失败保持原行为。

### 8.3 缺失数据处理

| 情况 | 处理 |
|---|---|
| 关联订单不存在 | 展示申请已保存数据，提示订单不存在；禁止编辑和审批；脱敏按 `pr_user_id=0` 回退 |
| 发货明细为空 | 显示“暂无产品明细”，不从订单补齐 |
| 原订单产品行已失效 | 继续展示明细上保存的 `product_name`、`spec_model`，不自动匹配新行 |
| 旧草稿缺少本次产品名、规格 | 沿用统一详情回退到同一明细行保存的原产品名、规格 |
| 旧草稿价格为空 | 显示“-”，不使用建议价，不写成 0 |
| 轮次快照缺失或损坏 | 仍可只读查看；编辑和再提门禁保持原样；不补存 |
| 订单状态查询失败 | 详情内容照常展示，关闭审批和编辑入口并提示无法确认 |

### 8.4 审批阻断

在 `executeDecideApplyInTransaction` 中，于任务归属、幂等重放、任务集合完整性、申请状态与审批类型校验全部通过之后、`planApprovalDecisionMutations` 之前，校验已锁定的订单：

1. 锁定申请的 `order_id` 必须等于预读并已加锁的订单 ID。
2. 订单存在。
3. `is_deleted` 存在且为 0。
4. `check_status=2`。

任一不满足即抛出业务异常，事务回滚。通过与驳回共用该检查。不调用 `validateOrderForApply`，避免把订单归属要求加到审批人身上。

检查放在权限校验之后，无权账号只会得到原有的无权提示，不会得知订单是否回收。

已完成任务的受限幂等重放（`Svc:13069-13083`）保持在该检查之前。它只返回历史结果，不写数据。

### 8.5 恢复后校验

恢复动作本身不改。恢复后的下一次人工操作由各入口现有或新增的锁内校验完成：

| 操作 | 校验内容 |
|---|---|
| 草稿编辑、保存 | 订单存在、未回收、审核通过、归属；草稿有效；申请人或超管 |
| 草稿提交 | 上述订单条件；申请人启用且为本人；数量、厂家、经理等原有校验 |
| 失败申请编辑、保存、再提 | 订单条件；本人；失败态；轮次；快照；work_hash |
| 审批 | 订单存在、`check_status=2`、`is_deleted=0`；审批人启用；当前有效任务；当前轮次；申请状态与审批类型匹配 |

审批人身份仍只来自 `crm_shipping_approval_task.approver_id`。申请人不会因订单恢复获得审批权限。

### 8.6 占量与历史保护

| 核查项 | 结论 |
|---|---|
| 占量状态 | `Svc:13` 为 `[10, 30, 50]` |
| 展示与草稿保存 | `calcAppliedQtyMap`（1456），用于 283、764、11455 |
| 正式提交与再提 | `calcAppliedQtyMapForSubmit`（4293），用于 5841、8821 |
| 回收是否排除占量 | 否。两处查询都不关联 `crm_client_order`。本地申请 10 关联回收订单 239，仍计入占量 |
| 恢复是否重复占量 | 否。占量按明细实时汇总，恢复不写发货表 |
| 回收是否删除历史 | 否。`deleteOrder` 软删除分支只更新订单和操作日志 |
| 两个 `is_deleted` | 分别位于 `crm_client_order` 与 `crm_shipping_apply`。新增代码须使用独立变量名，如 `order_recycle_state` |
| 草稿不占量 | 保持 |
| 过滤差异 | `calcAppliedQtyMap` 未过滤申请 `is_deleted`。现有软删除只作用于 0、20、40，均不占量，不影响本专项，列为观察项 |

本专项不修改占量查询。

---

## 9. 事务与并发协调

### 9.1 当前锁顺序

| 路径 | 锁顺序 |
|---|---|
| 订单软删除 `Recycle:534-602` | 订单 → 更新订单 → 写操作日志 |
| 订单恢复 `Recycle:1037-1091` | 订单 → 更新订单 → 写操作日志 |
| 订单永久删除 `Recycle:1142-1211` | 订单 → 订单明细 → 非锁定关联计数 → 删除 |
| 保存草稿 `Svc:684-988` | 订单 → 订单明细 → 草稿申请 →（新建时）当日最大 `apply_no` 申请行 → 写明细 |
| 正式提交 `Svc:5400-5428`、`5753` | `submit_token` 锁定读 → 订单 → 订单明细 → 草稿申请 → 草稿明细 → 替代授权 → 占量锁定读 →（新建时）`apply_no` 申请行 |
| 失败申请保存 `Svc:8208-8253` | 订单 → 订单明细 → 申请 → 申请明细 |
| 再次提交 `Svc:8596-8620`、`8706` | `submit_token` 锁定读 → 订单 → 订单明细 → 申请 → 申请明细 → 替代授权 → 占量锁定读 |
| 审批 `Svc:12941-13024` | 申请 → 本轮任务 → 非锁定读取明细 |
| 替代授权 `Svc:2748-2828` | 事务内非锁定预读申请 → 订单 → 订单明细 → 申请 → 申请明细 → 授权行 |
| 草稿软删除、失败软删除 | 仅申请 |

### 9.2 推荐的审批加锁方式

1. 在 `decideApply` 开启事务前，按 `apply_id` 非锁定预读 `order_id`。预读必须放在事务外，否则会提前建立 REPEATABLE READ 快照，影响后续 `loadApplyItemsForApprovalManagerSet`（14267）的非锁定读取。
2. 事务内第一步按该 `order_id` 对 `crm_client_order` 执行 `FOR UPDATE`，只保存结果，此时不因订单状态抛错。
3. 随后执行原有的申请锁和任务锁。
4. 在 8.4 所述位置核对 `order_id` 一致并校验订单状态。
5. 订单锁持有到提交或回滚，因此锁内校验结果在提交时仍然有效。

新的锁顺序为：订单 → 申请 → 本轮任务。审批不需要锁订单明细。

若预读时申请不存在或 `order_id` 无效，不加订单锁，继续走原有流程；到达订单校验点时一律拒绝。

不直接复用 `lockOrderForShippingSubmit`，因为它在订单不存在时立即抛错，会先于权限校验暴露信息。新增可被测试替身覆盖的受保护方法。

### 9.3 竞争场景

| 场景 | 当前 | 方案实施后 |
|---|---|---|
| 审批与订单回收同时发生 | 两者无共同锁，回收提交后审批仍可能写入 | 在订单行上串行。审批先拿到锁则审批完成后回收；回收先拿到锁则审批被拒绝 |
| 订单恢复与审批同时发生 | 无共同锁 | 串行。恢复先提交则审批按恢复后状态继续；审批先拿到锁则被拒绝，用户需重新操作 |
| 旧页面在回收后提交审批 | 可成功 | 锁内校验拒绝 |
| 多审批人同时操作 | 申请行锁串行 | 订单行锁与申请行锁串行，原有状态判断不变 |
| 新增订单锁的死锁风险 | — | 见下 |

### 9.4 死锁风险

若在锁申请之后再锁订单，会与“订单 → 申请”的既有顺序相反：

- `calcAppliedQtyMapForSubmit` 对明细和申请做 `FOR UPDATE`。本地 `EXPLAIN` 显示优化器从 `crm_shipping_apply` 全表扫描开始，因此即使是其他订单的提交，也可能等待当前被审批锁住的申请行。
- `generateApplyNo`（1494）会锁住当日最大编号的申请行，该行可能属于另一张订单。

先锁订单可以消除上述反向等待。

仍需登记的既有现象：

- 提交和再提在锁订单前先对 `uniq_submit_token` 做锁定读。未命中时形成间隙锁。审批不写 `submit_token`，不引入新的冲突。
- 若再提请求把当前失败申请自己的旧 `submit_token` 作为 `resubmit_token`，`resolveIdempotentResubmitResult` 返回 null（9764-9768），事务会在持有申请锁时再去锁订单。这是既有的异常输入路径。新增审批订单锁后，该路径与审批之间理论上可能互相等待，由 InnoDB 检测死锁并回滚一方，再提侧有瞬时错误重试。列为观察项，本专项不重构再提事务。

审批事务目前没有死锁重试，锁冲突会返回通用失败。本专项不新增重试。

以上均为静态判断，未做真实并发验证。

---

## 10. 数据库变更

本专项不需要数据库变更。

理由：

1. 暂停条件就是关联订单当前是否被回收，`crm_client_order.is_deleted` 已能表达。
2. 恢复后自动解除暂停，符合“恢复只恢复继续办理资格”。
3. 不需要回填历史数据，也不会出现暂停字段与订单状态不一致。
4. 按主键读取订单状态，`EXPLAIN` 为 `const` 或 `range`。
5. 与 6-3 管理员手动冻结保持独立，6-3 可另行设计自己的结构。

## 11. DDL 草案

无。本专项不提供、不执行 DDL。

---

## 12. 第二阶段预计修改文件

| 序号 | 文件 | 类型 | 目的 |
|---|---|---|---|
| 1 | `application/admin/service/ShippingApplyService.php` | 修改 | 订单状态判定；草稿只读分支；详情回收提示与审批按钮关闭；草稿、失败、待审列表附加状态；审批事务加订单锁并校验；旧链接跳转判断 |
| 2 | `application/admin/controller/Ship.php` | 修改 | `createShip`、`editRejectedShip` 失败时按 Service 结果跳转只读详情 |
| 3 | `application/admin/view/ship/apply_detail.html` | 修改 | 回收提示条；草稿模式隐藏审批字段 |
| 4 | `application/admin/view/ship/draft_ship.html` | 修改 | 回收标记、查看详情入口、隐藏编辑和提交 |
| 5 | `application/admin/view/ship/failed_ship.html` | 修改 | 回收标记与不可编辑原因 |
| 6 | `application/admin/view/ship/pending_ship.html` | 修改 | 暂停标识 |
| 7 | `tests/shipping_order_recycle_linkage_test.php`（建议名） | 新增 | 本专项自动化验收 |

生产文件 6 个，测试文件 1 个。`OrderRecycleService.php`、`Order.php`、`PhonePrivacyService.php`、`create_ship.html`、配置和模型不需要修改。

`runtime/m4_2b_2b_2a_tests/m42b2b2a_approval_mock_test.php` 等历史 Mock 覆盖了审批加锁方法。新增数据库访问应封装为可覆盖的受保护方法。历史 Mock 位于被忽略的 `runtime/`，不纳入正式改动。

---

## 13. 验收矩阵

自动化测试应在隔离测试库或经用户明确授权的本地环境执行。当前本地缺少多项样本，见 15.2。

| 编号 | 场景 | 预期 | 方式 |
|---|---|---|---|
| R-01 | 回收后草稿列表 | 显示已回收和“查看详情”，无编辑、提交按钮 | 自动化 + 浏览器 |
| R-02 | 回收后草稿只读详情 | 展示已保存数据，无审批字段和审批按钮，有只读原因 | 自动化 + 浏览器 |
| R-03 | 回收后审核失败申请（20、40） | 可看详情，不可编辑，原因正确 | 自动化 + 浏览器 |
| R-04 | 回收后调用 `save_draft`、`submitApply`、`saveRejectedApply`、`resubmitRejectedApply` | 全部拒绝，数据不变 | 自动化 |
| R-05 | 待经理审批（10）通过、驳回 | 后端拒绝 | 自动化 + 浏览器 |
| R-06 | 待总监审批（30）通过、驳回 | 后端拒绝 | 自动化 + 浏览器 |
| R-07 | 多经理中已有一人通过后回收 | 其余经理被拒绝，已通过任务保留 | 自动化 |
| R-08 | 暂停前后数据比对 | 状态、阶段、轮次、任务、日志、明细、快照哈希、占量均不变 | 自动化 |
| R-09 | 恢复后原申请人继续编辑、保存、提交、再提 | 合法操作成功 | 自动化 + 浏览器 |
| R-10 | 恢复后原审批人通过或驳回 | 非订单负责人的经理、总监可正常审批 | 自动化 + 浏览器 |
| R-11 | 恢复后非法操作 | 他人申请、旧轮次任务、已处理任务、停用账号、失去订单归属的申请人仍被拒绝 | 自动化 |
| R-12 | 订单恢复动作 | 发货各表不变，无新增日志、任务、通知 | 自动化 |
| R-13 | 已取消申请（60）随订单恢复 | 保持 60，不占量 | 自动化 |
| R-14 | 旧编辑页、旧审批页在回收后提交 | 后端拒绝 | 自动化 + 浏览器 |
| R-15 | 直接访问旧编辑链接 | 有权者进入只读详情，无权者保持原拒绝 | 自动化 + 浏览器 |
| R-16 | 伪造 `apply_id`、`task_id`、`order_id`、身份字段 | 拒绝，且不泄露回收状态 | 自动化 |
| R-17 | 正常未回收订单全流程 | 新建、草稿、提交、审批、驳回、编辑、再提无回归 | 自动化 + 浏览器 |
| R-18 | 草稿只读权限 | 申请人、超管可看；其他账号拒绝；已软删草稿拒绝 | 自动化 |
| R-19 | 正式详情权限 | 申请人、当前审批人、指定 admin 规则不变；采购价控制不变 | 自动化 |
| R-20 | 脱敏 | 非特权且非负责人看到脱敏电话和客户名数字；负责人与特权账号规则不变 | 自动化 + 浏览器 |
| R-21 | 历史详情 | 回收订单关联的 50 状态申请仍可查看 | 自动化 + 浏览器 |
| R-22 | 缺失订单、空明细、失效产品行、旧草稿空价格、缺快照 | 按 8.3 展示，不伪造数据，写入仍拒绝 | 自动化 |
| R-23 | 并发回收与审批 | 结果符合串行顺序，无回收后写入 | 双连接自动化 |
| R-24 | 并发恢复与审批 | 结果符合串行顺序 | 双连接自动化 |
| R-25 | 审批与同订单或其他订单提交并发 | 无新增死锁，占量正确 | 双连接自动化 |
| R-26 | 已完成审批的幂等重放 | 返回历史结果，不写数据 | 自动化 |
| R-27 | 待审列表暂停标识 | 条目保留并标记暂停 | 浏览器 |
| R-28 | 既有回归 | `tests/order_recycle_phase2_test.php` 中发货资格断言保持通过 | 自动化 |

对应说明书 M4-10、M4-11、M4-12、M4-13、M4-14、M4-21。

---

## 14. 阻断项、待确认事项与观察项

### 14.1 真正阻断项

没有技术或数据库层面的阻断项。进入第二阶段前需要用户审核本报告并确认 14.2。

### 14.2 待确认事项

| 编号 | 动作 | 当前行为 | 业务影响 | 建议 |
|---|---|---|---|---|
| C-01 | 回收期间草稿软删除 | 申请人或超管可执行 | 允许：可清理无用草稿，草稿不占量，明细和日志保留，但恢复订单后该草稿不能再用。禁止：草稿在回收期间完全冻结，需为 `deleteDraft` 增加订单锁 | 建议保持允许。该动作不推进发货流程 |
| C-02 | 回收期间审核失败申请受控软删除 | 指定 admin 可执行 | 允许：管理员可清理失败申请，历史保留。禁止：需为 `softDeleteRejectedApply` 增加订单锁 | 建议保持允许 |
| C-03 | 回收期间替代授权 | 指定、修改、撤销已被后端拒绝；查看弹窗仍可打开并显示操作按钮 | 保持拒绝：授权关系在回收期间不变，恢复后再处理。放开：需修改 `lockPmSubstituteDraftContext` | 建议保持后端拒绝，并在列表隐藏该入口或在弹窗中关闭操作按钮 |

以上三项若确认保持现状，后端无需改动；C-03 的界面调整落在已列出的 `draft_ship.html`。若选择改变后端行为，改动仍在 `ShippingApplyService.php` 内。

另外请在审核时一并确认两项设计取舍：

- 审批校验同时要求 `check_status=2`。这来自恢复后校验要求，也会拦住订单审核状态异常的申请。
- 草稿只读分支对原有草稿查看主体开放，列表入口仅在订单不可办理时显示。

### 14.3 可后置观察项

| 编号 | 观察项 |
|---|---|
| O-01 | `calcAppliedQtyMap` 未过滤申请 `is_deleted` |
| O-02 | `lockPmSubstituteDraftContext` 未校验 `check_status=2` |
| O-03 | `validateOrderForApply` 先判断回收再判断归属，伪造订单 ID 可得知订单已回收；`saveRejectedApply`、`resubmitRejectedApply` 也先校验订单再校验申请人 |
| O-04 | 再提复用自身旧 `submit_token` 时的反向锁序 |
| O-05 | `save_draft`、`delete_draft` 和替代授权写操作没有独立 CSRF |
| O-06 | `getCurrentAdminInfo` 不拒绝停用账号，草稿保存、草稿删除、失败保存沿用该口径 |
| O-07 | 占量锁定读在本地小表上全表扫描 `crm_shipping_apply` |
| O-08 | 详情历史操作中 `resubmit` 显示为“操作记录(resubmit)” |
| O-09 | 子动作未登记 `auth_rule` 节点；`Ship/exportShip` 为空菜单 |
| O-10 | 申请 6 无轮次快照；草稿 1 引用已失效的 `order_item_id=786` |
| O-11 | 回收订单 239 的文字 `status` 为“待审核”，`check_status=2`。业务判断以 `check_status` 为准 |
| O-12 | 我的发货申请和全部发货申请列表暂不加回收标记，可后续按需补充 |

---

## 15. 本地只读核验与验证边界

### 15.1 结构

- `crm_client_order.check_status`：tinyint，0 草稿、1 待审核、2 审核通过、3 审核不通过。
- `crm_client_order.is_deleted`：tinyint，默认 0；配套 `deleted_by`、`deleted_at`、`delete_reason`。
- `crm_shipping_apply`：`order_id`、`status`、`current_stage`、`approval_round`、`approval_route`、`approval_threshold`、`is_deleted`、`deleted_by`、`deleted_at`。没有暂停或冻结字段。
- `crm_shipping_apply_item`：同时保存原订单产品字段和本次发货字段，本次发货字段可为空。
- `crm_shipping_approval_task`：唯一键 `uniq_apply_round_type_approver`。
- `crm_shipping_apply_round_snapshot`：唯一键 `uk_apply_round_stage`。
- 相关表均为 InnoDB。无触发器。外键仅 `crm_order_item.fk_item_order` 指向 `crm_client_order`。
- 不存在厂家清单、实发表。`crm_shipping_cc` 为 0 行。

### 15.2 数据分布

订单：

| is_deleted | check_status | 数量 |
|---|---|---|
| 0 | 0 | 17 |
| 0 | 1 | 11 |
| 0 | 2 | 153 |
| 0 | 3 | 18 |
| 1 | 2 | 1 |

发货申请：

| 申请 ID | 订单 ID | 状态 | 申请已删 | 轮次 | 快照数 | 任务数 | 日志数 | 订单已回收 |
|---|---|---|---|---|---|---|---|---|
| 1 | 242 | 0 | 否 | 0 | 0 | 0 | 0 | 否 |
| 2 | 225 | 0 | 否 | 0 | 0 | 0 | 0 | 否 |
| 3 | 242 | 0 | 否 | 0 | 0 | 0 | 0 | 否 |
| 4 | 235 | 0 | 是 | 0 | 0 | 0 | 1 | 否 |
| 5 | 225 | 0 | 否 | 0 | 0 | 0 | 0 | 否 |
| 6 | 234 | 50 | 否 | 1 | 0 | 2 | 3 | 否 |
| 7 | 226 | 0 | 否 | 0 | 0 | 0 | 6 | 否 |
| 8 | 222 | 20 | 是 | 1 | 0 | 2 | 3 | 否 |
| 9 | 236 | 50 | 否 | 2 | 2 | 4 | 8 | 否 |
| 10 | 239 | 50 | 否 | 1 | 1 | 2 | 3 | 是 |
| 11 | 233 | 20 | 是 | 1 | 1 | 2 | 3 | 否 |

样本可用性：

| 样本 | 情况 |
|---|---|
| 有效草稿 | 5 条（1、2、3、5、7），均关联正常订单 |
| 回收订单关联草稿 | 无 |
| 有效审核失败申请 | 无（8、11 已软删除） |
| 待产品经理（10） | 无 |
| 待产品总监（30） | 无 |
| 总监驳回（40） | 无 |
| 已取消（60） | 无 |
| 审批通过（50） | 3 条，其中 10 关联回收订单 |
| 有效待办任务 | 无 |
| 替代授权 | 1 条，属于草稿 7 |

草稿 1、2、3 缺少本次产品名和价格，草稿 7 缺少价格。所有申请的关联订单均存在，明细 `order_id` 与主表一致。第二阶段验收需要另行准备样本，本轮未新增或修改任何记录。

### 15.3 EXPLAIN

| 查询 | 结果 |
|---|---|
| 按单个 ID 读订单状态 | `const`，PRIMARY |
| 批量按 ID 读订单状态 | `range`，PRIMARY |
| 按申请 ID 预读 `order_id` | `const`，PRIMARY |
| 本轮审批任务 | `ref`，`uniq_apply_round_type_approver` |
| 申请明细 | `ref`，`idx_shipping_apply_id` |
| 按订单统计申请 | `ref`，`idx_order_id` |
| 新建选单 | `ref`，`idx_deleted_check_ordertime` |
| 提交占量查询 | `crm_shipping_apply` 为 `ALL`（11 行），明细走 `idx_shipping_apply_id` |

### 15.4 已验证

- 工作区、分支、HEAD 和分析前后 git status。
- 说明书及三份旧报告。
- 发货与订单回收相关入口的源码调用链、权限、事务和锁顺序。
- 本地表结构、索引、数据分布、样本和执行计划。

### 15.5 本次未验证

- 浏览器页面实际表现。
- 任何写接口的运行结果。
- 真实并发、锁等待和死锁。
- 自动化测试脚本。
- 线上数据库、生产配置和生产 Redis。
- 轮次快照哈希的逐条完整性计算。

---

## 16. 后续厂家模块接入建议

仅登记，不创建接口。

| 后续能力 | 建议校验位置 |
|---|---|
| 审批通过后生成厂家清单（M4-3） | 若与审批同事务，沿用本专项已持有的订单锁；若异步生成，在生成事务内先锁订单再锁申请 |
| 抄送落库（M4-3） | 随审批通过在同一事务内产生时，受审批阻断保护；补发或重发需单独校验订单状态 |
| 下发厂家清单（M4-3 / M5） | 下发写事务内先锁订单，确认未回收且审核通过 |
| 厂家接单（M5） | 接单写事务内先锁订单，再锁申请和清单；厂家端只返回通用不可办理提示 |
| 受控取消（6-4） | 是否允许在回收期间取消由 6-4 评审；锁序建议同样以订单为先 |
| 管理员冻结（6-3） | 与订单回收暂停并列判断，任一成立即阻断；恢复订单不解除管理员冻结 |
| 已接单或已实发 | 待 D-15 制定后再定 |

---

## 17. 变更确认

- 本阶段只新增本报告。
- 未修改任何现有代码、配置、模板、测试。
- 未修改计划书、旧报告或说明文档，未搬移文档。
- 未执行 DDL、DML、迁移或历史补存。
- 未调用写接口，未运行测试，未初始化应用 Session、缓存或队列。
- 未清理缓存、Session 或 Redis。
- 未提交、推送、回退或部署。
