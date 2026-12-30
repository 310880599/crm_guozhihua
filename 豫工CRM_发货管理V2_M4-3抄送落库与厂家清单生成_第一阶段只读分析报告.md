# 豫工CRM 发货管理V2｜M4-3 抄送落库与厂家清单生成｜第一阶段只读分析报告

- 分析日期：2026-12-29
- 分析性质：只读分析与设计。本阶段未修改生产代码、测试、配置、主说明书或历史报告，未执行 DDL／DML，未预建表、字段、接口或菜单，未提交、推送或部署。
- 结论摘要：当前源码已具备内部审批完成（`status=50`）能力，但**尚未实现抄送落库、厂家清单生成、清单下发、厂家接单或实际发货**。`crm_shipping_cc` 表存在且 0 行，唯一键不含 `approval_round`，不能支持再次提交后的新轮次抄送。厂家清单相关表与模块文件均不存在。本地库现有 2 条未删除 `status=50` 申请：其中 `id=9` 关联订单仍有效，`id=10` 关联订单已回收。`id=6` 已取消且无轮次快照。推荐 **最终审批、抄送落库、厂家清单生成在同一数据库事务完成**；生成与取消共用「订单 → 订单产品行 → 申请 → 明细 → 清单」锁序。用户先执行厂家表 DDL 后，现有取消结构闸门会立即阻断取消，必须与取消资格核验代码同批发布。本报告中的方案均为**推荐设计，尚未得到用户确认**。

下文简称：

- `Ship` = `application/admin/controller/Ship.php`
- `Svc` = `application/admin/service/ShippingApplyService.php`
- `Snap` = `application/admin/service/ShippingApplyRoundSnapshotService.php`
- `Backfill` = `application/admin/service/ShippingApplyRoundBackfillService.php`
- `Config` = `application/admin/service/ShippingConfigService.php`

---

## 1. 实际基线与原有改动

### 1.1 工作区与 Git

| 项目 | 实际值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 根目录 | 同上（`git rev-parse --show-toplevel` 一致） |
| 项目身份 | 豫工内贸 CRM。`Common::ORG` 含「豫工」；库名 `crmneimao`；近期提交说明以「内贸CRM」开头 |
| 分支 | `master`，跟踪 `github3/master`，状态显示与远端一致 |
| 完整 HEAD | `faaa71bfb1b18652da50dac0b429e9b090b98427` |
| 最近提交 | 「内贸CRM：完成管理员受控取消及履约路径探测补修，本地初步验收通过」 |
| 提交时间 | `2026-12-29 15:52:35 +0800` |
| 提示词线索核对 | `faaa71bfb1b18652da50dac0b429e9b090b98427` 与当前 HEAD 一致，以实际 Git 历史为准 |

最近提交：

| 提交 | 说明 |
|---|---|
| `faaa71b` | 管理员受控取消及履约路径探测补修 |
| `0ce0d6d` | 全部发货申请页面默认显示全部正式申请 |
| `118f146` | 管理员手动冻结／解冻及两处边界补修 |

### 1.2 分析开始时 git status

```text
On branch master
Your branch is up to date with 'github3/master'.

Changes not staged for commit:
	modified:   豫工CRM_发货管理V2_开发执行与验收说明书.md

Untracked files:
	docs/豫工CRM_发货管理V2_受控取消与路径探测补修成果同步说明.md
```

`git diff --stat`：`1 file changed, 203 insertions(+), 87 deletions(-)`。这两项是上轮文档同步留下的未提交改动，本阶段完整保留，未覆盖、回退或提交。

### 1.3 项目与本地环境

| 项目 | 实际值 |
|---|---|
| 框架 | ThinkPHP 5.1，PHP 7.4.3 |
| 数据库配置 | `config/database.php`：`hostname=127.0.0.1`，`database=crmneimao`，`hostport=3306`，`charset=utf8`，`fields_strict=true` |
| 实际只读连接 | `DATABASE()=crmneimao`，`@@hostname=HK2202`，MySQL `5.7.26`，`REPEATABLE-READ`，`innodb_lock_wait_timeout=120` |
| 库默认字符集 | `utf8` / `utf8_general_ci`；发货业务表现状为 `utf8mb4` |
| Redis／Session | 本阶段未连接 Redis，未启动会写 Session／缓存的应用流程 |
| 发货提交开关 | `config/shipping_submit.php` 为 `enabled=true`（本地事实，不等于生产可部署） |

数据库核验使用本地 MySQL 5.7.26 客户端，只执行 `SELECT`、`SHOW`。未连接线上库。未调用真实提交、审批、冻结、取消或其它写接口。未运行写测试。

### 1.4 已读依据

| 文档 | 采用方式 |
|---|---|
| 《豫工CRM_发货管理V2_开发执行与验收说明书.md》 | 业务规则与阶段边界。工作区该文件含未提交文档同步。BR-06、BR-12～BR-16、BR-22、BR-27～BR-32、M4-3、M4-01～M4-21 以当前工作区文本为准；实现现状仍以当前源码和只读库为准 |
| 《docs/豫工CRM_发货管理V2_受控取消与路径探测补修成果同步说明.md》 | 确认 6-4 已入库；明确厂家清单作废、取消闸门升级留待 M4-3 |
| 《豫工CRM_发货管理V2_M4-2C-6-4管理员受控取消_第一阶段只读分析报告.md》及第二阶段实施报告 | 取消权限、锁序、结构闸门、占量释放线索；本轮已回源码复核 |
| 《豫工CRM_受控取消履约模块路径探测_补修实施报告.md》 | 路径探测与「结构出现但检查未接入即拒绝」；本轮已回源码复核 |
| 冻结／解冻第一、第二阶段报告及两处边界补修报告（`docs/`） | 冻结只锁申请；`is_frozen` 须由后续模块在写事务内检查 |
| 订单回收联动、发货申请回收第一／第二阶段报告及同步说明（`docs/`） | 订单回收暂停、恢复不自动办理；回收范围仍为已删除的 0／20／40 |

旧报告中的行号、样本分布和「无取消接口」等结论，均已按当前工作区重新核对，不能直接当成当前事实。

---

## 2. 源码、结构及数据只读证据

### 2.1 发货相关表现状

本地 `SHOW TABLES LIKE 'crm_shipping%'` 现有 8 张表：

`crm_shipping_apply`、`crm_shipping_apply_item`、`crm_shipping_apply_round_snapshot`、`crm_shipping_approval_log`、`crm_shipping_approval_task`、`crm_shipping_cc`、`crm_shipping_config`、`crm_shipping_pm_substitute`。

`information_schema` 查询下列规划履约表：**均不存在**。

- `crm_shipping_factory_bill`
- `crm_shipping_factory_bill_item`
- `crm_shipping_delivery`
- `crm_shipping_delivery_item`
- `crm_shipping_attachment`
- `crm_supplier_admin`

规划模块文件亦不存在：

- `application/admin/service/ShippingFactoryBillService.php`
- `application/admin/controller/ShippingFactoryBill.php`
- 以及 `plannedFulfillmentModuleRelativeFiles()` 中的接单／实发文件

`crm_shipping_cc` 当前 **0 行**。源码中 **没有任何** `crm_shipping_cc` 读写。规划文档出现该表，不能认定抄送业务已经落地。

### 2.2 `crm_shipping_cc` 当前结构

```sql
CREATE TABLE `crm_shipping_cc` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `shipping_apply_id` int(11) NOT NULL,
  `user_id` int(11) NOT NULL,
  `user_name` varchar(100) NOT NULL DEFAULT '',
  `cc_type` varchar(50) NOT NULL DEFAULT '',
  `is_read` tinyint(1) NOT NULL DEFAULT '0',
  `read_time` datetime DEFAULT NULL,
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uniq_apply_user_type` (`shipping_apply_id`,`user_id`,`cc_type`),
  KEY `idx_user_read` (`user_id`,`is_read`),
  KEY `idx_shipping_apply_id` (`shipping_apply_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

缺口：

1. **没有 `approval_round`**。再次提交会把 `approval_round` 递增；旧轮次若已有抄送，新轮次同一人同一角色会撞上现有唯一键。说明书 R-09 已登记该风险。
2. 没有清单或通知投递状态。`is_read` 只表示系统内已读，不能表示外部消息已送达。
3. 现有唯一键按「申请 + 人 + 角色」允许同一人多角色多行，这与「保留角色来源」兼容；实施时必须把轮次纳入唯一键。

### 2.3 申请主表、明细、快照中与抄送／清单相关的字段

主表已保存提交快照：`order_amount`、`approval_threshold`、`approval_route`、`team_leader_id`／`team_leader_name`、`product_director_id`／`product_director_name`、`finance_cc_user_id`／`finance_cc_user_name`、收货人／电话／地址、发货方式／日期／备注、`approval_round`、`approved_time`、冻结字段。

主表**没有** `cc_super_admin`、`cc_team_leader` 快照。`Config::getConfigMapForSubmit()` 虽读取这两项，但 `Svc::buildApprovalConfigSnapshot()` 与主表写入均未落库。源码全文检索 `cc_super_admin`／`cc_team_leader` 在 `ShippingApplyService.php` 中无匹配。

轮次快照 `header_json` 固定键含主管、总监、财务抄送人，**不含** `cc_super_admin`／`cc_team_leader`。`items_json` 含 `shipping_apply_item_id`、`factory_id`、`factory_name`、本次品名规格数量、采购单价／金额、销售单价／金额。

明细表金额为 `decimal(12,2)`，数量为 `int(11)`。主表订单金额与阈值为 `decimal(10,2)`。

审批日志 `opinion` 为 utf8mb4 `VARCHAR(1000)`。取消与冻结按最终 JSON **字符**容量校验；部分提交路径仍用 `strlen` 字节上限。M4-3 审计应沿用取消／冻结的字符容量口径，不截断。

### 2.4 厂家来源

现有厂家主档是 `crm_product_category`，不是独立供应商账号表。`Svc::assertFactoryValid()` 按 `id` 且 `is_deleted=0` 校验，并取 `category_name`。正式提交把 `factory_id`／`factory_name` 写入明细快照。当前有效厂家样本：`105 锦光之星`、`107 河北聚力`。

清单分组必须使用申请明细上的 `factory_id`，不能改用当前分类名称，也不能按产品名称匹配。

### 2.5 当前配置与人员（只读）

| 配置键 | 当前值 |
|---|---|
| `approval_threshold` | `10000` |
| `amount_basis` | `order_total` |
| `product_director_id` | `392`（叶诗龙，启用） |
| `finance_cc_user_id` | `393`（郭海波，启用） |
| `cc_super_admin` | `1` |
| `cc_team_leader` | `1` |

`admin_id=1` 存在且 `is_open=1`。申请人 `394` 郭志华的 `parent_id=0`。当前库内申请的 `team_leader_id` 全部为 `NULL`，与「无有效主管则跳过主管抄送」相符。

配置页预览已区分：低于阈值抄送总监／超管／主管／财务；达到或超过阈值抄送超管／主管／财务。该预览只存在于前端展示，后端尚未落库。

### 2.6 本地申请与快照样本

申请状态分布（只读）：

| status | is_deleted | is_frozen | 条数 |
|---|---|---|---|
| 0 | 0 | 0 | 2 |
| 0 | 1 | 0 | 6 |
| 20 | 0 | 0 | 1 |
| 20 | 1 | 0 | 1 |
| 30 | 0 | 0 | 1 |
| 50 | 0 | 0 | 2 |
| 60 | 0 | 0 | 1 |

当前没有冻结中的申请。`status=50` 且未删除的两条：

| id | 编号 | 轮次 | 路线 | 订单金额／阈值 | 关联订单 | 轮次快照 | 明细厂家 |
|---|---|---|---|---|---|---|---|
| 9 | `FH202611250001` | 2 | 2 | 100000.00／10000.00 | `236`，`check_status=2`，未回收 | 轮次 1、2 均有 submit 快照 | 1 行，厂家 105 |
| 10 | `FH202611260001` | 1 | 2 | 100000.00／10000.00 | `239`，`check_status=2`，**已回收** | 轮次 1 有 submit 快照 | 1 行，厂家 105 |

`id=6`／`FH202611180002` 现为 `status=60`，有审批通过日志和 `cancel_apply` 日志，**没有**轮次快照。该单用于说明：已取消申请即使历史上曾通过，也不得生成有效清单；且缺失快照时不得凭现价补历史。

本地**没有** `approval_route=1` 且已通过的样本，也没有同申请多厂家、同产品拆行样本。这些路径必须以隔离测试覆盖，不能把当前 2 条 50 写成全路径已具备。

`id=9` 当前轮次 2 快照与明细一致：采购单价 `30000.00`、采购金额 `30000.00`、厂家 `105`。生成清单应取该轮快照／已审批明细，不得回读当前产品资料覆盖。

明细全表 15 行中，缺厂家或缺采购单价的 6 行均属于草稿，不能据此否定正式申请快照。

### 2.7 当前查看权限（与抄送阅读相关）

`Svc::resolveApplyViewAccess()` 目前只开放：

1. 申请人本人；
2. 当前轮次已激活的产品经理任务；
3. 当前轮次已激活的产品总监任务；
4. 指定启用 `admin_id=1` 的全公司正式申请只读。

财务抄送人、销售主管、以及「低于阈值时作为抄送对象的产品总监」在审批完成后，**默认打不开统一详情**。抄送阅读入口不能直接复用这套审批查看权限，也不能把现有 `can_view_all_purchase` 整包授给所有抄送人。

产品经理审批时 `can_view_all_purchase=false`，只看自己负责行的采购价。总监在激活审批时可看整单采购价。申请人与指定 admin 可看全部采购价。

---

## 3. 当前能力与缺口

### 3.1 已实现（与本阶段衔接相关）

1. 正式提交／再次提交时保存配置、路线、人员与收货快照，并写轮次 submit 快照。
2. 产品经理全部通过判定、路线 1 直接置 `50`、路线 2 激活总监后再置 `50`。
3. 重复审批的受限幂等返回；COMMIT 不确定时尝试按审计证据恢复，恢复失败返回 `result_uncertain` 且不自动重试。
4. 审批路线按**提交时** `order_amount` 与 `approval_threshold` 快照校验，不读当前配置阈值改写旧路线。
5. 订单回收后审批暂停；冻结期间拒绝推进审批。
6. 指定启用 `admin_id=1` 可冻结／解冻 10／30／50，可受控取消未删除的 50。
7. 取消结构闸门：规划履约表或模块出现且完整检查未接入时拒绝取消。
8. 占量状态仍为 `[10, 30, 50]`。`status=50` 只表示内部审批完成。

### 3.2 尚未实现

1. 抄送落库、抄送列表、已读标记。
2. 厂家清单主表／明细、清单编号、按厂家分组生成。
3. 清单下发、厂家登录、接单、实发。
4. 取消时核验并作废全部关联厂家清单。
5. 历史 `status=50` 的抄送／清单受控补齐。
6. 短信、微信、邮件等外部通知。本阶段不默认开发。
7. 财务抄送配置异常目前只写 `submit_finance_cc_anomaly` 并允许提交；抄送落库时不能继续静默丢弃财务收件人。

### 3.3 概念边界（必须分开）

| 概念 | 当前事实 | M4-3 建议 |
|---|---|---|
| 抄送落库 | 无代码、表空 | 内部审批最终完成后写入 `crm_shipping_cc` |
| 系统内已读 | 仅有表字段 `is_read`／`read_time` | 收件人本人可标记自己的抄送已读 |
| 外部消息发送 | 无短信／微信／邮件实现 | 本阶段不开发；抄送记录存在 ≠ 外部已送达 |
| 厂家清单生成 | 无表无代码 | 按已审批申请行、按厂家生成主表＋明细 |
| 清单下发 | 无 | 本阶段不默认开发；生成 ≠ 下发 |
| 厂家接单 | 无 | 保留 M5 |
| 实际发货 | 无 | 保留 M6；申请数量 ≠ 实发数量 |

---

## 4. 已确认规则与待确认设计

### 4.1 本阶段不得改变的已确认规则

1. 一张申请关联一张订单。
2. 一行发货产品只指定一个厂家。
3. 同一原订单产品可以拆成多条发货行。
4. 同一厂家在同张申请中的多条发货行，形成同一张厂家清单。
5. 不同厂家各自生成独立清单。
6. 清单从已审批的发货申请行取数据，不使用当前产品资料覆盖历史审批内容。
7. 不反写原订单或订单产品的名称、金额、数量和利润。
8. 金额使用定点精度，不用浮点误差作为财务结论。
9. 厂家侧仅能看到本厂结算所需采购价格，不得看到销售价、利润、提成或其他厂家数据。
10. `status=50` 只表示内部审批完成，不等于清单已生成、已下发或实际发货。
11. 占量状态仍为 10／30／50，生成清单不能再增加一次占量。
12. 已取消申请不得生成、下发或接受有效清单。
13. 冻结期间禁止推进厂家业务；冻结不释放占量。
14. 订单已回收时，尚未进入厂家履约的申请禁止生成、下发清单。
15. 恢复订单、解除冻结不自动生成清单或发送通知。
16. 已接单或已实发后的回收处理仍待另行制定，不擅自自动取消。
17. 审批路线使用提交时原订单总金额及配置阈值快照，不按本次申请金额重新判断，也不在完成时读取新阈值改写旧路线。
18. 低于阈值：经理最终完成后抄送产品总监、超级管理员、销售主管、财务。达到或超过阈值：总监完成后抄送超级管理员、销售主管、财务。实际配置来自 `crm_shipping_config`。`admin.parent_id` 表示销售主管。无有效主管时跳过主管抄送，不增加审批节点，不阻止申请。

### 4.2 本报告提出、须用户确认后才能实施的设计

见第 12 章待确认问题。在确认前，不得按本报告直接改库或改代码。

---

## 5. 当前审批完成链路

### 5.1 调用链表

| 入口 | 方法 | 现有事务及锁 | 最终通过判定 | 推荐接入点 |
|---|---|---|---|---|
| `Ship::decideApply` POST + 独立 CSRF，身份仅 `session('aid')` | `Svc::approveApply` → `decideApply(..., approve)` | `beginApprovalTransaction`；锁序：**关联订单 → 申请 → 本轮任务**。审批路径**当前不锁**订单产品行和申请明细 | 见 5.2 | 在 `executeDecideApplyInTransaction` 判定本次将把申请更新为 50 之后、提交之前；同时把审批锁序补齐为与提交／取消兼容 |
| 同上，`decision=reject` | `rejectApply` → `decideApply(..., reject)` | 同一事务与锁 | 驳回不会到 50 | **不接入**抄送与清单 |
| 事务外 COMMIT 异常 | `finalizeApprovalAfterCommitUncertainty` | 不再次盲目提交；按当前读核验任务终态＋唯一严格审计 | 幂等成功或 `result_uncertain` | 若采用同事务生成，恢复成功时必须再核验抄送与全部厂家清单完整性 |
| 正式提交 `Ship::submitApply` → `Svc::submitApply` | 锁序：订单 → 订单产品行 → 申请 | 只进入 10，不生成清单 | 不接入 |
| 再次提交 `resubmitRejectedApply` | 锁序与提交同类 | 新轮次进入 10 | 不接入；新轮次最终通过时按新 `approval_round` 生成 |

### 5.2 最终通过判定（源码事实）

`planApprovalDecisionMutations()`：

1. **产品经理路线最终完成（`approval_route=1`）**  
   当前任务为经理通过后，统计本轮其他经理任务。仍有 `status=1` 则整单保持 10。全部经理通过且预期经理集合与将通过集合一致后，置 `status=50`、`current_stage=0`、写 `approved_time`。

2. **多经理全部通过**  
   以锁内本轮任务集合判断，禁止只靠 COUNT。明细 `product_manager_id` 快照构成预期集合；缺快照则 `BLOCKED`。

3. **产品总监路线最终完成（`approval_route=2`）**  
   全部经理通过后，激活唯一总监任务，申请改为 30。总监通过后，从 30 改为 50，写 `approved_time`。低于阈值不建总监审批任务；有效总监只作为抄送快照。

4. **`status=50` 更新位置**  
   `applyApprovalDecisionMutations()` 对主表做条件更新：`from_status` 为 10 或 30，`to_status=50`，影响行数必须为 1。随后写审批审计。当前到此结束，**没有**抄送或清单写入。

5. **路线快照**  
   `assertApprovalRouteSnapshotConsistent()` 用申请上的 `order_amount` 与 `approval_threshold` 做 `bccomp(..., 2)`：小于阈值为路线 1，大于等于为路线 2。与快照路线不一致则拒绝流转。完成时不读取当前 `crm_shipping_config.approval_threshold` 改写旧单。

6. **重复审批幂等**  
   任务已非待审时，加载该任务日志，走 `resolveApprovalIdempotentReplay()`。必须任务终态、动作一致、操作人一致、唯一严格审计证据。成功则 `idempotent_replay=true`，不二次写审批。当前幂等成功**不会**补抄送或清单；M4-3 之后，幂等返回必须核验抄送与清单是否完整，缺则不得假装全部完成。

7. **冻结与订单**  
   非终态审批先 `assertApplyNotFrozenForApproval`；通过／驳回前 `assertLockedOrderApprovable`。订单回收则审批暂停。

8. **事务提交后异常**  
   COMMIT 抛错后调用 `recoverApprovalResultAfterCommitUncertainty`。无法证明则返回「审批结果待确认」，前端不自动重试。

### 5.3 提交时已保存、完成时可用的快照

| 数据 | 保存位置 | 完成时是否可直接使用 |
|---|---|---|
| 原订单总金额、阈值、路线 | 主表＋轮次 header | 是 |
| 产品总监 ID／姓名 | 主表＋轮次 header；路线 1 时总监无效则主表可空 | 路线 1 抄送总监时，空值不能静默丢弃 |
| 销售主管 ID／姓名 | 主表＋轮次 header；无有效主管则为空 | 空值按已确认规则跳过 |
| 财务抄送人 ID／姓名 | 主表＋轮次 header；配置异常时主表可空，另有异常审计 | 空值不能静默丢弃 |
| `cc_super_admin`／`cc_team_leader` | 仅当前配置表 | **无提交快照**；历史完成时若读当前配置，会把事后改配置套到旧单 |
| 收货与明细厂家／价格 | 主表、明细、轮次 items_json | 清单生成应以**当前通过轮次**的 submit 快照与明细主键为准，并与明细表交叉核验 |

再次提交会重写主表人员快照并新增该轮 snapshot。抄送与清单必须绑定**最终通过的那一轮** `approval_round`，不能混用旧轮次人员或旧明细行 ID。`id=9` 已证明同一申请可有轮次 1、2 两份快照，最终通过轮次是 2。

---

## 6. 抄送落库设计

### 6.1 触发时机

仅当内部审批**最终**完成、申请变为 50 时落库。中间经理通过、进入总监、驳回，均不抄送。`status=50` 的历史补齐走独立受控入口，不在打开详情时自动写入。

### 6.2 收件人时点

**推荐：使用该申请当前通过轮次的提交快照，不使用审批完成时的实时关系，也不使用当前配置页人员覆盖历史。**

| 角色 | 快照来源 | 路线 1 | 路线 2 |
|---|---|---|---|
| 产品总监 | 该轮 `product_director_id` | 抄送 | 其已是审批人，按已确认规则不再因本条抄送 |
| 超级管理员 | 见待确认 Q3；推荐固定启用中的 `admin_id=1` | 受提交时 `cc_super_admin` 控制 | 同左 |
| 销售主管 | 该轮 `team_leader_id` | 受提交时 `cc_team_leader` 控制；无有效主管则跳过 | 同左 |
| 财务 | 该轮 `finance_cc_user_id` | 抄送 | 抄送 |

为此，**新提交／再次提交**需要把 `cc_super_admin`、`cc_team_leader` 写入主表及轮次快照。历史 50 若这两项缺失，不得用今天的开关悄悄决定；列入待确认 Q4。

人员是否仍启用：推荐落库时核验快照 ID 对应当前账号。主管无效则跳过。总监、财务、超管若快照缺失、账号不存在或已停用，**拒绝本次生成并保留 50**，写失败原因，交管理员处理。不能把这三类与主管一样静默跳过。历史补齐同样适用。

### 6.3 去重与角色来源

推荐保持「一行一个角色」，以便保留来源：

- 业务唯一键：`(shipping_apply_id, approval_round, user_id, cc_type)`
- `cc_type` 取值：`product_director`／`super_admin`／`team_leader`／`finance`
- 同一人兼任多角色：保留多行，列表可按人聚合展示，角色并列
- 已读：推荐按人＋申请＋轮次一次标记该人全部角色行，避免同一人看到多条未读；也接受按行已读。见 Q5

申请人本人若同时是收件人：推荐仍落库，便于已读追踪；其本来就能看自己的申请。不因此增加审批节点。

### 6.4 抄送表调整（草案，本阶段不执行）

在现表为空的前提下：

1. 增加 `approval_round INT NOT NULL`。
2. 删除 `uniq_apply_user_type`，新增 `uniq_apply_round_user_type (shipping_apply_id, approval_round, user_id, cc_type)`。
3. 保留 `idx_user_read`，可增 `(user_id, approval_round, is_read)`。
4. 不把外部发送状态塞进本表冒充已送达。若以后做通知，另表记录投递，与抄送落库分离。

表当前 0 行，调整唯一键的数据迁移成本低；仍须用户手工 DDL。

### 6.5 谁可以列出、读取、标记已读

推荐最小内部入口（待确认，不提前实现）：

1. **我的抄送**列表：仅 `user_id = 当前登录人` 的抄送行。
2. 打开抄送详情：必须存在属于自己的抄送行；后端按抄送行鉴权，不信任前端 `cc_id` 以外的身份字段。
3. 标记已读：仅能更新 **自己的** `user_id` 行；禁止改他人 `is_read`。指定 admin 可查看全公司抄送只读清单，默认不代替他人点已读。
4. 抄送详情使用独立字段白名单：可看申请编号、客户、收货、产品、厂家、数量、采购价（财务／总监／指定 admin 的内部结算需要）及销售价是否开放见 Q6。主管是否看采购价见 Q6。
5. 抄送可见 **不等于** 审批权，也不等于取消／冻结权。
6. 申请已取消或已冻结：已有抄送保留可查阅，详情展示取消／冻结状态；不因取消物理删除抄送。冻结不阻止阅读已有抄送。

当前统一详情不对财务、主管开放。若不做抄送入口，这些收件人落库后仍无法在系统内阅读。因此 M4-3 需要最小抄送阅读入口，范围见第 10 章。

### 6.6 取消或冻结后的抄送

- 冻结：保留抄送与已读状态，不重发、不改收件人。
- 取消：保留抄送历史，详情标明申请已取消。不把取消写成外部消息撤回（本阶段无外部消息）。
- 恢复订单、解除冻结：不自动补抄送。

### 6.7 明确不虚构的能力

当前项目没有可用的发货短信／微信／邮件发送服务可复用为本阶段默认交付。抄送落库成功只证明内部记录存在。

---

## 7. 厂家清单及快照设计

### 7.1 分组与唯一性

按 **`shipping_apply_id + approval_round + factory_id`** 生成一张清单。

- 同厂家多行：一张清单、多条明细，按 `shipping_apply_item.id` 升序保留各行。
- 同名产品、同一 `order_item_id` 拆行：仍按申请明细主键分行，禁止合并价格或丢行。
- 不同 `factory_id`：多张独立清单。

数据库唯一约束：

- 清单主表：`UNIQUE (shipping_apply_id, approval_round, factory_id)`
- 清单明细：`UNIQUE (factory_bill_id, shipping_apply_item_id)`，并保留 `shipping_apply_item_id` 普通索引

不能只靠「先查没有再插入」。

### 7.2 推荐最小主表 `crm_shipping_factory_bill`

| 字段 | 类型建议 | 说明 |
|---|---|---|
| `id` | INT PK AI | |
| `bill_no` | VARCHAR(40) NOT NULL | 清单编号，全局唯一 |
| `shipping_apply_id` | INT NOT NULL | |
| `apply_no` | VARCHAR(50) NOT NULL | 申请编号快照 |
| `approval_round` | INT NOT NULL | 生成所依据的通过轮次 |
| `order_id` | INT NOT NULL | |
| `factory_id` | INT NOT NULL | 来自申请行厂家快照 |
| `factory_name` | VARCHAR(200) NOT NULL | 申请行厂家名称快照 |
| `receiver_name/phone/address` | 与申请主表同宽 | 收货快照 |
| `shipping_method/date/remark` | 与申请主表同宽 | 发货要求快照 |
| `item_count` | INT NOT NULL | 明细行数，供完整性核验 |
| `purchase_amount_total` | DECIMAL(12,2) NOT NULL | 本厂明细采购金额合计，定点 |
| `bill_status` | TINYINT NOT NULL | 见 7.5 |
| `generated_by` | INT NOT NULL | 触发人：最终审批人或补齐管理员 |
| `generated_at` | DATETIME NOT NULL | |
| `voided_by/voided_at/void_reason` | 可空 | 作废信息 |
| `create_time/update_time` | DATETIME | |

不在本表存放销售价、利润、提成。内部若需对照销售价，回读申请明细并走内部权限，不写进厂家可见结构。

### 7.3 推荐最小明细 `crm_shipping_factory_bill_item`

| 字段 | 说明 |
|---|---|
| `id` | PK |
| `factory_bill_id` | 主表 ID |
| `shipping_apply_id` | 冗余便于按申请核验 |
| `shipping_apply_item_id` | **稳定关联申请明细主键** |
| `order_item_id` | 原订单产品 ID 快照 |
| `apply_line_no` | 申请行号快照 |
| `product_name` | 取 `apply_product_name`，空则拒绝或回退策略见 Q7；推荐正式通过单必须有本次发货品名 |
| `spec_model` | 取 `apply_spec_model` |
| `unit` | 单位快照 |
| `apply_qty` | 本次申请数量，**不是**实发数量 |
| `purchase_unit_price` | `apply_purchase_unit_price`，DECIMAL(12,2) |
| `purchase_amount` | `apply_purchase_amount`，须等于数量×单价的定点结果，允许 0.00 |
| `remark` | 行备注快照 |
| `create_time` | |

禁止用当前 `crm_products` 名称价格覆盖。禁止把 `crm_order_item.purchase_price`（整行采购合计）误当单价。

### 7.4 数据来源与缺失策略

生成前在锁内同时读取：

1. 已锁定申请，确认 `status=50`、未删除、未冻结、当前 `approval_round`；
2. 该轮 submit 快照存在且 hash 可核验；
3. 锁内申请明细与快照 `items_json` 的行集合、厂家、数量、采购单价／金额一致；
4. 每行 `factory_id>0` 且名称非空；
5. 采购单价、采购金额非空，`bccomp` 校验 `qty * unit_price = amount`（scale=2）。

任一缺失或不一致：整单拒绝生成，不部分提交，不按现价补历史。不开启 `Backfill::WRITE_CAPABILITY_ENABLED`（当前为 `false`，且只允许失败状态 20／40）来绕过 50 的快照缺失。

厂家主档当前停用或软删除：推荐**不改**申请行已保存的 `factory_id`／`factory_name`，清单仍按快照生成，并在内部详情标记「主档已失效，请人工核查」。是否改为直接拒绝，见 Q8。禁止自动改派其他厂家。

### 7.5 清单状态分层

推荐 M4-3 只落两档履约前状态，并为未来留字段而不是混进申请 `status`：

| `bill_status` | 含义 | 本阶段 |
|---|---|---|
| 10 | 已生成、有效、未下发 | 生成成功即此状态 |
| 60 | 已作废 | 仅受控取消（及未来拒单重审）转入 |

预留但不在本阶段流转：`issued_at`（下发）、接单状态、实发累计。本阶段这些字段保持空／0，页面明确写「未下发／未接单／未实发」。生成 ≠ 下发 ≠ 接单 ≠ 实发。

作废保留主表和明细，不物理删除。已取消申请不得再插入 `bill_status=10` 的清单。若唯一键不含状态，作废后同一申请同一轮同一厂家不能再生成第二张有效清单，这与「取消是终态、须新建申请」一致。

### 7.6 清单编号

推荐：`QD` + `YYYYMMDD` + 4 位日序号，或 `QD` + 申请编号 + 厂家 ID。必须有 `UNIQUE(bill_no)`。并发下用插入冲突重试，重试上限与申请编号策略同类。禁止用未加锁的 `MAX+1` 作为唯一保障。容量：`VARCHAR(40)` 足够覆盖 `QD`+日期+序号及带申请号方案。

### 7.7 字段白名单

**内部查看（申请人、指定 admin、抄送阅读按 Q6）** 可返回：清单编号、厂家、收货、行项目、采购单价／金额、申请数量、作废信息。销售价仅内部白名单按现有采购价可见规则处理。

**未来厂家响应** 仅：本厂清单编号、本厂行、本厂采购单价／金额、收货必要字段、数量。服务端剔除销售价、利润、提成、其他厂家、客户敏感扩展字段。不能只靠前端隐藏。

M4-3 若做内部清单查看，也必须走服务端白名单；本阶段不做厂家接口。

---

## 8. 触发时机、幂等、事务及失败恢复

### 8.1 方案比较

| 方案 | 做法 | 优点 | 故障窗口 | 成本 |
|---|---|---|---|---|
| **A. 同事务（推荐）** | 最终审批把申请改为 50 的同一事务内写入全部抄送和全部厂家清单 | 无「已通过但长期无清单」窗口；回滚一致；契合本项目提交／审批单事务习惯 | 事务失败则审批也失败，审批人需重试；须处理 COMMIT 不确定 | 中：要改审批锁序和幂等核验 |
| B. 先提交审批再持久待办 | 50 先提交，另表任务生成 | 审批接口改动面较小 | 50 已提交但任务未写、或任务写了未执行；必须有待办表、重试、归属、死信 | 高：新任务基础设施，本阶段无必要 |
| C. 审批提交后同请求同步生成 | 先 COMMIT 50，再开第二事务生成 | 实现快 | 两段之间崩溃即缺口；第二段失败时审批已成功 | 低但不满足「不能部分成功还当全部完成」 |

**推荐 A。** 本阶段无外部不可回滚通知，同事务不会出现「库回滚但消息已发出」。未来若加外部通知，必须在 COMMIT 成功之后，且通知失败不得回滚已生成清单；通知另做投递记录。

不引入消息队列。若未来改异步，必须先有与 50 同事务写入的持久任务行，再谈重试。

### 8.2 必须满足的正确性

1. 重复审批、网络重试、并发触发：依赖唯一键；第二人插入冲突则转为完整性核验后的幂等成功或明确失败。
2. 禁止只靠先查询不存在再插入。
3. 幂等成功必须同时满足：应有抄送集合完整、应有厂家清单张数等于该轮明细去重厂家数、每张清单明细行数与申请行一致、金额与快照一致。只看到一张主表不算完成。
4. 一申请多厂家：任一厂家失败则整单回滚，不能留下部分厂家清单。
5. 抄送成功、清单失败：同事务回滚。若采用 A，不会出现只抄送不清单的已提交状态。
6. 不在数据库事务内发送不可回滚的外部通知。
7. COMMIT 结果不确定：沿用现有审批策略，不盲目重试；当前读核验 50＋审计＋抄送＋全部清单。证不全则 `result_uncertain`，提示刷新核验。
8. 生成过程不改占量、不改订单数量、不改申请明细价格。

### 8.3 审批锁序必须补齐

当前审批锁序是 **订单 → 申请 → 任务**，不锁订单产品行。提交与取消是 **订单 → 订单产品行 → 申请 → 明细**。

若同事务生成清单，审批完成路径必须改为：

**订单 → 订单产品行（该订单全部行，ID 升序） → 申请 → 本轮任务 → 申请明细（ID 升序） → 已有抄送／清单（若有，按主键升序）**

否则生成（持有申请后再锁订单行）与取消（先锁订单行再锁申请）可能死锁。冻结继续**只锁申请**，不引入反向锁。生成在已持有申请锁后检查 `is_frozen`。

中间某经理通过、尚未整单到 50 的审批，也建议一并改用同一锁序，避免同一 `decideApply` 入口两种锁序。

### 8.4 资格在锁内重检

生成／补齐在锁内重新确认：

- 未删除，`status=50`，`current_stage=0`
- 未冻结，冻结标记不异常
- 关联订单存在、`check_status=2`、未回收
- 当前轮次快照与明细完整
- 不存在该轮已作废后仍要「再生成有效清单」的取消终态（`status=60` 直接拒绝）

只读页面标记不能代替上述检查。

### 8.5 推荐接入伪流程（设计，未实施）

```text
decideApply 通过且规划结果 after_status=50
  → 已按新锁序持有锁
  → 更新任务与申请到 50，写审批审计
  → 锁内校验生成资格
  → 解析该轮抄送收件人并插入（唯一键）
  → 按 factory_id 分组插入全部清单及明细（唯一键）
  → 核对应插入集合完整
  → COMMIT
任一步失败 → ROLLBACK（含 status 仍保持审批前）
```

最终审批人看到的成功，表示内部审批完成且抄送、清单已落库。页面文案仍须写明：尚未下发、尚未接单、尚未发货。

---

## 9. 历史 status=50 申请策略

### 9.1 原则

- **不**在发布后自动扫描全库生成。
- **不**因打开列表／详情自动补齐。
- **不**因恢复订单、解除冻结触发补齐。
- **不**打开历史审批快照补存写能力。
- 补齐必须受订单资格、冻结、取消、权限限制，并幂等。

### 9.2 本地样本对应策略

| 样本 | 现状 | 推荐 |
|---|---|---|
| `id=9` 50，订单有效，有轮次 2 快照，无抄送无清单 | 可人工补齐候选 | 指定 admin 单笔补齐；生成前再核验订单未回收、未冻结 |
| `id=10` 50，**订单已回收**，有快照 | BR-28 禁止生成清单 | 补齐拒绝；抄送是否允许只补内部知会、不生成清单，见 Q9。推荐：订单回收期间抄送与清单都不补，避免被理解为已推进履约 |
| `id=6` 已取消，无轮次快照 | 终态 | 禁止生成有效清单；不补造快照 |
| 无 50 冻结样本 | — | 规则仍要测：冻结中拒绝生成与补齐 |
| 快照缺失的历史 50 | 本地取消单 `id=6` 即无快照 | 拒绝并人工核查，不凭现价补 |
| 已有部分抄送或部分厂家清单 | 本地尚无 | 补齐视为未完成，整单失败或在确认无冲突后只补缺失且最终再核验全集；禁止把部分结果标成功 |
| 轮次或明细与快照不一致 | — | 拒绝 |

### 9.3 推荐补齐入口

- 仅当前启用 `admin_id=1`
- 统一详情或独立运维入口，POST＋独立 CSRF＋原因 1～200 字＋二次确认
- 一次只处理一张申请，禁止批量静默跑全表
- 锁序与生成相同
- 写审计 `action=backfill_cc_bill`，含原因、轮次、生成的抄送人数、清单编号列表
- 已完整则幂等返回「已补齐」，并再次核验完整性
- 审计容量按 utf8mb4 字符数，超长拒绝

历史 `cc_*` 开关缺失时的处理见 Q4。未确认前，历史补齐对开关缺失应拒绝，或在管理确认页展示将使用的收件人名单后再执行。

---

## 10. 取消闸门升级及未来 M5／M6 边界

### 10.1 当前闸门事实

`probeCancelFulfillmentStructure()`：

1. 查询规划履约表是否存在；检查规划模块文件。
2. 路径失败、探测失败：拒绝取消。
3. 结构已出现且 `CANCEL_FULFILLMENT_FULL_CHECK_CONNECTED === false`：拒绝，文案「已检测到厂家履约相关结构，完整资格检查尚未接入，不能取消」。
4. 即使误把常量改为 true，当前仍返回 `fulfillment_check_unimplemented` 并拒绝。
5. 仅当规划表和模块都不存在时，才允许首期取消。

因此：**不能只把常量改为 true 或移除探测。** 用户一旦手工建出 `crm_shipping_factory_bill`，在真实清单核验代码上线前，取消会被正确阻断。这是保护，不是缺陷。

### 10.2 厂家表出现后的升级要求

M4-3 代码发布时必须同时替换首期「模块未建设」判断，改为锁内真实核验：

1. 按申请 ID **锁定全部**厂家清单（含作废），禁止只看第一张。
2. 无清单：允许在其余条件满足时取消（含历史尚未生成清单的 50）。
3. 存在 `bill_status=10` 的有效清单：本阶段尚无接单／实发，推荐允许取消，并在同一事务把**全部**有效清单改为 60，写 `voided_*`，保留明细。
4. 任一张清单状态无法识别：拒绝取消。
5. 申请转 60、占量随 50→60 释放仍只发生一次；作废清单不再次改订单数量。
6. 写取消审计，增加清单编号列表与作废结果；意见仍按字符容量校验。
7. 已取消后生成／补齐一律拒绝。

当前能证明与不能证明：

- **能证明（M4-3 完成后）**：系统内是否存在有效厂家清单；取消是否已把这些清单作废。
- **不能证明**：线下是否已通知厂家；厂家是否已实际生产或发货。线下未履约人工确认必须保留，它是管理员声明，不是系统核验事实。
- **接单／实发表或模块未来出现但未集成**：继续阻断，不得默认未接单／未实发。

### 10.3 发布顺序与过渡期

用户习惯是先改本地和线上库，再实施代码。必须正视过渡期：

| 步骤 | 取消能力 | 说明 |
|---|---|---|
| 仅改 `crm_shipping_cc` | 仍可首期取消 | 抄送表不在规划履约表清单中 |
| 用户已建厂家清单两表，代码未发 | **取消被结构闸门阻断** | 预期行为；界面应继续显示现有拒绝文案 |
| M4-3 代码与取消核验一并发布 | 恢复取消，并作废清单 | 发布条件：清单表已存在、核验已接入、探测不再把「表存在」当成未接入 |
| 只发清单生成、不发取消升级 | 取消持续阻断 | 不可接受为完成态 |
| 未来出现 delivery／supplier_admin 表或接单模块但未做 M5／M6 核验 | 继续阻断 | 保持探测对未集成模块 fail-closed |

恢复条件：厂家清单表已存在，且取消路径已实现对**全部**清单的锁定、资格判断与同事务作废。在此之前不得静默绕过保护。

若用户希望「建表后到代码上线前仍能取消」，只能明确接受一段取消不可用窗口；本报告**不推荐**在无清单核验时恢复取消。若无法接受该窗口，应把「DDL 与取消升级代码」安排在同一维护窗口，并先在本地验证。

### 10.4 锁序与竞争

推荐共同锁序：

**订单 → 订单产品行 → 申请 → 申请明细 → 该申请全部清单主表（ID 升序） → 清单明细**

| 竞争 | 预期 |
|---|---|
| 生成 vs 订单回收 | 回收若先持有订单锁并完成回收，生成锁内见回收则拒绝；生成若先完成，回收后按 BR-28 停止后续下发 |
| 生成 vs 冻结 | 冻结只锁申请。生成须先走订单锁序再锁申请；锁内见冻结则拒绝。冻结不要求先锁订单 |
| 生成 vs 取消 | 同一申请互斥于申请锁。取消先完成则生成见 60 拒绝；生成先完成则取消作废全部有效清单 |
| 补齐 vs 重复补齐 | 第二笔在锁内看到完整集合则幂等成功 |
| 多厂家部分失败 | 同事务回滚，不留部分清单 |
| 取消 vs 未来下发／接单 | 同一锁序；已下发／已接单是否允许本条简单取消，待 M5 接入后按 BR-27 拒绝并升级资格 |
| 未来接单 vs 取消 | 接单必须锁清单；已作废清单不可接单；取消见已接单则拒绝 |

### 10.5 M5／M6 必须接入的契约

M5 接单前：

- 厂家账号只能看到本厂 `bill_status=10` 且已下发的清单；
- 接单写事务检查申请未取消、未冻结、订单未回收、清单未作废；
- 取消资格改为：全部厂家未接单；已接单拒绝本条简单取消；
- 接单表或模块出现但取消未核对接单记录时，继续阻断取消。

M6 实发前：

- 实发数量按行累计，申请数量不当作实发；
- 取消资格增加「无实际发货」；
- 实发表出现但未核验时继续阻断取消。

M4-3 验收不得写成已完成接单／实发核验。

---

## 11. 与订单回收、冻结、受控取消的衔接

1. 订单已回收：禁止新的最终完成路径上的清单生成；已是 50 的补齐同样禁止。审批中的单继续按 BR-26 暂停，不会在回收期间新到 50。
2. 手动冻结：50 可冻结。冻结中的 50 禁止补齐生成；已生成清单保持只读。冻结不释放占量。
3. 受控取消：仍仅指定启用 `admin_id=1`；冻结中的 50 仍允许取消；订单已回收的 50 仍允许取消（与生成资格不同）。取消后清单作废，抄送保留只读。
4. 恢复订单、解除冻结：不自动生成、不自动补齐、不自动通知。
5. 已取消不随订单恢复，占量不恢复。
6. 申请回收仍只收纳已删除的 0／20／40。50／60 不进回收站。

---

## 12. DDL 草案及执行顺序

**本阶段不执行以下 SQL。** 供用户评审。兼容 MySQL 5.7，表选项与现有发货表一致使用 `utf8mb4`。

### 12.1 抄送表调整

```sql
-- 草案：执行前备份。当前 0 行。
ALTER TABLE `crm_shipping_cc`
  ADD COLUMN `approval_round` int(11) NOT NULL DEFAULT '1' COMMENT '抄送所属审批轮次' AFTER `shipping_apply_id`,
  DROP INDEX `uniq_apply_user_type`,
  ADD UNIQUE KEY `uniq_apply_round_user_type` (`shipping_apply_id`,`approval_round`,`user_id`,`cc_type`),
  ADD KEY `idx_apply_round` (`shipping_apply_id`,`approval_round`);
```

### 12.2 提交快照补齐抄送开关（若确认 Q4）

```sql
ALTER TABLE `crm_shipping_apply`
  ADD COLUMN `cc_super_admin` tinyint(1) DEFAULT NULL COMMENT '提交时是否抄送超级管理员：1是 0否，历史可空',
  ADD COLUMN `cc_team_leader` tinyint(1) DEFAULT NULL COMMENT '提交时是否抄送销售主管：1是 0否，历史可空';
```

轮次快照 schema 需同步增加这两键，仅影响**之后**的新提交；不回写旧 JSON。

### 12.3 厂家清单主表／明细

```sql
CREATE TABLE `crm_shipping_factory_bill` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `bill_no` varchar(40) NOT NULL COMMENT '厂家清单编号',
  `shipping_apply_id` int(11) NOT NULL,
  `apply_no` varchar(50) NOT NULL DEFAULT '',
  `approval_round` int(11) NOT NULL,
  `order_id` int(11) NOT NULL,
  `factory_id` int(11) NOT NULL,
  `factory_name` varchar(200) NOT NULL DEFAULT '',
  `receiver_name` varchar(100) NOT NULL DEFAULT '',
  `receiver_phone` varchar(100) NOT NULL DEFAULT '',
  `receiver_address` varchar(500) NOT NULL DEFAULT '',
  `shipping_date` date DEFAULT NULL,
  `shipping_method` varchar(100) NOT NULL DEFAULT '',
  `shipping_remark` varchar(1000) NOT NULL DEFAULT '',
  `item_count` int(11) NOT NULL DEFAULT '0',
  `purchase_amount_total` decimal(12,2) NOT NULL DEFAULT '0.00',
  `bill_status` tinyint(2) NOT NULL DEFAULT '10' COMMENT '10已生成有效 60已作废',
  `generated_by` int(11) NOT NULL,
  `generated_at` datetime NOT NULL,
  `voided_by` int(11) DEFAULT NULL,
  `voided_at` datetime DEFAULT NULL,
  `void_reason` varchar(500) NOT NULL DEFAULT '',
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` datetime DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uniq_bill_no` (`bill_no`),
  UNIQUE KEY `uniq_apply_round_factory` (`shipping_apply_id`,`approval_round`,`factory_id`),
  KEY `idx_apply_status` (`shipping_apply_id`,`bill_status`),
  KEY `idx_factory_id` (`factory_id`),
  KEY `idx_order_id` (`order_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='发货厂家清单主表';

CREATE TABLE `crm_shipping_factory_bill_item` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `factory_bill_id` int(11) NOT NULL,
  `shipping_apply_id` int(11) NOT NULL,
  `shipping_apply_item_id` int(11) NOT NULL,
  `order_item_id` int(11) NOT NULL,
  `apply_line_no` int(11) NOT NULL DEFAULT '1',
  `product_name` varchar(200) NOT NULL DEFAULT '',
  `spec_model` varchar(200) DEFAULT NULL,
  `unit` varchar(50) DEFAULT NULL,
  `apply_qty` int(11) NOT NULL DEFAULT '0',
  `purchase_unit_price` decimal(12,2) NOT NULL DEFAULT '0.00',
  `purchase_amount` decimal(12,2) NOT NULL DEFAULT '0.00',
  `remark` varchar(500) NOT NULL DEFAULT '',
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uniq_bill_apply_item` (`factory_bill_id`,`shipping_apply_item_id`),
  KEY `idx_apply_item_id` (`shipping_apply_item_id`),
  KEY `idx_shipping_apply_id` (`shipping_apply_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='发货厂家清单明细';
```

不建接单表、实发表、厂家账号表。

### 12.4 执行顺序与回退限制

推荐顺序：

1. 用户确认本报告待确认项。
2. 先执行 **抄送表 ALTER**（不影响当前取消闸门）。
3. 再执行厂家清单两表 CREATE。**从此刻起直到取消核验代码上线，受控取消会被结构闸门阻断。**
4. 再实施并发布：审批同事务生成、取消核验与作废、补齐入口、只读查看。
5. 本地验证取消恢复、生成、补齐后，再考虑线上。

回退：

- 若仅加了空清单表且尚未生成数据，可在确认取消代码仍识别「表存在即阻断」的前提下评估删表；删表会让首期取消重新可用，但须再次只读确认无残留。
- 一旦已有清单或抄送数据，禁止物理删除历史；回退代码时取消闸门必须继续 fail-closed。
- 不在业务库做事务回滚式写测试。

`crm_shipping_cc` 若已产生跨轮次数据，再改唯一键会更困难，故应在抄送业务上线前完成轮次字段。

---

## 13. 建议实施子步骤和预计文件

保留里程碑名称 **M4-3**，内部建议拆步，均不纳入 M5 登录接单。

| 子步骤 | 交付 | 依赖 | 验收要点 |
|---|---|---|---|
| M4-3-0 确认 | 用户确认第 14 章问题 | 本报告 | 书面确认推荐项或替代项 |
| M4-3-1 结构 | 用户手工执行已确认 DDL | 3-0 | 只读复核字段与唯一键；记录取消是否进入闸门阻断 |
| M4-3-2 生成核心 | 审批同事务写抄送＋全部清单；锁序升级；幂等完整性 | 3-1 | 两路线、多厂家、重复审批、回滚 |
| M4-3-3 取消升级 | 锁全部清单、作废、审计；去掉「仅因表存在而拒绝」但保留未集成模块阻断 | 3-2 同批或紧随 | 建表后取消从阻断恢复为真实核验 |
| M4-3-4 补齐 | 指定 admin 单笔补齐 | 3-2 | 历史 9 可补、10 因订单回收拒绝、6 取消拒绝 |
| M4-3-5 阅读入口 | 我的抄送、标记已读、内部清单只读 | 3-2 | 越权、已读隔离、字段白名单 |

预计文件（实施阶段，本阶段不改）：

- `application/admin/service/ShippingApplyService.php`（审批接入、锁序、取消核验）
- 新增 `application/admin/service/ShippingCcService.php`
- 新增 `application/admin/service/ShippingFactoryBillService.php`
- `application/admin/controller/Ship.php`
- `application/admin/view/ship/apply_detail.html` 及新增抄送／清单只读模板
- `application/admin/service/ShippingApplyRoundSnapshotService.php`（若快照增加 cc 开关）
- `application/admin/service/ShippingConfigService.php`（仅当提交快照要带出开关）
- `tests/shipping_apply_cc_bill_test.php`（隔离库）
- 既有 `tests/shipping_apply_cancel_test.php` 等回归（隔离库）

不改 `occupiedStatuses`。不提前做厂家菜单。

---

## 14. 测试及人工验收清单

本阶段只定方案，**未运行**写测试。后续写测试只能使用隔离环境，不得对业务库 `crmneimao` 做事务回滚式写测试。下列各项在未实际执行前一律视为未通过。历史未验项（6-3／6-4 全面验收、M4-2D、COMMIT 故障注入、Linux 路径、F16 等）继续保留。

### 14.1 审批与抄送

- 路线 1：订单金额 9999.99，经理全部通过后 50，抄送总监＋超管＋主管＋财务（按快照与开关）。
- 路线 2：金额 10000.00 必须总监通过后才抄送；不抄送总监本人作为「完成后抄送」。
- 多经理：非最后一人通过不抄送、不生成清单。
- 阈值只使用提交快照；事后改配置阈值不改变旧单路线与抄送名单时点。
- 无主管：跳过主管，其余照常。
- 财务快照缺失：不静默完成。
- 同一人多角色：多行或确认后的去重方案，角色来源可追溯。
- 申请人在收件名单中：按确认方案处理。
- 抄送列表仅本人；伪造他人 `cc_id` 已读被拒绝。
- 已读后 `read_time` 有值；抄送存在不能显示为「已短信送达」。

### 14.2 清单内容

- 同厂两行 → 一张清单两明细，主键关联申请行。
- 两厂 → 两张清单。
- 同 `order_item_id` 拆行 → 不合并、不丢行。
- 0.00 单价合法；金额 `bccomp` 一致。
- 事后改产品档案名称价格，已生成清单与已通过申请展示不被覆盖。
- 快照与明细不一致则整单失败。

### 14.3 幂等、并发、失败

- 重复点击最终通过：不重复抄送、不重复清单。
- 两请求并发最终通过：一张申请仍只有一套完整结果。
- 故意让第二厂家插入失败：审批状态、抄送、清单全部回滚。
- 旧审批页再次提交已通过任务：幂等返回，且核验清单完整。
- COMMIT 不确定：不自动重试，不重复生成。

### 14.4 冻结、回收、取消

- 冻结中的 50 补齐被拒绝。
- 订单回收后的 `id=10` 类申请补齐／生成被拒绝。
- 恢复订单、解冻不自动生成。
- 已取消不生成。
- 有两张有效清单时取消：两张都作废，占量只释放一次，明细仍在。
- 仅建清单表、未上取消核验代码：取消被闸门拒绝。
- 取消升级后：无接单表时，有效未下发清单允许取消并作废；出现 delivery 表但未集成时仍拒绝。
- 线下确认仍必填，文案不写成系统已核验未发货。

### 14.5 权限反例与回归

- 财务不能凭猜测 ID 打开他人申请的内部全量详情，除非走抄送授权。
- 厂家白名单用例可先做内部函数级反例：响应中不得含销售价、利润、他厂清单（为 M5 预留，本阶段无厂家登录）。
- 回归：冻结／解冻、受控取消、订单联动、申请回收、统一详情采购价脱敏、模板编译。
- 真实登录、多标签刷新：列入人工验收，自动化不替代。

### 14.6 审计

- 生成／补齐／作废审计不截断；超长拒绝并回滚。
- JSON 编码失败拒绝。

---

## 15. 待确认问题（每项给推荐选项）

**Q1. 最终审批与抄送、清单是否同事务？**  
推荐：**是，方案 A**。审批成功即表示抄送与全部厂家清单已落库；页面仍标明未下发、未发货。

**Q2. 审批锁序是否升级为「订单 → 订单产品行 → 申请 → …」？**  
推荐：**升级**。否则与取消锁序相反，存在死锁风险。冻结仍只锁申请。

**Q3. 「超级管理员」抄送对象如何解析？**  
推荐：抄送当前启用的 **`admin_id=1`**，与冻结／取消指定管理员口径一致；不把 `group_id=1` 或用户名 `admin` 的其他账号全部纳入。若配置 `cc_super_admin=0` 则不抄送超管。

**Q4. `cc_super_admin`／`cc_team_leader` 无历史快照时怎么办？**  
推荐：立即为**新提交**补快照。历史 50 补齐时，若开关为空，由指定 admin 在补齐确认页看到将使用的收件名单并填写原因后执行；默认展示当前配置值，但必须人工确认，禁止后台静默套用。

**Q5. 同一人多角色的已读粒度？**  
推荐：保留多行角色来源；该人打开抄送详情时，将其在该申请该轮次下的全部角色行一并标已读。

**Q6. 抄送详情是否开放采购价、销售价？**  
推荐：财务、产品总监（路线 1 抄送）、指定 admin 可看采购价；销售主管可看申请进度与产品数量厂家，**默认不看采购价**；销售价仅申请人与指定 admin 沿用现有详情规则。若业务要求主管核价，再单独放开。

**Q7. 内部查看入口做哪些？**  
推荐 M4-3 最小集：①我的抄送列表与只读详情、标记已读；②统一详情在 50／60 展示「抄送记录／厂家清单」只读区块（按现有详情权限）；③指定 admin 可看全部清单。独立「厂家清单」菜单可放到确认后，不作为厂家入口。

**Q8. 厂家主档已删除或停用时是否仍生成清单？**  
推荐：仍按申请行快照生成，内部标记主档异常，不改派厂家。若希望主档失效则拒绝生成，需明确为更严策略。

**Q9. 订单已回收的历史 50，是否允许只补抄送、不生成清单？**  
推荐：**抄送与清单都不补**。回收期间不推进厂家履约；抄送若被理解为可开始备货，容易误导。订单恢复后由管理员再决定是否补齐。

**Q10. 本阶段是否包含「清单下发」？**  
推荐：**不包含**。生成后状态为已生成未下发。下发时点、是否自动下发，留待与 M5 厂家可见性一并确认。

**Q11. 建厂家表后、代码未上线前，是否接受受控取消暂时不可用？**  
推荐：**接受该保护窗口**，或把 DDL 与取消升级代码放在同一维护窗口。不推荐为了维持取消而关闭结构闸门。

**Q12. 必要收件人（总监／财务／超管）快照无效时，是阻断最终审批，还是允许 50 但标记生成失败？**  
推荐：采用同事务时，**阻断最终审批并回滚**，避免出现 50 却无抄送。提交阶段已允许财务异常不阻断，完成阶段改为必须处理后再通过。若用户希望审批仍能到 50，则必须改用「50 与生成结果分离」并提供管理补齐，且列表要能看出未完成。

---

## 16. 尚未验证事项与实施阻断条件

### 16.1 本阶段未验证

- 未运行任何写测试、浏览器登录验收、COMMIT 故障注入。
- 本地无路线 1 已通过样本、无多厂家拆单样本、无冻结中的 50。
- 无线上库结构复核。
- 无真实并发审批＋生成。
- 历史全面验收项仍未完成，本报告不改写其状态。

### 16.2 进入实施前的阻断

1. 用户未确认第 15 章问题前，不改库、不改代码。
2. 未完成抄送表轮次唯一键调整前，不能上线再次提交后的第二轮抄送。
3. 厂家清单表一旦创建，取消升级代码未发布前，**不得**关闭结构闸门来恢复取消。
4. 不得把 `CANCEL_FULFILLMENT_FULL_CHECK_CONNECTED` 单独改为 true。
5. 不得开启 `ShippingApplyRoundBackfillService::WRITE_CAPABILITY_ENABLED` 作为 50 快照补救。
6. 不得在业务库 `crmneimao` 做写测试。
7. 不得连接线上库或 Redis。
8. 未完成隔离测试与用户确认的人工验收前，不得部署生产，不得把本地 `shipping_submit.enabled=true` 视为生产可开。

### 16.3 本阶段交付核对

本报告是本轮唯一新增文件。原有未提交的说明书修改与同步说明保持不动。完成后停止，等待用户确认，不进入第二阶段。
