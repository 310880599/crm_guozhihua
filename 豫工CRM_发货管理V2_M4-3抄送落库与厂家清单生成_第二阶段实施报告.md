# 豫工CRM 发货管理V2 M4-3 抄送落库与厂家清单生成 第二阶段实施报告

本轮按已确认方案 A 完成代码实施、隔离测试与报告交付。未提交、未推送、未部署，未改线上库，未自动更新主说明书。代码、隔离验证和本报告完成后停止，等待本地验收。

---

## 1. 实际基线、原有改动及本地结构核验

### 1.1 工作区与 Git

| 项 | 实际值 |
|---|---|
| 工作区 | `F:/phpstudy_pro/WWW/guoneizuixinone/final-version-of-crm` |
| Git 根 | `F:/phpstudy_pro/WWW/guoneizuixinone/final-version-of-crm` |
| 分支 | `master` |
| HEAD | `faaa71bfb1b18652da50dac0b429e9b090b98427` |
| 最近提交 | `faaa71b 内贸CRM：完成管理员受控取消及履约路径探测补修，本地初步验收通过` |

最近已知基线与实际 HEAD 一致。本轮未执行 `git add` / `commit` / `push`。

### 1.2 实施开始前已存在、本轮保留的改动

- 已修改：`豫工CRM_发货管理V2_开发执行与验收说明书.md`（本轮未改写）
- 未跟踪：`docs/豫工CRM_发货管理V2_受控取消与路径探测补修成果同步说明.md`
- 未跟踪：`豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第一阶段只读分析报告.md`

上述文件均保留。

### 1.3 本地业务库只读结构核验

连接本地 `127.0.0.1:3306 / crmneimao`，只执行 `SHOW CREATE TABLE` / `SHOW COLUMNS` / `SELECT`。未执行 DDL，未写业务数据。

`crm_shipping_cc`：

- 已有 `approval_round INT NOT NULL DEFAULT 1`
- 唯一键 `uniq_apply_round_user_type (shipping_apply_id, approval_round, user_id, cc_type)`
- 索引 `idx_apply_round (shipping_apply_id, approval_round)`
- 引擎 InnoDB，字符集 utf8mb4
- 实施前行数 0，实施后仍为 0

`crm_shipping_apply`：

- `cc_super_admin TINYINT(1) NULL DEFAULT NULL`
- `cc_team_leader TINYINT(1) NULL DEFAULT NULL`

`crm_shipping_factory_bill`：

- `purchase_amount_total DECIMAL(18,2)`，与用户已执行 SQL 一致
- 行采购单价、行金额字段在明细表，主表无 `issued_at`、接单或实发字段
- `bill_status` 默认 10
- 唯一键 `uniq_bill_no(bill_no)`、`uniq_apply_round_factory(shipping_apply_id, approval_round, factory_id)`
- 实施前后行数均为 0

`crm_shipping_factory_bill_item`：

- `purchase_unit_price` / `purchase_amount` 为 `DECIMAL(12,2)`
- 唯一键 `uniq_bill_apply_item(factory_bill_id, shipping_apply_item_id)`
- 实施前后行数均为 0

代码按上述已执行结构实现。厂家主档失效不落库新字段，只读详情按当前主档状态提示。

历史样本（开关均为 NULL，本轮未自动补齐）：

| id | 申请编号 | 状态 | 轮次 | 开关 | 订单 |
|---|---|---|---|---|---|
| 6 | FH202611180002 | 60 | 1 | NULL | 未回收 |
| 9 | FH202611250001 | 50 | 2 | NULL | 正常 |
| 10 | FH202611260001 | 50 | 1 | NULL | 已回收 |
| 12 | FH202612280001 | 30 | 2 | NULL | 正常 |

结构满足本轮正确性要求，无缺失需阻断项。

---

## 2. 已确认规则的实现位置

| 规则 | 实现位置 |
|---|---|
| 提交/再提交写入抄送开关快照 | `ShippingApplyService` 正式提交与 `resubmitRejectedApply`；`parseRequiredCcSwitch` 读取真实配置 |
| 快照 schema v2 与 v1 兼容 | `ShippingApplyRoundSnapshotService`：`SNAPSHOT_SCHEMA_VERSION=2`，`HEADER_KEYS_V1` / `HEADER_KEYS` |
| 最终审批同事务落库 | `ShippingApplyService::executeDecideApplyInTransaction` 在 `after_status=50` 后调用 `persistM43ArtifactsInCurrentTx` |
| 中间通过/进入总监/驳回不生成 | 仅 `decision=approve` 且 `after_status=50` 触发 |
| 抄送集合解析与落库 | `ShippingCcService` |
| 厂家清单生成、核验、只读、作废 | `ShippingFactoryBillService` |
| 开关/对象补充确认 | `Ship::previewCcSwitch` 等 + `ShippingCcService::saveSwitchConfirm` / `saveRecipientConfirm` |
| 历史 50 单笔补齐 | `ShippingApplyService::previewBackfillCcBill` / `backfillCcBill` |
| 我的抄送、详情、已读 | `Ship::myCc` / `ccDetail` / `markCcRead` |
| 内部清单查看 | `Ship::factoryBillList` / `factoryBillDetail` |
| 取消资格升级与清单作废 | `probeCancelFulfillmentStructure`、`lockCancelFactoryBills`、`voidCancelFactoryBills` |
| 审批重放不借机生成 | `attachM43ReplayState` |
| 历史快照补存写能力保持关闭 | `ShippingApplyRoundBackfillService::WRITE_CAPABILITY_ENABLED = false` |

事务所有者：

- 最终审批：`ShippingApplyService` 开启/提交审批事务；`ShippingCcService` / `ShippingFactoryBillService` 只在当前事务内写库
- 历史补齐：`backfillCcBill` 自行开启事务后调用同一 `persistM43ArtifactsInCurrentTx`
- 取消：取消事务内作废清单
- 已读：`markMyCcRead` 独立事务，只改本人抄送行

子 Service 不提交外层事务，事务内不发送外部通知。

---

## 3. 新旧快照兼容及补充确认方案

### 3.1 新提交与再次提交

正式提交、失败后再提交均读取当前 `cc_super_admin` / `cc_team_leader`，只接受 0/1，写入主表和该轮 schema v2 快照。关闭开关的隔离用例已验证不会写死为 1。

### 3.2 旧快照

- schema v1 不含两个开关字段，哈希仍按 v1 键序核验
- 禁止改写旧 JSON、旧哈希或伪造旧提交证据
- NULL 不按当前配置解释为开启或关闭
- 历史补存构建路径：主表开关为 NULL 时仍按 schema v1；写能力常量保持 false，本轮未启用

### 3.3 补充确认

仅当前启用的指定管理员 `admin_id=1`，独立 POST、CSRF、原因、二次确认。

1. **开关补充确认**：适用于 10/30/50 且该轮快照缺少开关。预览展示原快照值、当前配置对照、拟采用值和收件名单。确认结果写入 `crm_shipping_approval_log.action=cc_switch_confirm`，JSON 绑定 `apply_id`、`approval_round`、`snapshot_id`、`payload_hash`。
2. **对象补充确认**：必要总监/财务/应抄送超管缺失、不存在或停用时使用。拟采用对象须存在且启用；超管必须为 `admin_id=1`。校验口径与现有 `ShippingConfigService::validateSelectableAdmin` 一致：账号存在、用户名非空、启用。确认结果写入 `cc_recipient_confirm`。

使用时再次核验证据仍对应当前申请、当前轮次、当前快照 ID 与哈希。旧轮次确认不能套到新轮次。补充确认不改审批任务、审批路线或历史审批人，不授予代审批权。

未经有效确认：新的最终审批失败并整体回滚；历史 50 补齐失败并保持 50，不部分生成。

本地历史申请 9、10、12 的开关仍为 NULL。验收时需先由指定管理员确认，再补齐或继续审批。申请 10 订单已回收，不能生成或补齐。

---

## 4. 完整权限矩阵及可访问页面入口

服务端按实际身份与授权计算，不信任客户端角色。

### 4.1 角色 × 能力

| 主体 | 我的抄送列表 | 抄送详情 | 标记已读 | 采购价 | 销售价/利润/提成 | 内部清单 | 审批/编辑/取消/冻结 |
|---|---|---|---|---|---|---|---|
| 该轮抄送财务 | 仅本人 | 可看 | 仅本人 | 可看 | 不因抄送获得 | 可看该申请清单 | 不因抄送获得 |
| 路线1抄送总监 | 仅本人 | 可看 | 仅本人 | 可看 | 不因抄送获得 | 可看该申请清单 | 不因抄送获得 |
| 指定 admin_id=1 且为超管抄送收件人 | 仅本人 | 可看 | 仅本人行 | 可看 | 指定管理员原详情权限保持 | 可看 | 仍走原取消/冻结规则 |
| 抄送主管 | 仅本人 | 可看 | 仅本人 | 默认不可看 | 不因抄送获得 | 可看但默认隐藏采购价 | 不因抄送获得 |
| 原有合法详情主体（申请人、指定管理员等） | 非收件人则列表为空 | 指定管理员可按 apply_id 看；其他人须为收件人 | 非收件人不能标记 | 仍走原详情权限 | 仍走原详情权限 | 原详情可见或指定管理员 | 原规则不变 |
| 非收件人 | 不可见他人记录 | 猜测 `cc_id`/`apply_id`/`bill_id` 拒绝 | 拒绝 | 拒绝 | 拒绝 | 拒绝 | 无新增 |

补充：

- 原统一详情与价格权限未因本轮全局扩大或收紧
- 多角色按服务端有效授权合并：任一财务/路线1总监/指定超管抄送身份可看采购价
- 抄送详情与清单详情经 `Ship::maskShippingOutput` 走原手机号、客户名数字保护
- 清单字段由 `filterBillForInternalView` 服务端白名单输出，不用 CSS 隐藏
- 冻结、订单回收、取消后，已有抄送和清单仍可按权限只读追溯
- 页面明确“已生成，未下发”，不声称已接单或已实发
- 抄送记录不代表短信、微信或邮件已送达

### 4.2 已交付入口

| 入口 | 路由 | 说明 |
|---|---|---|
| 我的抄送 | `Ship/myCc` | 我的申请、全部申请页提供链接；列表仅当前登录人，按申请+轮次聚合 |
| 抄送详情 | `Ship/ccDetail` | GET 只读，不写已读 |
| 本人已读 | `Ship/markCcRead` | 仅 POST + `ship_cc_read_csrf` |
| 厂家清单列表 | `Ship/factoryBillList` | GET/POST 仅指定管理员 |
| 厂家清单详情 | `Ship/factoryBillDetail` | 收件人、原详情主体或指定管理员 |
| 申请详情卡片 | `Ship/applyDetail` | 抄送与厂家清单卡片；指定管理员可见补充确认/补齐按钮 |
| 开关预览/确认 | `Ship/previewCcSwitch` / `Ship/confirmCcSwitch` | 指定管理员，写操作 POST+CSRF+二次确认 |
| 对象预览/确认 | `Ship/previewCcRecipient` / `Ship/confirmCcRecipient` | 同上 |
| 补齐预览/执行 | `Ship/previewBackfillCcBill` / `Ship/backfillCcBill` | 同上 |

未改 `auth_rule` / `auth_group`。当前框架对未登记 `href` 的已登录访问不在 Common 层拦截，业务权限由 Service 执行。

---

## 5. 同事务、锁序、幂等及历史重放行为

### 5.1 方案 A 事务顺序

最终审批同一事务：

1. 更新任务及申请到 50
2. 写审批审计
3. 写完整抄送集合
4. 写全部厂家清单及明细
5. 核验完整性
6. 写生成审计 `generate_cc_bill`
7. 提交

任一步失败整体回滚，申请保持审批前状态。生成不新增占量，不改原订单及申请明细。路线、阈值、总监、财务、主管均取该轮提交快照及合法补充确认，不按当前配置重算历史路线。

### 5.2 实际锁序

| 操作 | 锁序 |
|---|---|
| 审批 / 最终生成 | 订单 → 订单产品行（ID 升序）→ 申请 → 本轮审批任务 → 申请明细（ID 升序）→ 该轮抄送行 → 该申请厂家清单及明细（ID 升序） |
| 历史补齐 | 订单 → 订单产品行 → 申请 → 申请明细 → 抄送 → 清单 |
| 取消 | 订单 → 订单产品行 → 申请 → 管理员行 → 申请明细 → 该申请全部清单及明细（ID 升序） |
| 冻结 / 解冻 | 仍只锁申请，不引入申请→订单反向锁 |
| 已读 | 只锁本人该申请该轮次抄送行 |
| 订单回收 | 仍按订单模块既有顺序先锁订单 |

锁内重校：订单存在且审核通过未回收（生成/补齐）、申请未删除未冻结、轮次与状态合法、快照与明细一致、操作人权限、已取消不得再生成。已回收订单仍可按原规则取消，但不能生成或补齐。

### 5.3 幂等与重放

幂等核验比较应有抄送角色/收件人集合、应有厂家集合、每张清单明细主键、数量、金额及来源。只看到一张主表不算完成。多厂家任一失败全回滚。唯一键与事务双重防重，不用未加锁 `MAX+1`。

旧审批请求重放：

- 只返回经严格证据确认的历史审批结果
- 不借重放生成、补齐或发送
- 申请后来取消时返回当前 60，不复活，不把合法作废清单当成缺失重建
- 旧版本审批成功但尚未生成的历史 50，标记需受控补齐，不伪装 M4-3 已完成
- COMMIT 不确定不自动重试；证据不足返回待确认

清单编号：`QD + apply_no + R + round + F + factory_id`。当前申请编号为 `FH`+日期+4 位序号，常规长度远小于 40；超过 40 明确拒绝。

---

## 6. 历史单笔补齐及异常拒绝策略

仅启用中的 `admin_id=1`，独立 POST、CSRF、原因、二次确认。先预览申请、轮次、收件人、厂家及预计生成内容。

禁止：发布后自动扫库、打开详情自动生成、恢复订单或解冻自动补齐、批量静默处理、开启历史快照补存写能力。

允许条件：订单正常、申请 50、未删除、未冻结、快照完整、必要补充确认有效。

| 已有结果 | 处理 |
|---|---|
| 完整且一致 | 幂等返回，不重置已读，不重写清单 |
| 部分且一致 | 只补缺失并核验完整集合 |
| 冲突、作废异常、快照缺失、轮次或明细不一致 | 拒绝，不覆盖、不补造证据 |
| 已取消 | 拒绝 |
| 订单回收、冻结 | 拒绝 |

本地申请 9 符合“历史 50、订单正常、开关 NULL”，验收时需先确认开关再单笔补齐。申请 10 订单已回收，应拒绝补齐。

---

## 7. 取消资格升级和清单作废

厂家清单两表及 `ShippingFactoryBillService` 已识别为本阶段已支持结构。探测结果：

- 两表齐全且作废服务存在：`scope=m43_generated_unissued_bills`，允许按 M4-3 取消
- 仅部分 M4-3 表或模块、路径失败、未知结构：拒绝
- 未来接单/实发表或模块出现但资格检查未接入：继续阻断
- `CANCEL_FULFILLMENT_FULL_CHECK_CONNECTED` 保持 false，不假装完成 M5/M6 真实履约检查

取消事务锁定该申请全部关联清单，按稳定 ID 处理。无清单的历史 50 仍可按原条件取消。有效未下发清单允许取消，并在同事务全部改为 60。未知状态、关系冲突拒绝。历史作废清单保留，不删除。申请 60、清单 60、冻结信息清理、版本递增、取消审计原子一致。清单作废不再次释放数量。继续要求线下未履约人工确认。审计保存作废数量摘要，不写无限增长的清单编号列表。已取消禁止任何新生成及补齐。

---

## 8. 实际文件清单

### 8.1 本轮新增

- `application/admin/service/ShippingCcService.php`
- `application/admin/service/ShippingFactoryBillService.php`
- `application/admin/view/ship/my_cc.html`
- `application/admin/view/ship/cc_detail.html`
- `application/admin/view/ship/factory_bill_list.html`
- `application/admin/view/ship/factory_bill_detail.html`
- `tests/shipping_apply_cc_bill_test.php`
- `豫工CRM_发货管理V2_M4-3抄送落库与厂家清单生成_第二阶段实施报告.md`

### 8.2 本轮修改

- `application/admin/service/ShippingApplyService.php`
- `application/admin/service/ShippingApplyRoundSnapshotService.php`
- `application/admin/controller/Ship.php`
- `application/admin/view/ship/apply_detail.html`
- `application/admin/view/ship/my_ship.html`
- `application/admin/view/ship/all_ship.html`
- `tests/shipping_apply_cancel_test.php`：厂家表建成后的探测口径、未来履约表探测改用临时表，避免误删真实清单表
- `tests/shipping_apply_freeze_test.php`、`tests/shipping_apply_recycle_test.php`、`tests/shipping_order_recycle_linkage_test.php`：最终通过夹具补财务抄送与开关，避免回归被必要收件人校验误伤

### 8.3 本轮未改

- 主说明书
- 第一阶段分析报告
- 取消同步说明
- `auth_rule` / `auth_group`
- `ShippingApplyRoundBackfillService` 写能力

---

## 9. 测试、基线失败、未测项及人工验收

写入、并发和异常测试只在独立隔离库执行：`127.0.0.1:33918`，库名 `crm_ship_recycle_iso`，标记 `zz_isolated_test_marker=crm_ship_recycle_iso`。未对业务库做写测试。未改 Redis 业务键、Session 业务数据或异步任务。

### 9.1 本轮实际执行结果

| 套件 | 环境 | 结果 |
|---|---|---|
| `php tests/shipping_apply_cc_bill_test.php` | 未设隔离端口 | PASS=54 FAIL=0 SKIP=1（S15 L14 T25；跳过 DB） |
| 同上 | `CRM_SHIP_ISO_PORT=33918` | PASS=139 FAIL=0 SKIP=0（S15 L14 T25 D85） |
| `tests/shipping_apply_cancel_test.php` | 未设隔离端口 | PASS=110 FAIL=0 SKIP=1 |
| 同上 | 隔离 33918 | PASS=189 FAIL=0 SKIP=0 |
| `tests/shipping_apply_freeze_test.php` | 隔离 33918 | PASS=183 FAIL=0 SKIP=0 |
| `tests/shipping_apply_recycle_test.php` | 隔离 33918 | PASS=627 FAIL=0 SKIP=0 |
| `tests/shipping_order_recycle_linkage_test.php` | 隔离 33918 | PASS=305 FAIL=0 SKIP=0 |

`php -l` 已覆盖本轮 PHP 源码、控制器及上述测试文件，均无语法错误。`git diff --check` 无输出，退出码 0。

本轮开始前未先对这 5 个套件做修改前全量基线复跑。取消测试在厂家表建成后，无隔离库探测会落到真实本地结构并返回 M4-3 允许范围；测试断言已改为接受“探测失败 / 首期范围 / 已接入的 M4-3 作废范围”。除此之外，本轮回归未见新增失败。

### 9.2 证据类型

- 静态：源码关键字、常量关闭、模板源码声明
- 纯逻辑：NULL 开关、权限默认值、清单编号、作废资格、审计容量、零价
- Mock/控制器替身：抄送详情调度、脱敏调用
- 真实隔离 DB：提交、审批、生成、补齐、取消、冻结拒绝、回收拒绝
- 并发：worker 持锁文件协调，覆盖审批后冻结、取消后补齐、回收先于审批、审批先于回收、冻结先于审批、取消与旧审批重放
- 模板：ThinkPHP 真实引擎编译及生成 PHP `php -l`
- 浏览器：本轮未使用真实浏览器登录点击

### 9.3 未测项

- 真实浏览器页面交互与菜单可见性
- 生产/线上库与线上 Redis
- 厂家登录、下发、接单、实发
- 合计刚好触及 `DECIMAL(18,2)` 上限的超大数量组合（代码有定点上限拒绝，隔离用例覆盖了行金额超 `DECIMAL(12,2)`）
- 业务库历史 50 实单补齐（保护业务数据，留给本地验收）

### 9.4 人工验收步骤

1. 使用 `admin_id=1` 登录，打开“我的申请 / 全部申请”，确认可见“我的抄送”；全部申请另有“厂家清单”。
2. 新建低于阈值申请，确认主表与快照写入当前开关，待审阶段无抄送和清单。
3. 最终通过后，确认状态 50，抄送按路线落库，清单状态为“已生成，未下发”。
4. 用财务账号打开“我的抄送”和详情，确认可见采购价；打开详情后仍为未读；POST 标记已读后再打开，已读时间不变。
5. 用主管账号确认默认看不到采购价；用无关账号猜测详情地址应被拒绝。
6. 打开申请 9 详情，先做开关补充确认并预览收件人，再单笔补齐。确认不改写原快照哈希。
7. 打开申请 12（待总监、开关 NULL），确认未补充确认前总监最终通过失败；确认后再通过并生成。
8. 打开申请 10，确认因订单已回收不能补齐；如需取消，应按原取消规则可取消。
9. 对一笔新生成的 50 执行取消，确认清单全部作废、占量只释放一次、详情仍可只读追溯。
10. 确认全部申请默认列表、重置按钮、原冻结/取消入口仍可用。
11. 确认页面文案不出现已下发、已接单、已实发或外部消息已送达。

---

## 10. 菜单如需手动配置的准确路由和权限建议

本轮未写菜单数据。页面已提供受权限保护入口。若需独立侧栏，建议手动配置：

| 建议标题 | href | 建议可见角色 | 服务端实际控制 |
|---|---|---|---|
| 我的抄送 | `Ship/myCc` | 财务、总监、主管、指定管理员及其他可能被抄送账号 | 列表只返回当前登录人记录 |
| 厂家清单 | `Ship/factoryBillList` | 仅指定管理员 | GET 页面与列表接口均校验指定管理员 |

不要把 `Ship/markCcRead`、补充确认、补齐接口配成可绕过 CSRF 的菜单写入口。详情页 `Ship/ccDetail`、`Ship/factoryBillDetail` 建议不单独做侧栏，由列表进入。

---

## 11. 发布顺序、取消不可用窗口及回退限制

建议顺序：

1. 确认目标库已具备本报告第 1.3 节结构（本地与用户所述线上结构已手工完成）
2. 发布本轮代码与模板
3. 指定管理员处理历史 NULL 开关申请，再按需单笔补齐历史 50
4. 如需侧栏，再手动加菜单

取消不可用窗口：

- 若先发代码、库中尚无两张厂家清单表：取消探测会因 M4-3 结构不完整而拒绝，取消暂时不可用
- 当前本地结构已齐全，发布代码后取消应进入 M4-3 作废范围
- 未来若单独建接单/实发表或模块而未接入资格检查，取消会再次拒绝

回退限制：

- 仅回退代码、保留新表：新最终审批不再生成抄送/清单，但已生成数据仍在库中
- 回退后旧代码不认识清单作废，若已有清单，取消可能因未知履约结构被拒绝
- 不能靠删除已作废清单或改写旧快照回退
- 已落库抄送的已读状态无法靠回退代码恢复到“未生成”

---

## 12. 本轮未实现的下发、接单、实发和外部通知

未开发：厂家登录、清单下发、接单、实发、短信、微信、邮件、对账、退款、库存冲销。未增加 `issued_at`、接单状态或实发字段。未发送任何外部消息。清单 10 只表示已生成有效未下发，60 只表示已作废。

---

## 13. 业务数据及 Redis 保护

- 本地业务库仅只读核验结构与历史样本
- 实施后 `crm_shipping_cc`、`crm_shipping_factory_bill`、`crm_shipping_factory_bill_item` 行数仍为 0
- 历史申请 6/9/10/12 的 NULL 开关未被自动改写
- 隔离测试只写 `crm_ship_recycle_iso`
- 未连接线上数据库或 Redis
- 未修改 Redis 业务键、业务 Session 或异步任务
- 诊断日志失败不覆盖业务结果；业务事务内审计失败一起回滚

---

## 14. git diff 摘要、git diff --check 及 git status

### 14.1 `git diff --stat`（已跟踪文件）

```
 application/admin/controller/Ship.php              | 245 ++++++++
 .../service/ShippingApplyRoundSnapshotService.php  | 185 +++++-
 application/admin/service/ShippingApplyService.php | 649 ++++++++++++++++++++-
 application/admin/view/ship/all_ship.html          |   4 +
 application/admin/view/ship/apply_detail.html      | 124 ++++
 application/admin/view/ship/my_ship.html           |   3 +
 tests/shipping_apply_cancel_test.php               |  29 +-
 tests/shipping_apply_freeze_test.php               |   3 +
 tests/shipping_apply_recycle_test.php              |   3 +
 tests/shipping_order_recycle_linkage_test.php      |   4 +
 豫工CRM_发货管理V2_开发执行与验收说明书.md         | 290 ++++++---
 11 files changed, 1411 insertions(+), 128 deletions(-)
```

说明书 diff 为实施前已有改动，本轮未编辑该文件。新增 Service、模板、专项测试和本报告为未跟踪文件，不计入上述 `--stat`。

### 14.2 `git diff --check`

无输出，退出码 0。

### 14.3 交付时预期 `git status`

已修改：控制器、两个 Service、三个申请页面、四个既有测试、原已修改说明书。  
未跟踪：两个新 Service、四个新模板、专项测试、原已有同步说明与第一阶段报告，以及本第二阶段实施报告。

本轮到此停止，等待本地验收。不提交、不推送、不部署、不自动更新主说明书。
