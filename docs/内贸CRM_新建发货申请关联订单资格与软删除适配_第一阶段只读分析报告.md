# 内贸CRM 新建发货申请关联订单资格与软删除适配——第一阶段只读分析报告

> 本阶段只做只读分析。未修改 PHP / HTML / JS / CSS / 配置 / 测试文件；未修改数据库结构、索引或业务数据；未修改 Redis / Session；未执行保存、提交、审核、删除等写接口；未提交、推送、回退或部署代码。本文件是本阶段唯一新增交付物。

---

## 1. 工作区、Git 分支、完整 HEAD 及分析前后 git status

| 项 | 结果 |
|---|---|
| 预期工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 当前 Git 分支 | `master` |
| 完整 HEAD | `30e230ee119f4cd5f3aeb17c9a28465ea7479208` |
| 最近一次提交说明 | `内贸CRM：供应链产品排行新增单数，支持单数排序并同步Excel导出` |
| 提交时间 | `2026-12-26 14:56:47 +0800` |
| 跟踪远程 | `github3/master`（分析开始时 `Your branch is up to date`） |
| 分析前 git status | `nothing to commit, working tree clean` |
| 分析后 git status | 仅新增未跟踪文件 `内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md`；无已修改的既有文件 |

分析基线以当前实际 HEAD `30e230ee119f4cd5f3aeb17c9a28465ea7479208` 为准。历史报告仅作线索，结论均回到当前源码与本地库复核。

---

## 2. 是否确认为内贸版及本地环境

| 核查项 | 证据 | 结论 |
|---|---|---|
| 内贸版标识 | `application/admin/controller/Common.php` 第 13–18 行 `ORG` 含 `豫工`；近期提交说明均以“内贸CRM”开头 | 确认为内贸版 CRM |
| 本地数据库配置 | `config/database.php`：`hostname=127.0.0.1`，`database=crmneimao`，`hostport=3306` | 本地库，库名 `crmneimao` |
| 实际连接核验 | 只读 `SELECT DATABASE(), @@hostname, @@port, @@version` | 库=`crmneimao`，主机名=`HK2202`，端口=`3306`，版本=`5.7.26` |
| 隔离级别 | `@@tx_isolation=REPEATABLE-READ` | InnoDB 默认隔离级别 |
| 线上库 | 配置指向本机，本次只连 `127.0.0.1` | 未连接线上数据库 |
| 调试模式 | `config/app.php` `app_debug=true` | 本地环境特征 |

未在报告中输出数据库密码、Redis 密码或完整手机号。

---

## 3. 实际页面、接口、Controller、Service、Model 及文件行号

### 3.1 菜单到页面

菜单数据来自本地 `auth_rule`（`menustatus=1`），由 `Index::index()` 组装：

| 菜单 | href | auth_rule.id | 页面 |
|---|---|---|---|
| 发货管理 | `Ship` | 372 | 父菜单 |
| 新建发货申请 | `Ship/createShip` | 373 | `application/admin/view/ship/create_ship.html` |
| 草稿箱 | `Ship/draftShip` | 377 | `application/admin/view/ship/draft_ship.html`，编辑跳转 `Ship/createShip?id=` |
| 我的发货申请 | `Ship/myShip` | 374 | 列表 → `Ship/applyDetail` |
| 待我审核 | `Ship/pendingShip` | 375 | 列表 → `Ship/applyDetail` |
| 审核失败 | `Ship/failedShip` | 376 | 列表 → 详情 / `Ship/editRejectedShip` |
| 全部发货申请 | `Ship/allShip` | 378 | 指定 admin 只读列表 |

菜单装配：`application/admin/controller/Index.php` 第 30–69 行。  
登录与节点权限：`application/admin/controller/Common.php` 第 38–68 行。

### 3.2 生产有效入口（排除备份副本）

| 层级 | 文件 | 作用 |
|---|---|---|
| Controller | `application/admin/controller/Ship.php` | 发货管理 HTTP 入口 |
| Service | `application/admin/service/ShippingApplyService.php` | 选单、详情、草稿、提交、驳回编辑、再次提交、历史详情 |
| Model | `application/admin/model/ShippingApply.php`、`ShippingApplyItem.php` | 表映射，无资格查询逻辑 |
| 软删除协调 | `application/admin/service/OrderRecycleService.php` | 审核通过订单软删除 / 恢复 |
| 脱敏 | `application/admin/service/PhonePrivacyService.php` | 发货客户名称数字脱敏、电话脱敏 |
| 前端 | `application/admin/view/ship/create_ship.html` | 选择订单弹窗、保存草稿、正式提交 |

非运行备份：仓库内存在若干 `*备份*` 视图及 `application/admin/controller/Order - 最重要的一次备份副本.php`，不被 `Ship` 路由调度。`Client::submitApply` 是成交客户申请，不是发货申请。

当前源码中 `searchOrdersForApply` / `validateOrderForApply` 的资格条件已在当前 HEAD 落地；旧报告中“尚未加 `is_deleted`”的描述不适用于本基线。

---

## 4. 完整调用链与查询条件

### 4.1 新建发货申请主链

```
菜单 发货管理 → 新建发货申请
  GET  Ship/createShip
    → Ship.php:112-171
    → fetch ship/create_ship.html

点击「选择订单」
  弹窗默认列表 / 关键词 / 分页
    POST Ship/createShip  op=search_orders
      → Ship.php:121-122
      → ShippingApplyService::searchOrdersForApply() 190-248
      → SQL: crm_client_order o
           WHERE o.check_status=2
             AND o.is_deleted=0
             [非超管: o.pr_user_id=aid OR o.at_user_id=aid]
             [keyword: order_no / cname / pr_user LIKE]
           COUNT 与 SELECT 共用同一 query clone
           ORDER BY o.order_time DESC, o.id DESC
           PAGE page/limit(1-100)
      → 返回: id, order_no, cname(已脱敏), pr_user, team_name, money, order_time
      → 前端 table.parseData 使用 res.count / res.data，无二次按状态过滤

选中订单
  POST Ship/createShip  op=get_order_detail  order_id
    → Ship.php:123-125
    → getOrderDetailForApply() 256-363
    → assertOrderAccessible() 1412-1421
         按 id 读取 crm_client_order 全行
         validateOrderForApply() 1429-1447
           is_deleted 必须存在且 =0
           check_status 必须 =2
           非超管必须是 pr_user_id 或 at_user_id
    → 再读 crm_order_item WHERE order_id=?
    → Controller maskShippingOutput() 脱敏客户名/电话
    → 返回 order 基本信息 + items 产品明细 + warnings
    订单基本信息与产品明细共用这一接口，没有单独的产品明细 HTTP 入口。

保存草稿
  POST Ship/createShip  op=save_draft
    → saveDraft() 640-1025
    → 事务内 lock crm_client_order FOR UPDATE
    → validateOrderForApply()
    → 再锁 crm_order_item
    → 校验通过后才 UPDATE/INSERT crm_shipping_apply 与明细

正式提交
  POST Ship/submitApply
    → Ship.php:1174-1286（开关、POST、Session、CSRF、items 结构）
    → submitApply() 5346+
    → 事务内 lockOrderForShippingSubmit() 4201-4217
    → validateOrderForApply() 5765
    → 再次 validateSubmitPayloadForCommit() 3664
    → 校验通过后才写主表、明细、审批任务
```

`create_ship.html` 关键行号：

- 选择订单按钮：232–237
- 弹窗模板：385–398
- `get_order_detail`：1096–1123
- 打开弹窗 / 默认 `search_orders` / 搜索 / 分页：1126–1194
- 保存草稿：1341–1379
- 正式提交 URL：419

### 4.2 列表 SQL 条件（默认 / 搜索 / 分页 / 总数一致）

`searchOrdersForApply()` 第 203–227 行：

1. 先固定 `check_status=2`、`is_deleted=0`
2. 再叠加权限
3. 再叠加关键词
4. `$count = (clone $query)->count('o.id')`
5. 列表 `(clone $query)->...->page($page, $limit)`

默认列表、关键词搜索、分页、总数走同一方法，没有第二条漏过滤查询。前端没有按 `status` 文本或 `check_status` 再筛一遍，资格以后端为准。

资格判断使用 `check_status=2`，未使用文字字段 `status`。本地全部 `check_status=2` 订单的文字 `status` 当前都是 `待审核`，若误用文字状态会把全部审核通过订单排除。

### 4.3 已有草稿链

```
草稿箱 Ship/draftShip
  GET 列表页；POST op=list → listDrafts() 读 crm_shipping_apply 快照
  编辑：Ship/createShip?id={draftId}
    → getDraftForEdit() 371-400
    → 校验草稿 status=0、申请未软删、申请人/超管
    → 再调用 getOrderDetailForApply(order_id)
         因此重开草稿时，关联订单仍须 check_status=2 且 is_deleted=0 且当前用户有权

草稿编辑期间禁止切换关联订单
  前端 create_ship.html:1131-1134
  后端 saveDraft() 720-722：existingApply.order_id 必须等于请求 order_id
  正式提交 submitApply() 5374-5383、5803-5805 同样禁止静默换单
```

### 4.4 审核失败编辑 / 再次提交

```
Ship/editRejectedShip GET
  → getRejectedApplyForEdit() 8044+
  → 再次 getOrderDetailForApply()，同样要求订单当前合格

Ship/saveRejectedApply
  → 锁订单后 validateOrderForApply() 8218
  → 禁止切换关联订单

Ship/resubmitRejectedApply
  → 锁订单后 validateOrderForApply() 8718
  → Controller 丢弃客户端 order_id，以库内申请关联为准
```

### 4.5 历史追溯链

```
我的/全部/待审/失败列表
  只查 crm_shipping_apply（及审批任务）
  过滤的是发货申请自身 is_deleted=0
  不 JOIN crm_client_order，不加订单 is_deleted/check_status

Ship/applyDetail
  → getApplyDetailForView() 11997-12183
  → 读申请主表快照字段 order_id/order_no/customer_name/order_amount
  → 读 crm_shipping_apply_item 快照
  → 读审批任务与日志
  → 不按订单回收状态拒绝详情

decideApply() 12890+
  锁发货申请与任务，不读取 crm_client_order 做新建资格校验
```

脱敏读取订单负责人时，`PhonePrivacyService::loadOrderOwnerRow()` / `loadOrderOwnerMap()` 按 `id` 读取，**不加** `is_deleted=0`，因此订单进入回收站后历史列表/详情仍能判断负责人并脱敏。

### 4.6 其他可能创建或改绑入口

| 入口 | 结论 |
|---|---|
| `Ship/createShip` POST `save_draft` | 有效新建/改草稿内容入口，不能改绑订单 |
| `Ship/submitApply` | 有效正式提交入口 |
| `Ship/saveRejectedApply` / `resubmitRejectedApply` | 可改申请内容，不能改绑订单 |
| 草稿箱编辑 | 重开已有草稿，不是新选单 |
| 订单页 / 检查订单页 | 未发现跳转新建发货并带 `order_id` 的入口 |
| `Client::submitApply` | 成交客户申请，排除 |
| `Ship/exportShip` | 菜单存在，Controller 无对应方法，非创建入口 |
| 备份 PHP/HTML | 非运行入口 |

---

## 5. 入口资格与权限逐项结论

说明：

- 「用户权限」指当前发货模块既有规则：超管（`admin_id=1` 或 `group_id=1` 或 `username=admin`）可访问全部合格订单；其他人仅 `pr_user_id` 或 `at_user_id` 等于当前 `session('aid')`。发货选单**没有**按团队/组织再扩权，这是既有实现，本次目标是保留而不是改写。
- 「绕过入口」指伪造 `order_id`、绕过弹窗直接打后端后，仍能把不合格订单建成或提交发货申请。

| 入口 | check_status=2 | is_deleted=0 | 用户权限 | 绕过入口 | 结论 |
|---|---|---|---|---|---|
| 选择弹窗默认列表 | 是，`searchOrdersForApply` 203–205 | 是 | 是，207–211 | 未发现列表漏条件分支 | 已满足 |
| 关键词搜索 | 是，同一 query 后再加 LIKE 213–218 | 是 | 是 | 搜索不会丢掉资格条件 | 已满足 |
| 分页及总数 | 是，count/list 均 clone 同一 query 221–227 | 是 | 是 | 未发现分页另写查询 | 已满足 |
| 订单基本信息读取 | 是，`assertOrderAccessible` → `validateOrderForApply` 1434–1435 | 是，1431–1432 | 是，1438–1446 | 伪造 ID 会在返回前失败 | 已满足 |
| 订单产品明细读取 | 是，与基本信息同一接口，先校验订单 | 是 | 是 | 无独立明细接口可绕过 | 已满足 |
| 新建保存草稿 | 是，事务锁内 `validateOrderForApply` 694 | 是 | 是 | 伪造 `order_id` 在写库前终止 | 已满足 |
| 新建正式提交 | 是，锁内 5765，提交校验再复用 3664 | 是 | 是 | 伪造 ID 在写主表/明细/任务前终止 | 已满足 |
| 已有草稿重新选单及提交 | 草稿/驳回编辑均禁止换单；保存与提交再次校验当前订单资格 | 是 | 是 | 不能靠改 `order_id` 换到不合格订单 | 选单资格已满足；若关联订单事后被回收，重开/保存/提交会被拒绝，见第 8、13 节 |
| 历史发货详情追溯 | 不按新建资格过滤订单 | 不按订单软删除隐藏详情 | 按发货申请查看权限 | 回收订单不会让详情因资格过滤而丢失 | 已按追溯读取，未误加新建过滤 |

补充：

1. 前端提示文案为“请先选择审核通过的订单”，真正过滤在后端。
2. `getOrderDetailForApply` 本身不加行锁，属于打开弹窗后的读取；保存/提交会重新读库校验，满足“打开弹窗后状态变化须再校验”。
3. 保存/提交不信任前端传入的审核状态、删除状态；订单金额取锁内 `order['money']`，客户名/电话取锁内订单行。
4. 超管只放宽归属，不放宽 `check_status` / `is_deleted`。

---

## 6. 本地只读 SQL、数量分布及脱敏核验结果

执行方式：PHP CLI 读取 `config/database.php` 后仅执行 `SELECT` / `SHOW` / `EXPLAIN`。未执行写 SQL。

### 6.1 字段

`crm_client_order`：

| 字段 | 类型 | 空 | 默认 | 索引 |
|---|---|---|---|---|
| `check_status` | tinyint(1) NOT NULL | NO | 0 | 多组以 `check_status` 开头的索引；复合索引 `idx_deleted_check_ordertime(is_deleted, check_status, order_time)` |
| `is_deleted` | tinyint(1) NOT NULL | NO | 0 | `idx_is_deleted_deleted_at`、`idx_deleted_check_ordertime` |
| `status` | varchar(20) NOT NULL | NO | `1` | 无独立资格索引 |

`crm_shipping_apply.order_id` 为关联字段，有 `idx_order_id`。`crm_shipping_apply_item` 同时有 `order_id`、`order_item_id`。两表均无指向 `crm_client_order` 的外键。

`is_deleted` / `check_status` 空值计数均为 0。

### 6.2 审核状态 × 软删除分布

| check_status | is_deleted | 数量 | 含义 |
|---|---|---|---|
| 0 | 0 | 17 | 草稿未删除 |
| 1 | 0 | 11 | 待审核未删除 |
| 2 | 0 | 153 | 审核通过未删除（新建发货候选池，未计个人权限） |
| 2 | 1 | 1 | 审核通过已软删除 |
| 3 | 0 | 18 | 审核失败未删除 |

无 `check_status=0/1/3 且 is_deleted=1` 的样本。

### 6.3 文字 status 与 check_status 组合（异常登记，不改数据）

| check_status | is_deleted | 文字 status | 数量 |
|---|---|---|---|
| 0 | 0 | 草稿 | 17 |
| 1 | 0 | 待审核 | 11 |
| 2 | 0 | 待审核 | 153 |
| 2 | 1 | 待审核 | 1 |
| 3 | 0 | 待审核 | 18 |

`check_status=2` 且文字 status 不属于 `审核通过`/`3` 的记录共 **154** 条，即本地全部审核通过订单（含已回收 1 条）文字状态都是 `待审核`。  
样本（仅编号，不含客户名/电话）：

- 合格未删除：`id=250 / 202612141442155999`，`check_status=2`，`status=待审核`，`is_deleted=0`
- 合格已删除：`id=239 / 202607291700405100`，`check_status=2`，`status=待审核`，`is_deleted=1`
- 待审核：`id=462 / DR20261225105502710`，`check_status=1`
- 草稿：`id=287 / DR20261218141736801`，`check_status=0`
- 审核失败：`id=247 / DR20261020120731351`，`check_status=3`

资格必须以 `check_status=2` 为准。该异常组合只登记，不修改历史业务数据。

### 6.4 发货申请与订单关联

`crm_shipping_apply` 共 11 条：

| 申请 id | 编号 | order_id | 申请 status | 申请 is_deleted | 订单 check_status | 订单 is_deleted |
|---|---|---|---|---|---|---|
| 1 | FH202608310001 | 242 | 0 草稿 | 0 | 2 | 0 |
| 2 | FH202608310002 | 225 | 0 | 0 | 2 | 0 |
| 3 | FH202611120001 | 242 | 0 | 0 | 2 | 0 |
| 4 | FH202611130001 | 235 | 0 | 1 | 2 | 0 |
| 5 | FH202611180001 | 225 | 0 | 0 | 2 | 0 |
| 6 | FH202611180002 | 234 | 50 审批通过 | 0 | 2 | 0 |
| 7 | FH202611190001 | 226 | 0 | 0 | 2 | 0 |
| 8 | FH202611240001 | 222 | 20 | 1 | 2 | 0 |
| 9 | FH202611250001 | 236 | 50 | 0 | 2 | 0 |
| 10 | FH202611260001 | 239 | 50 | 0 | 2 | **1** |
| 11 | FH202611260002 | 233 | 20 | 1 | 2 | 0 |

核验结果：

1. 无孤儿申请（`LEFT JOIN` 后订单缺失计数 = 0）。
2. 当前有效草稿 5 条，全部关联 `check_status=2 AND is_deleted=0` 的订单。**无“草稿关联已软删除或非审核通过订单”的真实样本。**
3. 存在 1 条历史正式申请关联已回收订单：申请 `FH202611260001`（status=50）→ 订单 `239`（`is_deleted=1`，`deleted_at=2026-12-25 11:02:30`）。订单明细仍在（`crm_order_item` 计数 1）。这是历史追溯样本，不是新建资格样本。
4. 无正式申请关联 `check_status<>2` 的样本。

### 6.5 EXPLAIN

默认选单 / 计数 / 关键词：优化器选择 `idx_deleted_check_ordertime`。

- 默认列表：`type=range`，`rows=153`，`Using index condition`
- 计数：`type=ref`，`ref=const,const`，`Using index`
- 关键词：同一复合索引，`Using index condition; Using where`
- 非超管权限：`index_merge` 使用 `idx_pr_user_id,idx_at_user_id`，`Using filesort`
- 按主键读单：`const` / `PRIMARY`

当前约 200 行订单规模下，已有复合索引可覆盖 `is_deleted + check_status + order_time`。本阶段不执行任何索引变更。

### 6.6 脱敏规则保留情况（静态）

- 选单列表：`searchOrdersForApply` 对 `cname` 调用 `maskCustomerNameForShipping`
- 订单详情 / 草稿回填 / 历史详情：`Ship::maskShippingOutput` → `maskShippingHeader`，处理客户名称数字与电话
- 完整号码可见条件：订单负责人 `pr_user_id` 或特权账号
- 历史列表 `maskShippingApplyList` 按申请上的 `order_id` 回查负责人，不过滤已回收订单

本阶段未登录浏览器核对真实页面脱敏展示，该项列为未运行验证。

---

## 7. 事务、并发协调及潜在竞争窗口

### 7.1 新建保存草稿

`saveDraft()`：

1. `Db::startTrans()`
2. `crm_client_order WHERE id=?` 且 `lock(true)`，即 `FOR UPDATE`（686–688）
3. 立即 `validateOrderForApply`
4. 再锁 `crm_order_item`
5. 校验失败走 `Db::rollback()`，成功才写主表/明细
6. 最多 3 次编号冲突重试，每次重新开事务、重新锁订单、重新校验

校验发生在任何 `insert/update` 之前。

### 7.2 正式提交

`executeSubmitApplyInTransaction()`：

1. 先 `lockOrderForShippingSubmit`
2. `validateOrderForApply`
3. 锁产品行
4. 若有草稿再锁申请
5. `validateSubmitPayloadForCommit` 再次调用 `validateOrderForApply`
6. 之后才更新/插入申请、明细，并创建审批任务

失败关闭，写库前终止。

### 7.3 与订单软删除的锁协调

审核通过订单软删除 `OrderRecycleService::deleteOrder()` 573–602：

1. 事务内先 `crm_client_order FOR UPDATE`
2. 分类为已审核后直接 `UPDATE is_deleted=1`
3. **不检查、不阻断发货关联**
4. 物理删除才调用 `checkPhysicalDeleteBlockers()`；软删除不走该阻断

因此：

- 已有历史发货的审核通过订单仍可被回收。本地样本：订单 239 在 2026-12-25 被软删除，申请 `FH202611260001` 仍保留。
- 发货写路径与订单软删除都先锁同一订单行，锁顺序兼容：都是先锁 `crm_client_order`。
- 在 `REPEATABLE-READ` 下，后到的一方会等对方提交，再读到最新 `is_deleted`。若回收先提交，随后保存/提交会因 `is_deleted=1` 失败；若发货先提交，回收仍可随后把订单移入回收站。

### 7.4 竞争窗口

| 窗口 | 静态结论 | 实测 |
|---|---|---|
| 选单/详情读取与稍后保存之间，订单被回收或审核状态变化 | 保存/提交会重新加锁校验，不能靠弹窗旧结果写入 | 未做并行写试验 |
| 保存/提交已锁订单并校验通过后、提交事务前，另一会话软删除同一订单 | 软删除需同一行锁，须等发货事务结束 | 未做并行写试验 |
| 发货已成功建草稿后，订单再被软删除 | 当前软删除允许这样做；之后草稿重开/保存/提交会被资格校验拒绝 | 本地无此草稿样本 |
| `getOrderDetailForApply` 无锁读取 | 只影响展示，不单独构成写库绕过 | 静态确认 |
| 死锁 | 发货与回收均先锁订单；发货再锁明细。回收软删除不锁明细 | 未做故障注入 |

并发部分只核查了代码与事务设计，**没有**在真实业务数据上做并行写入。

---

## 8. 新建资格与历史追溯、已有草稿的区分

### A. 新建 / 选择 / 更换关联订单

当前实现把候选限制为 `check_status=2 AND is_deleted=0`，并保留负责人/协同人/超管权限。草稿和驳回编辑禁止更换关联订单。伪造 ID 读取、保存、提交都会走 `validateOrderForApply`。

### B. 历史详情、审核记录、产品快照

列表和 `getApplyDetailForView` 读取发货申请及明细快照，不因订单 `is_deleted=1` 拒绝。审批 `decideApply` 不重新做新建资格校验。  
本地真实样本：订单 239 已回收，申请 `FH202611260001` 仍在库中，具备追溯条件。本阶段未打开详情页做运行确认。

回收站页面文案（`recycleindex.html` 第 58 行）也写明：已回收订单不计入新建发货选单，既有历史发货记录保持可追溯。

### C. 已有草稿 / 进行中申请在订单事后变化时的行为

| 场景 | 当前实际行为 | 业务影响 |
|---|---|---|
| 查看草稿箱列表 | 读申请快照，不检查订单是否回收 | 列表仍可能看到该草稿编号、订单号、客户名快照 |
| 重开草稿 | `getDraftForEdit` 调用 `getOrderDetailForApply`，订单已回收或非审核通过则返回 `null` | 页面提示“草稿不存在或无权编辑”，草稿内容无法回填 |
| 已打开页面后保存草稿 / 正式提交 | 锁内再次 `validateOrderForApply` | 保存/提交失败，不写库 |
| 审核失败编辑 / 再次提交 | 同样要求当前订单合格 | 订单回收后不能继续编辑或再提 |
| 已提交申请的详情 / 审批 | 不依赖订单仍处于未删除合格态 | 历史可追溯，审批不被新建资格拦截 |
| 替代授权 | `lockPmSubstituteDraftContext` 拒绝已回收订单，但未再核 `check_status=2` | 草稿授权场景；本地无回收订单挂草稿样本 |

当前库中有效草稿都挂在未删除的审核通过订单上，**没有**“草稿关联已回收订单”的真实样本。  
“订单回收后，已有草稿是继续只读保留、允许保存、还是禁止打开”属于待确认业务规则，本阶段不擅自决定，也不改代码。

---

## 9. 已经正确、无需为本次目标修改的代码

针对本次目标“新建发货申请关联订单必须 `check_status=2 AND is_deleted=0`，并保留权限与脱敏，保存/提交后端再校验，历史可追溯”，当前 HEAD 已具备：

1. `searchOrdersForApply()` 默认列表、关键词、分页、count 使用同一资格与权限条件。
2. `validateOrderForApply()` 同时校验 `is_deleted=0`、`check_status=2` 和归属；缺 `is_deleted` 字段时拒绝。
3. `getOrderDetailForApply()` / `assertOrderAccessible()` 覆盖伪造 ID 读取基本信息和产品明细。
4. `saveDraft()`、`submitApply()`、`saveRejectedApply()`、`resubmitRejectedApply()` 均在写库前重读/锁定并校验订单。
5. 草稿与驳回路径禁止静默改绑 `order_id`。
6. 历史列表/详情/审批不按新建资格过滤已回收订单。
7. 发货输出继续走既有客户名称数字脱敏和电话脱敏。
8. 订单软删除与发货写路径都先锁订单行。
9. 资格判断使用 `check_status`，没有用文字 `status=审核通过` 放宽或收紧。

**结论：就本次已确认目标而言，生产代码无需修改。**

---

## 10. 确认存在的缺口、证据、影响及优先级

本次目标范围内，**没有发现**“选单漏过滤 / 搜索漏过滤 / 保存提交不校验 / 伪造 ID 可建成发货申请 / 历史详情因回收失败”这类必须立刻改生产代码的缺口。

登记但不构成本阶段必须改代码的事项：

| 编号 | 事项 | 证据 | 影响 | 优先级 | 是否必须改代码 |
|---|---|---|---|---|---|
| R1 | 全部 `check_status=2` 订单文字 `status` 仍为 `待审核` | 本地 154 条 | 若后续误用文字状态会选不出合格订单；当前代码未误用 | 登记 | 否，且禁止改历史数据 |
| R2 | 审核通过订单软删除不阻断已有发货关联 | `OrderRecycleService::deleteOrder` 573–602；样本订单 239 + 申请 10 | 历史申请仍在；若回收发生在草稿阶段，草稿将无法按当前逻辑重开 | 待业务确认 | 本阶段否 |
| R3 | 草稿/驳回重开复用新建资格接口 | `getDraftForEdit` 397；`getRejectedApplyForEdit` 8067 | 订单事后回收时，进行中编辑入口关闭 | 待业务确认 | 本阶段否 |
| R4 | 部分发货子动作未登记 `auth_rule.href` | 库中仅有菜单级 `Ship/*` 页面节点；无 `Ship/submitApply`、`Ship/applyDetail` 等 | `Common` 对未登记动作不做节点拦截；Service 仍校验登录、CSRF（提交类）和订单资格/归属 | P2 观察项，超出本次资格过滤本身 | 非本次资格目标所必需 |
| R5 | 选单关键词按库内原文 `cname` 匹配，列表展示为脱敏名 | `searchOrdersForApply` 214–217 | 既有检索行为；本次未改脱敏 | 观察 | 否 |
| R6 | 替代授权只拦 `is_deleted`，未再拦 `check_status` | `lockPmSubstituteDraftContext` 2769–2770 | 仅草稿授权；新建选单主链已拦审核状态 | 观察 | 否 |
| R7 | 发货权限是负责人/协同人/超管，不是团队全量可见 | `searchOrdersForApply` 207–211；`validateOrderForApply` 1442–1446 | 与当前发货实现一致；本次要求保留现有权限 | 保持现状 | 否 |

---

## 11. 第二阶段建议

**无需修改生产代码。** 不要为完成本任务制造资格过滤改动。

若后续只做回归、不改代码，预计修改文件数：**0**。

仅当业务确认要改变“订单回收后已有草稿/驳回申请能否继续编辑”时，才另开需求。那时才可能涉及 `getDraftForEdit` / `getRejectedApplyForEdit` 与历史快照回填，且必须避免把历史详情报错。该方向目前没有你的确认，不列入本次最小修改清单。

---

## 12. 是否需要数据库变更

不需要。`check_status`、`is_deleted` 字段已存在，且已有 `idx_deleted_check_ordertime(is_deleted, check_status, order_time)`。  
本阶段未执行、也不建议立即执行新的 DDL。若未来数据量显著增大且非超管选单出现慢查询，再单独评估 `(pr_user_id, is_deleted, check_status, order_time)` 一类索引，仅作观察建议。

---

## 13. 自动化与浏览器验收方案（供第二阶段或免改回归使用）

本阶段未执行这些用例。下列方案用于你确认“免改代码”或日后回归。

### 13.1 自动化（只读或隔离测试库）

建议在隔离库或现有 `tests/order_recycle_phase2_test.php` 同类脚本中覆盖，但不要对当前业务库做写入：

1. `searchOrdersForApply` 默认列表只含 `check_status=2 AND is_deleted=0`
2. 关键词命中合格订单；关键词命中已回收 / 待审核 / 草稿 / 失败订单时结果为空
3. count 与翻页总数一致
4. `getOrderDetailForApply(合格ID)` 成功；伪造已回收、待审核、失败、草稿、无权限 ID 失败
5. `validateOrderForApply` 拒绝 `is_deleted=1` 与 `check_status!=2`
6. 静态断言 `saveDraft` / `submitApply` 在写库前调用资格校验
7. `getApplyDetailForView` 对关联已回收订单的历史申请仍返回快照

注意：现有 `tests/order_recycle_phase2_test.php` 会插入/软删测试订单，本阶段按约束未重跑。

### 13.2 浏览器验收（需你本地登录后执行）

1. 有“新建发货申请”权限的账号打开页面，弹窗只出现审核通过且未回收、且本人为负责人或协同人的订单。
2. 用订单号搜索已回收订单 239 的编号，弹窗应无该行。
3. 翻页后总数与列表资格一致。
4. 选中合格订单后展示脱敏后的客户名称；无完整号码权限时电话保持既有脱敏格式。
5. 打开弹窗后，另开窗口将该订单回收（此步是写操作，需你授权且避开唯一生产样本），再保存草稿或提交，应失败。
6. 直接 POST 伪造 `order_id=239` 或待审核订单 ID 调 `get_order_detail` / `save_draft` / `submitApply`，应失败。
7. 打开历史申请 `FH202611260001` 详情，应仍能看到订单号与产品快照。
8. 草稿编辑页“选择订单”应保持禁用。

---

## 14. 必须由你确认的业务规则

1. **订单回收后，已有发货草稿 / 审核失败申请如何处理？**  
   当前代码：列表仍可能看到快照；重开、保存、提交、驳回编辑、再次提交会因订单已回收而失败。历史已提交详情仍按快照打开。  
   本地目前没有“草稿挂已回收订单”的真实样本，但软删除并不阻止这种先后顺序发生。

2. **进行中的待审申请，在关联订单被回收后是否继续审批？**  
   当前 `decideApply` 不重新校验订单是否回收。这与“历史可追溯”一致，但是否允许回收“仍在审批中的订单”，需要你确认。本地进行中待审样本本次未作为写操作验证。

3. **发货选单权限是否继续维持“负责人 / 协同人 / 超管”，而不扩展到团队主管看全团队订单？**  
   当前实现如此。若你期望与“我的订单/检查订单”的团队范围完全一致，那是权限口径变更，不是本次资格过滤缺口。

在你确认前，不把上述规则自行改成代码。

---

## 15. 已验证与未验证内容

### 已验证（静态源码 + 本地只读库）

- 工作区、分支、完整 HEAD、分析前干净工作树
- 内贸版、本地 `127.0.0.1` / `crmneimao`
- 菜单 `auth_rule` 与 `Ship/createShip` 页面
- 选单、详情、保存、提交、草稿重开、驳回编辑、历史详情的当前调用链与行号
- 列表与 count 共用资格条件
- `validateOrderForApply` 覆盖读取与写路径
- 历史详情走申请快照
- 字段、分布、异常文字状态、发货关联、EXPLAIN
- 软删除与发货的锁顺序设计

### 未验证（不得与静态检查混同）

- 未登录浏览器实际点选弹窗、搜索、分页、保存、提交
- 未调用任何写接口
- 未做回收 vs 发货的并行事务试验
- 未重跑会写库的 `tests/order_recycle_phase2_test.php`
- 未在浏览器打开 `FH202611260001` 详情做运行确认（库内样本存在，代码路径显示应可追溯）
- 未验证各角色真实菜单授权组合
- Redis / Session 未做任何读取以外的操作；本阶段也未依赖缓存结论

---

## 16. 分析后状态与总体结论

分析前工作树干净。本报告写入并复核后：

- 报告绝对路径：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md`
- 文件存在，可用上述绝对路径直接打开
- `git status`：`Untracked files: 内贸CRM_新建发货申请关联订单资格与软删除适配_第一阶段只读分析报告.md`
- `git diff --stat` 无既有跟踪文件改动
- HEAD 仍为 `30e230ee119f4cd5f3aeb17c9a28465ea7479208`

**总体结论：**

当前 HEAD 上，新建发货申请的选单、搜索、分页、详情、保存草稿、正式提交，已经同时限制 `crm_client_order.check_status=2` 与 `is_deleted=0`，并保留既有发货权限和脱敏。保存与提交有后端二次校验。伪造 `order_id` 不能绕过资格校验建成申请。历史发货详情不走新建资格过滤。  

就本次已确认目标而言：**无需修改生产代码。**  
第一阶段到此停止，等待你决定是否进入第二阶段。若维持现状，第二阶段可以不做代码修改，只按第 13 节做验收；若要处理第 14 节草稿/回收口径，需你先确认业务规则。
