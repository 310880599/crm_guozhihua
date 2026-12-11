# 内贸CRM——检查订单员工级本团队权限扩展功能分析报告

阶段：第一阶段，只读分析与技术方案设计。  
本文只描述当前源码、本地只读查询结果，以及建议在第二阶段实施的方案。文中的接口、页面和权限判断均尚未开发。

分析日期：2026-12-11。  
分析基线提交：`96eec74`（检查客户和检查订单，去除李燕慧和拜云梦和张二凤的权限）。

---

## 1. 项目背景及本次业务需求

当前系统是河南豫工机械设备有限公司内贸版 CRM。技术栈为 ThinkPHP 5.1、PHP、MySQL、Layui、JavaScript / jQuery、Redis。

此前已经完成：

1. 检查客户与检查订单权限体系分析。
2. 撤销李燕慧（350）、拜云梦（375）、张二凤（387）的检查客户全员查看和检查订单跨团队查看。该结果已经在提交 `96eec74` 中落地。本次分析以这份代码为基线，不回退到撤销之前的名单。

本次业务需求（尚未实施）：

- 为员工级扩展权限增加动态开关。
- 第一种、也是本次唯一实现的权限类型为 `check_order_team`：查看本人当前所属团队的审核通过订单。
- 首个使用人是疯狂蚂蚁主管吴银霞（admin_id=374，group_id=11）。功能不得写死为仅她可用。
- 不修改角色、团队、现有菜单，不扩大检查客户，不增加订单编辑、审核、删除、打印、导出，不增加跟进写入。
- 关闭后保留授权记录，只把 `is_enabled` 改为 0，并恢复该员工原有的检查订单范围。对吴银霞来说，原有范围是仅本人负责的审核通过订单。

权限配置表 `crm_check_user_permission` 已由人工在本地和正式库创建。本阶段没有插入任何授权记录，也没有修改表结构。

---

## 2. 实际工作区路径与 Git 状态

| 项 | 实际结果 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 是否内贸版 | 是。本地库名为 `crmneimao`，连接 `127.0.0.1:3306`。当前跟踪远程 `github3/master`，仓库为 `yugong-crm-guonei`。不是外贸版代码目录。 |
| 框架 | `composer.json` 要求 `topthink/framework: 5.1.*` |
| 分支 | `master`，跟踪 `github3/master` |
| 分析开始时 HEAD | `96eec74` 检查客户和检查订单，去除李燕慧和拜云梦和张二凤的权限 |
| 分析开始时工作区 | 干净，无未提交业务改动 |
| 其他远程 | `github`（yugong-crm-guonei）、`github2`（crm_weihaoyu）、`origin`（Gitee final-version-of-crm）。本阶段不推送。 |

本阶段没有连接正式生产库。下面的数据库结论全部来自本地 `crmneimao`。

---

## 3. 新增数据表实际结构核实结果

本地只读执行了 `SHOW CREATE TABLE`、`SHOW INDEX`、`information_schema` 字段核对和 `SELECT COUNT(*)`。

结论：表已存在，结构与已确认的建表语句一致，当前为空。不需要修改表结构。

| 核对项 | 实际结果 |
|---|---|
| 表名 | `crm_check_user_permission` |
| 引擎 / 字符集 / 排序规则 | InnoDB，utf8mb4，`utf8mb4_general_ci` |
| 字段 | 8 个：`id`、`admin_id`、`permission_key`、`is_enabled`、`created_by`、`updated_by`、`created_at`、`updated_at` |
| 主键 | `PRIMARY (id)`，自增 |
| 联合唯一索引 | `uk_admin_permission (admin_id, permission_key)`，Non_unique=0 |
| 普通联合索引 | `idx_permission_enabled (permission_key, is_enabled)`，Non_unique=1 |
| `is_enabled` | `tinyint(1) unsigned NOT NULL DEFAULT 0` |
| `created_at` | `datetime NOT NULL DEFAULT CURRENT_TIMESTAMP`，没有 ON UPDATE |
| `updated_at` | `datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP` |
| 当前行数 | 0 |
| 结构问题 | 未发现。`SHOW CREATE TABLE` 未重复打印 COLLATE，是因为与库默认排序规则一致；`information_schema.TABLES.TABLE_COLLATION` 为 `utf8mb4_general_ci` |

旧表 `crm_check_permission_config` 仍然存在，当前 0 行。字段仍是检查客户全员、转移、导出和检查订单全员的用户 ID 字符串。全项目 PHP 没有引用该表名，也没有 `checkPermissionConfig` 方法。本次不读取它来计算权限，不迁移，不删除。

---

## 4. 吴银霞当前账号及权限情况

本地 `admin` 与 `auth_group` 只读关联结果：

| 字段 | 实际值 |
|---|---|
| admin_id | 374 |
| username | 吴银霞 |
| group_id | 11 |
| 角色名称 | 主管 |
| team_name | 疯狂蚂蚁 |
| org | `,豫工,` |
| is_open | 1（启用） |

与需求中的姓名、ID、角色、团队一致。

她所在角色 `group_id=11` 的 `auth_group.rules` 包含：

- 检查客户节点 343，`Client/checkClient`
- 检查订单节点 344，`Client/checkOrder`

不包含检查权限配置节点 385。

当前检查订单数据范围来自源码，不是来自新表。`CheckOrderService::resolveAllowedUsernamesBySpecialAdminIds()`（`application/admin/service/CheckOrderService.php` 第 713–765 行）对 group_id=11 走本人分支：可见用户名只有当前用户名。`search()` 第 73 行固定 `o.check_status = 2`。因此吴银霞现在只能看到负责人用户名等于「吴银霞」的审核通过订单。

本地只读统计（口径是订单 `pr_user` 文本等于当前团队成员用户名，且 `check_status=2`）：

- 吴银霞本人：3 条。
- 疯狂蚂蚁当前成员合计：4 条。多出的 1 条负责人是拜云梦（375）。
- 订单快照 `team_name='疯狂蚂蚁'` 的审核通过订单也是 4 条。
- 当前这个团队里，「成员当前团队」和「订单快照团队」没有不一致记录。这只说明本地现存数据碰巧一致，不代表代码按订单快照判断。代码判断方式见第 13 节。

疯狂蚂蚁当前成员（全部 `org=',豫工,'` 且 `is_open=1`）：

| admin_id | 姓名 | group_id | 说明 |
|---|---|---|---|
| 374 | 吴银霞 | 11 主管 | 本次拟授权对象。现有规则仅本人 |
| 375 | 拜云梦 | 14 产品经理 | 跨团队白名单已撤销。现有规则仅本人。同团队有 1 条审核通过订单 |
| 376 | 陈培培 | 10 普通员工 | 仅本人 |
| 377 | 李剪阁 | 17 普工加检委 | 角色本身已有本团队查看，不依赖新表 |
| 378 | 张莹 | 10 | 仅本人 |
| 379 | 邵朋杰 | 10 | 仅本人 |
| 380 | 李小萌 | 10 | 仅本人 |
| 381 | 刘玉杰 | 14 产品经理 | 仅本人 |

吴银霞开启本团队权限后，按现有团队用户名口径，会多看到拜云梦那 1 条审核通过订单。这是「看本团队成员的订单」，不是把拜云梦重新加回跨团队白名单。拜云梦自己的登录范围仍然只看本人，除非以后单独给她写入并开启 `check_order_team`。

---

## 5. 最新 6 人、5 人白名单基线核实

源码与需求基线一致。3 名已撤销员工没有回到这些数组。

### 5.1 检查客户全员查看（6 人）

`Client::canViewAllCheckClients()`，`application/admin/controller/Client.php` 第 612–623 行：

- `admin_id === 1` 单独放行。
- `group_id === 1` 也放行。这是检查客户页面的既有规则，本次不改。
- 数组 `[395, 391, 405, 392, 407]`：李营、范文清、李鹏、叶诗龙、乔亚锋。

`ClientFollowService::isCheckClientFullViewer()` 第 2027–2038 行是同一份名单，供跟进只读使用。

本地账号核对：

| admin_id | 姓名 | group_id | 角色 | 团队 |
|---|---|---|---|---|
| 1 | admin | 1 | 超级管理员 | 空 |
| 395 | 李营 | 19 | 主管加产经 | 超越队 |
| 391 | 范文清 | 22 | 副主管加产经 | 自营工厂 |
| 405 | 李鹏 | 21 | 副主管 | 自营工厂 |
| 392 | 叶诗龙 | 13 | 产品总监 | 空 |
| 407 | 乔亚锋 | 23 | 售后员工 | 综合支持团队 |

### 5.2 检查客户可见用户名特殊名单（不含叶诗龙）

`Client::getCheckClientAllowedUsernames()` 第 668–671 行，以及 `ClientFollowService::resolveCheckClientVisibleUsernames()` 第 2071 行：

```text
[1, 395, 391, 405, 407]
```

叶诗龙（392）不在这个数组里。他的检查客户全员能力来自上面的全员开关。本次不得把他写入用户名数组。

### 5.3 检查订单跨团队（5 人）

`CheckOrderService::getAllowedUsernames()` 第 697–703 行：

```text
[1, 395, 391, 405, 407]
```

不含叶诗龙（392）。`Client::getCheckOrderAllowedUsernames()` 第 678–681 行只是调用这个方法，没有第二份订单名单。

叶诗龙的角色规则里，检查订单节点 344 的位置为 0，也就是没有检查订单菜单。他的 `team_name` 为空。他现在没有检查订单跨团队能力。

### 5.4 已撤销的 3 人

李燕慧（350）、拜云梦（375）、张二凤（387）不在上述任何一个检查数组中。

他们的当前角色都是 group_id=14 产品经理，属于本人查看组。账号仍然启用。这是撤销后的预期状态。

`Liberum.php` 与 `LiberumFirstTimeoutService.php` 里仍有 `[395, 350, 375, 387]`。那是公海首次超时分配的既有逻辑，不是检查客户或检查订单白名单。本次不修改，也不把这 3 人加回检查白名单。

### 5.5 角色范围（当前源码，保持不动）

`CheckOrderService.php` 第 738–740 行：

- 跨团队用户名池使用的角色：`[10, 11, 14, 17, 18, 19, 21, 22]`
- 本团队角色：`[17, 18]`
- 本人角色：`[10, 11, 14, 19, 21, 22]`
- 其他角色：落到最后的本人兜底（第 756–757 行）

乔亚锋是 group_id=23，不在这三组里。他能看跨团队订单，只因为 407 在 5 人名单中。`group_id === 1` 不会自动获得检查订单跨团队范围；检查订单跨团队只认 admin_id=1 和其他 4 个 ID。

---

## 6. 原有检查权限配置菜单情况

本地 `auth_rule` 节点仍然存在，与历史报告一致。

| 项 | 实际值 |
|---|---|
| ID | 385 |
| 标题 | 检查权限配置 |
| href | `Client/checkPermissionConfig` |
| 父节点 | 281，标题「客户管理」，href=`Client`，显示 |
| sort | 52 |
| menustatus | 1（显示） |
| status | 1 |
| authopen | 1 |

`authopen` 只在 `Auth.php` 第 650–651 行被写回规则表。`Common::initialize()` 的访问判断不读取 `authopen`。它不是运行时的放行开关。

哪些角色拥有节点 385：没有任何 `auth_group.rules` 包含 385。`FIND_IN_SET('385', rules)` 的角色数为 0。超级管理员角色 group_id=1 也不包含 385。

谁能看到菜单：

- `Index::index()` 第 28–55 行：`session('aid')==1` 时，所有 `menustatus=1` 的节点都会进入菜单。admin 能看到「客户管理 → 检查权限配置」。
- 其他员工必须自己的角色规则包含该节点。当前没有角色包含 385，所以其他员工看不到这个菜单。

谁能打开页面：

- `Client` 继承 `Common`。`Common::initialize()` 第 36–58 行：未登录跳转登录页。
- `aid==1` 跳过节点校验，所以 admin 可以进入将来实现的 `Client/checkPermissionConfig`。
- 其他已登录用户会按 `client/checkpermissionconfig` 查到节点 385。节点存在且不在其角色规则中时，现有代码返回「您无此操作权限」。
- 控制器里目前没有 `checkPermissionConfig()`。直接访问会落到 `Common::_empty()`，提示空操作。这是当前事实，不是待开发功能已完成。

可以直接在 `Client` 控制器实现 `checkPermissionConfig()`，不必改菜单记录，也不必新建控制器。ThinkPHP 默认模板路径是 `application/admin/view/client/check_permission_config.html`。`checkOrder()` 第 1015 行的 `$this->fetch()` 就是按这个规则加载 `client/check_order.html`。

本次不需要修改菜单数据库记录。节点已经指向正确控制器和方法，且当前只有 admin_id=1 能看到。

仍然必须在页面和每一个新接口里单独判断 `session('aid') === 1`。原因：

1. 不能把 `group_id=1` 当成配置权限。检查客户里存在 `group_id===1` 放行，那条不能被这次配置功能复用。
2. 不能只依赖「菜单上不显示」。
3. 新的列表、候选员工、新增、开关接口不会有对应 `auth_rule` 节点。`Common::initialize()` 在查不到节点 ID 时直接跳过校验（第 54–57 行，`$this->HrefId` 为空则不拦截）。任何已登录用户都能请求这些地址，除非方法内部拒绝。
4. 同样的默认放行已经存在于 `Client/checkOrderSearch`、`Client/resolveCheckOrderClientForFollow`、`Client/getCheckOrderRecentFollows`：`auth_rule` 里没有这 3 个 href。这是既有行为。本次不重构全局鉴权，但新配置接口不能再依赖这个缺口。

---

## 7. 检查订单完整权限调用链

当前已经存在的调用链如下。

### 7.1 页面与列表

1. `Client::checkOrder()` 第 992–1016 行。POST 时合并默认本月时间后调用 `checkOrderSearch()`。GET 时取可见用户名，交给 `CheckOrderService::getPageAssignData()` 渲染 `client/check_order.html`。
2. `Client::getCheckOrderAllowedUsernames()` 第 678–681 行调用 `CheckOrderService::getAllowedUsernames()`。
3. `Client::getCurrentAdminContext()` 第 642–649 行从 Session 取 `aid`、`username`、`group_id`、`team_name`。
4. `CheckOrderService::getAllowedUsernames()` 第 697–703 行固定传入 5 人订单名单，再进入共享算法。
5. `CheckOrderService::search()` 第 60 行起：
   - 第 73 行：只查 `check_status=2`。
   - 第 137–162 行：团队名、组织筛选只在已可见用户名里收窄。收窄实现是 `Admin::columnUsernamesAfterTeamOrgFilter()`（`application/admin/model/Admin.php` 第 82–94 行）。筛空则返回空表。
   - 第 173–186 行：业务员 `pr_user` 不在可见名单内则返回空表，不能靠参数扩大范围。
   - 第 188–194 行：最终订单条件是 `pr_user in 可见用户名`。
   - 第 216–220 行：成交金额、利润、条数与列表使用同一 `$where`。
   - 第 274–277 行：询盘数使用同一批可见用户名生成的 `$client_where`，再加 `l.status=1`。成单率沿用现有 `订单数 / 询盘数`。本次不改公式。
6. 产品明细：`OrderItem::getProductNamesGroupedByOrderIds()`，只处理当前页已查出的订单。
7. 凭证图：`OrderImageService::appendOrderImageFields()`，同样只处理当前页订单。
8. 最新跟进：`appendLatestFollowFields()` 第 515 行起，内部调用 `ClientFollowService::canReadClientFollow()`。

业务员下拉来自 `Admin::listByUsernamesForSelect($allowedUsernames)`，只含可见用户名。团队下拉来自 `Common::getTeamList()` 第 158–169 行，返回全部团队名，没有按权限裁剪。选择其他团队时，后端交集为空，结果为空，不能借此看到其他团队订单。这是当前行为，第二阶段保持。

打印和导出按钮只在模板里对 `session('aid') eq 1` 输出（`check_order.html` 约第 1031–1034 行）。吴银霞没有这两个按钮。操作列只有「全部跟进」和「订单详情」（第 703–706 行），没有编辑、审核、删除。

### 7.2 跟进只读

1. 列表最新跟进和悬浮 10 条：悬浮请求 `Client/getCheckOrderRecentFollows`，只传 `order_id`（`check_order.html` 第 934–949 行）。`Client::getCheckOrderRecentFollows()` 第 1069–1089 行把可见用户名传给 `CheckOrderService::getRecentFollowsByOrderId()`。
2. 该方法第 638–640 行先调用 `resolveOrderClientForFollow()`。第 791–804 行要求订单 `check_status=2` 且 `pr_user` 在可见用户名中。第 831 行再调用 `canReadClientFollow()`。
3. 「全部跟进」按钮第 769–791 行先调用 `Client/resolveCheckOrderClientForFollow`，拿到 `leads_id` 后调用 `ClientFollowUI.openAllFollowDialog(leadsId)`。
4. 弹窗本身请求的是 `Client/getClientDetailAndComments` 和 `Client/getClientCommentsPage`（`check_order.html` 第 720–725 行，`public/static/admin/js/client_follow_dialogs.js` 第 1136–1148 行、第 726–736 行）。这两个接口不接收 `order_id`，权限走 `Client::canViewClientDetail()`。

### 7.3 订单详情按钮

`check_order.html` 第 1874–1886 行用订单 ID 打开 `Order/details`。`Order::details()` 从第 3386 行按 ID 读取订单，前面没有负责人或团队校验。POST 保存会被拒绝（第 3388–3392 行）。这是既有行为。第二阶段不修改 `Order.php`，避免影响其他订单页面。

---

## 8. 检查客户与检查订单共享权限方法分析

共享的是算法，不是同一份名单。

`CheckOrderService::resolveAllowedUsernamesBySpecialAdminIds()` 第 713–765 行按传入的 ID 数组决定是跨团队、本团队还是本人。

两条业务各自传自己的数组：

- 检查客户：`Client::getCheckClientAllowedUsernames()` 传入 `[1, 395, 391, 405, 407]`。叶诗龙不在其中，但他仍可由全员开关看全部检查客户。
- 检查订单：`getAllowedUsernames()` 传入 `[1, 395, 391, 405, 407]`，不含 392。

`ClientFollowService` 没有调用这段共享方法来计算检查客户。它在第 2046–2098 行复制了一份检查客户算法。检查订单桥接才调用 `CheckOrderService::getAllowedUsernames()`（第 479–488 行）。

因此：

- 在共享方法里无条件加入 `check_order_team`，会同时改变检查客户可见用户名。不能这样做。
- 在 `getAllowedUsernames()` 里无条件加入，检查客户列表不会变，因为检查客户不调用它。但是跟进桥接和客户详情会变。第 14 节说明这个风险。

登录代码 `Admin::login()` 第 18–24 行写入的是 `session('gid')`，没有写入 `session('group_id')`。`getCurrentAdminContext()` 读取的 `group_id` 通常为空。共享方法在 group_id、团队或用户名缺失时会按 `admin_id` 回表（第 724–735 行）。所以当前检查订单范围多数时候已经会读数据库，而不是一直使用可能过期的 Session 团队名。新权限仍应明确只认数据库里的当前员工行，不认客户端传入的姓名、角色、团队。

---

## 9. 新增权限接入方案对比

### 方案 A：直接改 `getAllowedUsernames()`

在第 744–758 行的判断链中，于 group 17/18 之后、本人范围之前加入团队扩展。

影响：

- 检查订单列表会扩大。这是目标。
- 检查客户列表不走这个方法，列表本身不变。
- `ClientFollowService::cachedCheckOrderAllowedUsernames()` 第 487 行无参调用它。`canReadClientFollow()` 第 339 行把桥接当作最后一条只读通道。`Client::canViewClientDetail()` 第 100–113 行又完全依赖 `canReadClientFollow()`。
- 结果是：只要客户能关联到一条本团队审核通过订单，独立客户详情、历史成交订单、跟进详情和跟进分页都会被打开。这超出本次授权。

单独采用方案 A 不满足「不额外开放独立客户详情」。

### 方案 B：给共享算法加场景参数

给 `resolveAllowedUsernamesBySpecialAdminIds()` 增加「仅检查订单可读扩展表」的参数。

可以做到检查客户调用时不读新表。但这个方法同时被检查客户使用，参数一旦被误传，检查客户范围就会变。扩展判断也和跨团队、角色团队规则缠在一起，以后再加 `check_client_team` 时更容易串场景。

不推荐把新表判断放进共享算法。

### 方案 C：独立权限 Service

新增 `CheckUserPermissionService`，只负责新表的查询和后台配置。检查订单服务在需要时调用它。

它本身不决定检查客户。是否扩大客户详情，取决于检查订单服务把扩展后的用户名交给谁。

### 建议组合

采用方案 C，加上检查订单专用的扩展方法，不修改共享算法的默认结果。

具体是：

- `getAllowedUsernames()` 保持现在的 5 人、group 17/18、本人三级，继续供跟进桥接和一切现有调用使用。
- 新增 `getCheckOrderVisibleUsernames()`。它先取原来的 `getAllowedUsernames()`，只有在原范围还不是跨团队、也不是角色本团队时，才按新表扩展。
- 只有检查订单页面、列表、统计、检查订单专用跟进解析使用新方法。
- `Client::getCheckOrderAllowedUsernames()` 改为调用新方法。这一个改口会同时覆盖 `checkOrder()`、`checkOrderSearch()`、`resolveCheckOrderClientForFollow()`、`getCheckOrderRecentFollows()`，因为它们已经统一走这个私有方法。

不在共享方法上加布尔开关。默认参数以后很容易被桥接调用打开。独立方法的名字本身表明只有检查订单可见范围能用。

---

## 10. 推荐最终技术实施方案

尚未实施。建议的第二阶段实现如下。

### 10.1 权限服务

`CheckUserPermissionService` 负责：

- 常量仅允许 `check_order_team`。
- 按 `admin_id + permission_key` 读取是否有效开启。读失败、无记录、`is_enabled=0`、键不匹配，都视为未开启。
- 校验员工存在、`is_open=1`、`team_name` 非空、`org` 能解析出组织标记。
- 校验该员工角色规则包含检查订单节点 344。admin_id=1 本身已在跨团队名单里，不会走到扩展分支。
- 按当前 `team_name` 加组织交集，取出团队用户名。
- 后台配置的列表、候选员工、新增、开关。
- 配置操作人只认 Session `aid`，并且必须等于 1。

### 10.2 检查订单服务

`getCheckOrderVisibleUsernames()` 的扩展是加范围，不是减范围。

- 原 5 人跨团队结果原样返回。即使新表里有 `is_enabled=0`，也不收回。
- group_id 为 17 或 18 且团队非空时，继续使用现有只按 `team_name` 取人的结果，不改成新的组织交集，避免把旧角色权限变窄。
- 其余员工仅在扩展权限有效时，改用「当前团队 + 组织交集」的用户名。
- 团队用户名为空、组织无法解析、查询异常时，退回原方法的结果。原方法至少会落到本人；身份也无法确定时，原方法返回空，`search()` 不会去掉状态条件后返回全部订单。

列表跟进需要同时调整，否则订单能看、跟进仍显示无权限。`appendLatestFollowFields()` 现在只认 `canReadClientFollow()`。建议增加一条：当前行 `pr_user` 已经在本次检查订单可见用户名中时，允许读取该行最新跟进。这些订单本来就是本次查询筛出来的，不额外扫描全表。

`resolveOrderClientForFollow()` 在订单 `pr_user` 已通过传入的检查订单可见用户名后，允许本次只读解析。不再强制依赖全局 `canReadClientFollow()`，否则团队订单的悬浮跟进和「全部跟进」第一步会被旧桥接拒绝。这个方法只被检查订单两个接口使用。

### 10.3 客户详情接口的订单绑定

「全部跟进」弹窗会继续请求客户详情和跟进分页。建议这两个现有接口增加可选 `order_id`：

- 未传 `order_id`：完全保持现在的 `canViewClientDetail()`。团队扩展不会生效。
- 传入 `order_id`：用检查订单扩展范围解析订单。解析出的客户 ID 必须与请求的客户 ID 一致，才允许读取弹窗所需数据。
- 订单不属于可见范围，或客户 ID 对不上：不授予新权限，再按原 `canViewClientDetail()` 判断。负责人本人不会因为多传了一个无效订单 ID 而被拒绝。

独立的 `Client::details()` 和 `Client::historyApprovedOrders()` 不接收这个订单绑定，继续使用不含团队扩展的原判断。

前端要让检查订单页把 `order_id` 传进弹窗。只改公共脚本的可选参数，其他页面不传 `order_id`，行为不变。

### 10.4 对现有体系的影响

| 问题 | 结论 |
|---|---|
| 现有 6 人 / 5 人名单 | 不改数组 |
| 检查客户列表 | 不调用新方法，范围不变 |
| 其他订单页（我的订单、待审核） | 不调用新方法。`OrderService` 的本人订单解析保持原样 |
| 跟进写入 | `resolveFollowRole()` 第 232–254 行只认负责人、协同人、admin_id=1。团队扩展不进入写判断 |
| 角色 17、18 | 原团队规则原样返回 |
| 查询次数 | 每次检查订单请求增加 1 次按唯一索引的权限点查。开启时再查 1 次当前员工和 1 次团队用户名。不按订单行重复查权限 |
| 以后扩展其他 permission_key | 新表和 Service 可以加键。本次接口白名单只接受 `check_order_team`。检查客户扩展以后要单独接检查客户链路，不能复用这次的订单方法 |

不做 Service 大重构。

---

## 11. 员工级权限判断优先级

建议在 `getCheckOrderVisibleUsernames()` 中按下面顺序，命中即停止。

1. 检查订单跨团队 5 人：`[1, 395, 391, 405, 407]`。使用现有全角色用户名池。
2. group_id 为 17 或 18，且当前团队名非空。使用现有 `team_name` 规则，不加本次组织收紧。
3. 新表存在 `admin_id=当前登录人`、`permission_key='check_order_team'`、`is_enabled=1`，并且员工启用、拥有检查订单节点 344、团队非空、组织可解析。可见用户名改为当前团队且组织有交集的员工。
4. 以上都不满足。继续现有本人规则和最后的本人兜底。

第 3 步失败时进入第 4 步，不返回「全部订单」。

新记录 `is_enabled=0` 只表示没有这次扩展。它不能取消第 1、2 步已经拥有的范围。

当前登录人的 `admin_id` 只取 Session `aid`。团队、组织、角色、启用状态在第 3 步重新查 `admin` 表。不使用客户端提交的员工资料，也不把权限结果写入 Session 或 Redis。

---

## 12. 团队及组织数据隔离方案

授权记录只存 `admin_id`，不存姓名，不存「疯狂蚂蚁」。员工改名后仍指向同一人。

订单范围继续使用 `crm_client_order.pr_user` 文本，与现有检查订单一致。历史订单如果还写着旧姓名，会匹配不上。`pr_user_id` 列在订单表中存在，但 `search()` 没有用它。本次不改这个历史口径。

组织字段现有格式是逗号包裹，例如吴银霞的 `,豫工,`。`Common::getOrg()` 第 403–406 行按逗号拆开，`getOrgWhere()` 第 408–418 行用等值或 `%,组织,%` 匹配。新扩展的团队用户名查询应复用这套拆分，要求可见员工的 `org` 与授权员工的 `org` 至少有一个相同标记。

不能只按 `team_name` 相等。本地目前没有「同一团队名、不同 org」的员工，`COUNT` 为 0，所以现有数据看不出跨组织泄漏。代码仍要加上组织条件。group 17、18 的旧查询继续只按 `team_name`，本次不顺手修改。

团队用户名建议与 group 17、18 一样，不按 group_id 再滤一层，这样主管能看到本团队产品经理、普通员工、普工加检委的订单。差异只多一条组织交集。当前疯狂蚂蚁 8 人都是 `,豫工,`，组织条件不会把他们滤掉。

授权员工本人 `is_open!=1` 时，第 3 步不生效。已停用同事的用户名是否仍留在团队名单里，建议与 group 17、18 一致：不按 `is_open` 排除同事。否则同事停用后，其历史订单会从团队视图消失，和旧团队规则不一致。这一点需要第二阶段确认，见第 25 节。

---

## 13. 历史订单及员工调换团队口径

当前检查订单的团队范围不是按订单保存时的 `team_name`，也不是按 `pr_user_id`。

group 17、18 的做法是：先找出 `admin.team_name` 等于查看人当前团队的用户名，再要求 `crm_client_order.pr_user` 落在这些用户名里。订单自己的 `team_name` 只在用户主动筛选团队时作为附加收窄条件（`search()` 第 137–141 行），不是权限边界。

建议新扩展沿用这个口径，并加上第 12 节的组织交集。不建议改成按订单快照团队，否则会和角色 17、18 的现有页面不一致，也会把「人已调走、订单团队名还是旧团队」的订单继续暴露给原团队。

按这个口径，实际效果是：

| 情况 | 扩展开启后的结果 |
|---|---|
| 吴银霞仍在疯狂蚂蚁 | 看到当前团队成员用户名下的审核通过订单。本地现有结果是她自己的 3 条加上拜云梦的 1 条 |
| 以后调到其他团队 | 每次请求读新的 `team_name` 和 `org`，只能看新团队。原团队订单不再通过这条授权看到 |
| 同事调出疯狂蚂蚁 | 同事当前用户名不再属于该团队，其订单不再出现，即使订单快照团队仍是疯狂蚂蚁 |
| 同事改名 | 旧 `pr_user` 文本匹配不到新用户名。本次不修 |
| 订单团队快照与当前员工团队不一致 | 现有本地疯狂蚂蚁数据为 0 条。一旦以后出现，以当前员工团队的 `pr_user` 为准，不按快照放行 |
| 授权员工停用 | 扩展不生效，回到原本人范围 |
| 团队或组织为空 | 扩展不生效，回到原本人范围 |

本地现有 4 条与快照 4 条一致，不能当作两种口径永远相同。第二阶段按「当前团队成员的 `pr_user`」验收。

---

## 14. 后台配置页面设计

尚未开发。入口使用现有菜单：客户管理 → 检查权限配置。页面用现有 Layui，不引入新框架。模板建议 `application/admin/view/client/check_permission_config.html`。

### 14.1 页面内容

顶部标题「检查权限配置」。说明写明：开启后可查看本人当前所属团队的审核通过订单；关闭后恢复原有检查订单范围；不改变角色和团队。

查询区：员工姓名、权限状态（全部 / 开启 / 关闭）、查询、重置。

操作区：「新增授权员工」打开 layer。弹窗字段：

- 员工下拉，可搜索。选项来自候选接口，提交值只有 `admin_id`。
- 角色、团队由选中员工的接口数据只读展示。保存时后端忽略客户端传来的姓名、角色、团队，按 `admin_id` 重查。
- 权限类型固定显示「检查本团队订单」，提交值只允许 `check_order_team`。
- 状态默认关闭。
- 保存、取消。

### 14.2 可新增员工的后端条件

与现有数据兼容，建议全部在服务端检查：

- `admin_id` 为正整数，员工存在，`is_open=1`。
- 角色规则包含节点 344，确认拥有检查订单菜单。
- `team_name` 非空。
- 不给已经有相同或更高订单范围的人建扩展：admin_id 属于 `[1, 395, 391, 405, 407]`，或者 group_id 属于 `[17, 18]` 且团队非空。
- 吴银霞满足条件。叶诗龙没有检查订单菜单且团队为空，不会出现在候选列表。李剪阁是 group 17，已有角色团队权限，不作为候选。拜云梦、李燕慧、张二凤如果满足菜单、启用、团队非空，可以出现在候选列表里，但不会自动授权，也不会写回 PHP 白名单。

### 14.3 列表字段

序号、姓名、员工 ID、角色、当前团队、权限类型、开关、原有订单查看范围、当前实际订单查看范围、创建时间、最后修改时间、最后操作人。

姓名、角色、团队实时联查 `admin`、`auth_group`，不写入新表。原有范围按第 11 节的第 1、2、4 步计算，不把扩展算进去。当前实际范围按完整 4 步计算。最后操作人用 `updated_by` 联查管理员姓名。

员工已停用、记录对应的员工不存在、团队为空时：

- 列表仍显示该行。
- 姓名或团队列标明「已停用」「员工不存在」或「团队为空」。
- 当前实际范围显示为原有范围，因为扩展不会生效。
- 开关仍允许管理员关闭。不提供物理删除。

---

## 15. 前端开关交互方案

样式复用员工列表的 Layui switch：`application/admin/view/auth/admin_list.html` 第 22–27 行、第 55–67 行，`lay-skin="switch"`，文案「开启|关闭」。

员工列表这段在失败时没有把开关拨回去。本次不能照搬这个缺口。

建议：

- 开关变更后先 `layer.confirm`。开启文案说明将扩大为本人当前团队的审核通过订单。关闭文案说明将恢复原有检查订单范围。
- 取消或关闭弹窗：把 checkbox 设回原状态并 `form.render('checkbox')`。
- 确认后发 POST。请求未返回前禁用该开关，避免连点。
- 返回成功后再保持新状态，并刷新该行的「当前实际范围」和修改时间。
- 返回失败、网络错误：恢复原状态并提示。不允许界面已开启而数据库仍是关闭。
- 新增弹窗同样在提交期间禁用保存按钮。重复新增由唯一索引兜底，并提示「该员工已有此权限配置」。

关闭只更新 `is_enabled=0`、`updated_by`、`updated_at`，不删除行。

---

## 16. 新增后端接口设计

方法放在 `Client` 控制器，名称使用现有驼峰风格。均尚未实现。

| 方法 | 用途 | 请求 |
|---|---|---|
| `checkPermissionConfig()` | 配置页 | GET 渲染模板。POST 可走列表，或列表单独用下一个方法 |
| `getCheckUserPermissionList()` | 授权记录分页 | POST |
| `getCheckPermissionCandidates()` | 可新增员工 | POST |
| `addCheckUserPermission()` | 新增，默认 `is_enabled=0` | 仅 POST |
| `updateCheckUserPermissionStatus()` | 按记录 ID 开或关 | 仅 POST |

列表 JSON 与现有 Layui 表格对齐。`Auth::adminList()` 成功时使用 `code=0`、`msg`、`data`（`Auth.php` 第 127 行）。检查订单列表同样是 `code=0`。建议配置列表返回：

```text
code: 0
msg: 获取成功
count: 总数
data: 行数组
```

写入成功也返回 `code=0`。失败返回 `code=1` 和可直接展示的中文说明。项目里删除类接口有的用 `code=1` 表示成功，配置页不要混用，避免开关把失败当成成功。

写入接口不修改 `admin`、`auth_group`、`auth_rule`，不修改任何 PHP 白名单。

---

## 17. 超级管理员权限及安全校验方案

所有新方法开头：

1. 依赖 `Common::initialize()` 的登录检查。
2. 再读 Session `aid`。不是整数 1 就拒绝。不看 `group_id`，不看前端是否隐藏按钮，不看节点是否缺失。
3. 写入接口拒绝非 POST。
4. `admin_id` 必须是正整数。目标员工必须真实存在。更新时记录 ID 必须真实存在，且 `permission_key` 已经是 `check_order_team`。
5. 客户端传入的 `permission_key` 只允许 `check_order_team`。`is_enabled` 只允许 0 或 1。
6. `created_by`、`updated_by` 固定为当前 `aid`。忽略客户端传来的操作人、时间、姓名、角色、团队。
7. 使用 ThinkPHP 查询构造器，不拼接原始 SQL。
8. 新增撞上 `uk_admin_permission` 时返回明确的重复提示，不插第二条。
9. 异常只返回「操作失败，请稍后重试」，不把数据库异常、SQL、连接信息返回给浏览器。

项目没有全局 CSRF。发货模块使用各自的 Session 令牌。建议本功能采用最小方案：配置页 GET 时生成随机令牌放入 Session，三个写入接口要求 POST 带上该令牌，并用 `hash_equals` 比较。令牌不对则拒绝。不改其他模块。

连续点击由前端禁用加唯一索引共同处理。开关更新按主键更新一行，重复提交同一状态保持幂等。

---

## 18. 客户详情和跟进只读桥接影响分析

这是本次最需要隔离的既有链路。

`ClientFollowService::canReadClientFollow()` 第 281–339 行的只读通道依次是：能操作客户、能管理全部订单、全部客户列表可见、检查客户可见、最后 `canReadByVisibleCheckOrder()`。

`canReadByVisibleCheckOrder()` 第 346–427 行调用 `getAllowedUsernames()`，再查找该客户联系方式能否唯一对应到一条 `check_status=2` 且 `pr_user` 在可见用户名中的订单。

`canViewClientDetail()` 第 100–113 行把整个只读判断交给 `canReadClientFollow()`。调用点：

- `Client::details()` 第 3869 行，独立客户详情页。
- `Client::historyApprovedOrders()` 第 3906 行，详情页里的历史成交订单。
- `Client::getClientDetailAndComments()` 第 5832 行。
- `Client::getClientCommentsPage()` 第 6117 行。

检查订单页已经依赖其中一部分：

1. 列表最新跟进依赖 `appendLatestFollowFields()` → `canReadClientFollow()`。要显示本团队订单的最新跟进，这一跳必须能根据「订单已经在检查订单范围内」放行，但不能因此放行独立详情。
2. 悬浮最近 10 条走 `getCheckOrderRecentFollows()`，只认 `order_id`。扩展可见用户名并在订单校验通过后允许读取，即可工作，不需要打开 `Client/details`。
3. 「全部跟进」在解析出 `leads_id` 之后，弹窗会读取客户名称、产品、主号、辅号（`client_follow_dialogs.js` 第 1156–1160 行）以及跟进分页。这是检查订单页原有只读能力。它必须带 `order_id` 重新校验，不能变成只凭客户 ID 就能打开。
4. 检查客户列表使用 `getCheckClientAllowedUsernames()`，不经过 `getAllowedUsernames()`。按第 10 节实现时，列表范围不变。
5. 独立客户详情和历史成交订单不增加 `order_id` 入口，因此不会因为团队订单权限被打开。
6. 写跟进、编辑跟进、删除跟进仍走 `resolveFollowRole()`、`canEditFollowCommentRow()` 和删除权限。检查订单页初始化还设置了 `enableRankEdit: false`、`enableDelete: false`（`check_order.html` 第 726–727 行）。团队扩展不增加写权限。直接调用保存接口时，写权限判断也不读新表。
7. 关闭授权后，下一次请求不再把团队用户名算进检查订单范围。悬浮跟进、列表跟进和带 `order_id` 的弹窗都会重新校验，派生只读一并收回。已经显示在浏览器里的旧数据要刷新后才消失。

如果错误地把扩展放进默认的 `getAllowedUsernames()`，派生读取会变成：知道或猜到客户 ID，就可以打开该客户详情、历史订单和全部跟进，只要这个客户能关联到本团队一张审核通过订单。这是本次明确要避免的结果。

按推荐方案，开启后实际增加的只读能力是：

- 检查订单列表中的本团队审核通过订单，以及同一筛选条件下的金额、利润、询盘数、成单率。
- 这些订单行上的产品明细、现有凭证图、最新跟进文字。
- 这些订单的悬浮最近 10 条跟进。
- 从这些订单点进「全部跟进」时，弹窗中的客户名称、产品、主号、辅号和跟进内容。主号和辅号是派生读取，不是检查客户列表开放。
- 从这些订单点进现有「订单详情」时，能打开 `Order/details`。该接口今天就已经不校验负责人。团队订单出现在列表后，按钮会带上这些订单 ID。本次不修改该接口。

不会增加的能力：

- 检查客户列表、检查客户导出、检查客户转移。
- 不带有效且属于可见范围的 `order_id` 时，独立客户详情、历史成交订单、跟进详情和跟进分页。
- 跟进的新增、修改、删除，客户级别修改。
- 订单编辑、审核、删除、打印、导出。
- 其他团队、其他组织的订单。

`ClientFollowService.php` 在推荐方案下不需要修改。桥接继续调用未扩展的 `getAllowedUsernames()`。隔离放在检查订单专用方法和两个弹窗接口的 `order_id` 分支上。

---

## 19. 权限即时生效及性能分析

不把授权写入 Redis，不写入登录 Session。每次相关请求查询新表。

- 管理员开启或关闭后，员工下一次列表查询或刷新即使用新状态，不必重新登录。
- 跟进悬浮、全部跟进、订单解析同一次之后的新请求也会重新查询。
- 浏览器里已经渲染的表格不会自动清空。需要员工再次查询或刷新。这是本次方案的限制。

允许同一次 PHP 请求内把「是否开启」和「团队用户名」放在 Service 实例属性里。请求结束对象销毁，不跨请求保留。

查询方式：

- 判断单个员工使用 `uk_admin_permission (admin_id, permission_key)` 点查，不是全表扫描。
- `idx_permission_enabled` 供后台按权限类型和开关筛选，不用于每次打开检查订单。
- 一次 `search()` 只计算一次可见用户名，再交给订单聚合、分页、询盘统计和跟进批量查询。
- 最新跟进现有实现已经按本页客户 ID 批量查评论，并有请求内缓存（`appendLatestFollowFields()` 第 562–576 行，`cachedCheckOrderAllowedUsernames()` 第 479 行）。不要在扩展逻辑里对每一行再查权限表。

未开启时，检查订单大约多 1 次唯一索引查询。开启时大约再多 1 次员工主键查询和 1 次团队用户名查询。相对现有订单聚合，这个增量可以接受。

---

## 20. 预计修改和新增文件清单

本阶段没有创建或修改下列业务文件。

### 20.1 预计必须修改的现有文件

| 文件 | 职责与改法 |
|---|---|
| `application/admin/controller/Client.php` | 新增 5 个配置方法，每个都校验 `aid===1`。`getCheckOrderAllowedUsernames()` 改为调用检查订单专用可见范围。`getClientDetailAndComments()`、`getClientCommentsPage()` 增加可选 `order_id` 校验。不改检查客户方法 |
| `application/admin/service/CheckOrderService.php` | 新增 `getCheckOrderVisibleUsernames()`。列表跟进和 `resolveOrderClientForFollow()` 承认「已在本次检查订单范围内」的只读。不改共享算法的默认返回，不改统计公式 |
| `application/admin/view/client/check_order.html` | 「全部跟进」把当前行 `order_id` 传给弹窗。不改列、筛选和统计展示 |
| `public/static/admin/js/client_follow_dialogs.js` | `openAllFollowDialog` 与跟进分页增加可选 `order_id`。未传入时请求参数与现在一致 |

### 20.2 预计必须新增的文件

| 文件 | 职责 |
|---|---|
| `application/admin/service/CheckUserPermissionService.php` | 新表读写、候选员工、开关、有效权限判断、团队加组织的用户名。控制器只编排，不写这些规则 |
| `application/admin/model/CheckUserPermission.php` | 薄模型，对应 `crm_check_user_permission`。按项目分层，表查询放 Model，Service 做业务判断。不在 Controller 里直接查这张表 |
| `application/admin/view/client/check_permission_config.html` | 配置页。由 `checkPermissionConfig()` 默认 `fetch()` 加载 |

模型建议单独创建。现有 `CheckOrderService` 里大量 `Db::name()` 是历史写法。这次是一张新表，用模型更符合 `Controller → Service → Model`。模型只做按条件查询和写入，不写页面，不判断检查订单业务。

### 20.3 可能需要修改的文件

无。若第二阶段确认「全部跟进」不需要展示主号和辅号，才需要再收窄弹窗字段。默认按现有弹窗字段保留，因此不把公共弹窗模板列入修改。

### 20.4 明确不需要修改的文件

- `ClientFollowService.php`：桥接继续使用未扩展的 `getAllowedUsernames()`。
- `OrderService.php`、`Order.php`：我的订单、待审核、`Order/details` 保持原样。
- `Common.php`、`Index.php`、`Auth.php`：不改菜单渲染，不改全局鉴权。
- 检查客户模板 `application/admin/view/checkclient/index.html`。
- `admin`、`auth_group`、`auth_rule` 的数据。
- 旧表 `crm_check_permission_config`。
- Redis 相关代码。

不需要新增或修改数据库结构。

---

## 21. 第二阶段具体实施步骤

等待确认后再做。建议顺序：

1. 新增模型和服务，先完成读取与校验，不接检查订单。
2. 在 `Client` 中增加配置页和 4 个接口，仅 `aid=1` 可访问。
3. 完成配置页的查询、新增、开关和失败回滚。
4. 增加 `getCheckOrderVisibleUsernames()`，并让 `getCheckOrderAllowedUsernames()` 使用它。
5. 调整检查订单列表跟进和 `resolveOrderClientForFollow()` 的只读判断。
6. 给两个跟进弹窗接口加上 `order_id` 绑定，并改检查订单页与公共脚本的可选参数。
7. 用第 22 节做本地验证。不把 374 写进 PHP。授权通过页面插入。
8. 确认无误后，再按第 23 节部署。本阶段分析不包含部署。

实施时不恢复 350、375、387 的硬编码权限，不修改 6 人、5 人名单，不实现 `check_order_all`、`check_client_team` 等其他键。

---

## 22. 完整本地测试方案

本阶段只设计，不执行会写入数据库的测试。下面的开启、关闭场景留到第二阶段，由 admin 在配置页操作本地库。

### A. 吴银霞（374，group 11，疯狂蚂蚁）

1. 无授权记录：检查订单只有本人 3 条审核通过订单。业务员下拉只有自己。
2. 有记录但 `is_enabled=0`：仍只有本人。
3. 开启后：看到本团队审核通过订单。按当前数据应包含拜云梦那 1 条，合计 4 条。不看到其他团队。
4. 业务员选择本团队其他有订单的人员：能查到该人的审核通过订单。
5. 构造或手选不在可见名单中的业务员：接口返回空，不报出未授权订单。
6. 团队下拉选择其他团队：结果为空，范围不被扩大。
7. 再次关闭：回到本人 3 条。数据库行还在，`is_enabled=0`。
8. 检查客户列表在开启前后一致，仍只看本人客户范围。
9. 检查订单页没有打印、导出、编辑、审核、删除入口；直接请求对应写接口也不能靠新权限成功。
10. 不能新增、修改、删除本团队客户的跟进。
11. 开关后不重新登录，下一次查询即变化。
12. 成交金额、利润、询盘数、成单率与列表使用同一可见用户名。不改变计算公式。
13. 本团队订单能显示最新跟进和悬浮 10 条。「全部跟进」只能在带有该订单 ID 且客户匹配时打开。
14. 直接打开 `Client/details?id=其他客户`、不带 `order_id` 调用跟进详情和历史成交订单，结果与开启前相同。

### B. 原有特殊权限

检查客户全员仍只有：admin（1）、李营（395）、范文清（391）、李鹏（405）、叶诗龙（392）、乔亚锋（407）。

检查订单跨团队仍只有：admin（1）、李营（395）、范文清（391）、李鹏（405）、乔亚锋（407）。

叶诗龙没有检查订单跨团队，也没有检查订单菜单。

李燕慧、拜云梦、张二凤不在任何检查白名单中。拜云梦的订单只是在吴银霞开启团队权限后，作为疯狂蚂蚁成员订单被吴银霞看到。拜云梦本人登录仍然只看自己的订单。

给上述 5 名跨团队人员插入一条 `is_enabled=0` 的扩展记录时，他们的跨团队范围必须保持不变。group 17、18 同理。

### C. 其他员工

- 李剪阁（377，group 17，疯狂蚂蚁）仍按角色看本团队，不依赖新表。
- 未配置扩展的主管，例如其他 group 11，仍只看本人。
- 普通员工 group 10 仍只看本人。
- 财务、售后、运营等未进入新逻辑的角色保持原兜底。
- 客户转移仍只有 admin 与李营。导出仍只有超级管理员口径加叶诗龙。检查订单打印导出仍只有 admin 的现有按钮。
- 协同人原有权限不变。

### D. 配置安全

- admin 可打开配置页。
- 非 admin 看不到菜单。直接访问页面和四个接口都被拒绝。
- 用 group_id=1 但 aid 不是 1 的身份也不能调用。当前若没有这种账号，用构造 Session 不在本阶段做；第二阶段至少用另一名主管账号直接请求 URL。
- 非法员工 ID、不存在的员工、非法 `permission_key`、`is_enabled` 为 2 或其他值，均拒绝。
- 重复新增被拒绝，表中仍只有一行。
- GET 不能新增或改状态。
- 员工停用后，即使 `is_enabled=1`，检查订单也不扩大。
- 团队改为空后，扩展不生效。再改回团队后，不重新登录即可按新团队生效。
- 权限查询异常时退回原范围。第二阶段可用错误表名的临时代码在本地验证后立刻改回，不部署。
- 调团后只看新团队。
- 跨组织同名团队：本地当前没有这种数据。第二阶段若要实测，应在测试库临时造两名不同 `org`、相同 `team_name` 的员工，验证后删除。不能用现有正式业务数据硬改组织。
- 客户端额外提交 `created_by`、姓名或团队，后端以数据库和 Session `aid` 为准。

### E. 数据与界面

- 开启、关闭后的 `is_enabled`、`created_by`、`updated_by`、`created_at`、`updated_at` 正确。
- 取消确认、保存失败时开关回到原状态。
- 连点不会产生第二行。
- 关闭不物理删除。
- 页面为现有 Layui 风格。
- 对改动的 PHP 文件做语法检查。
- `git diff` 只包含第 20 节列出的文件。

---

## 23. 正式部署方案

本阶段不部署。第二阶段本地测试通过后建议：

1. 正式库的表已由人工建好。部署时不执行建表、不执行 ALTER、不预先插入吴银霞的授权。
2. 只上传第 20 节的 PHP、HTML、JS。不覆盖 `config/database.php`，不改菜单、角色、员工。
3. 不刷新 Redis 权限，因为新权限不进缓存。若线上有模板或 OPcache，按现有发布方式使 PHP 和静态文件生效即可。
4. 用 admin 登录正式系统，打开「检查权限配置」，新增吴银霞，确认默认关闭，再人工开启。
5. 用吴银霞账号刷新检查订单，确认范围变为本团队审核通过订单；再看检查客户，确认没有扩大。
6. 不在部署脚本里写死 admin_id=374。

---

## 24. 回滚方案

1. 代码回滚到部署前版本。回滚后检查订单不再读取新表，即使 `is_enabled` 仍为 1，团队扩展也会立即停止。员工需刷新页面。
2. 如需先停用而不回滚代码：admin 在配置页关闭开关，或在维护窗口把对应行 `is_enabled` 更新为 0。不要用删除白名单的方式处理，因为新功能不在白名单里。
3. 保留数据表和已有记录，不 DROP。记录留着不影响旧代码。
4. 不回滚 `96eec74` 的 3 人撤销，不恢复旧白名单。
5. 不删除菜单节点 385。

---

## 25. 潜在风险及需要确认的问题

1. 「全部跟进」会显示该订单关联客户的主号和辅号。这是现有弹窗字段。建议保留，并仅在订单 ID 校验通过时显示。若希望团队权限连弹窗电话也不要看，需要第二阶段再收窄字段。
2. 检查订单上的「订单详情」打开 `Order/details`，该方法目前按 ID 读取、不校验负责人。建议本次仍不改 `Order.php`。团队订单进入列表后，这个按钮会打开对应订单的只读详情页。
3. 停用同事的历史订单：建议与 group 17、18 一样仍按用户名可见。若要求停用同事的订单立即从团队视图消失，会和旧角色团队口径不同，需要明确后再改。
4. 本地没有跨组织同名团队，组织隔离没有现成样本。代码会按组织交集实现，实测需要第二阶段的临时数据或代码审查。
5. 新增授权默认关闭，必须再点一次开关才生效。这是需求中的默认状态。
6. 吴银霞开启后会看到拜云梦的 1 条审核通过订单。这不是恢复拜云梦的跨团队权限。
7. 浏览器中已打开的列表不会在关闭权限时自动消失，必须再次查询。
8. `Client/checkOrderSearch` 等旧接口没有独立菜单节点，已登录用户可能直接请求。它们今天也只返回调用者自己的原有范围。新扩展只在服务端重新计算后的可见用户名里生效，不会因为这个旧缺口返回全部订单。本次不重构这套全局鉴权。
9. 订单仍按 `pr_user` 姓名匹配。改名造成的历史订单遗漏本次不修。

除第 1、2、3 点希望在开工前确认外，其余按本报告的推荐方案实施即可。没有发现必须改表、改菜单或恢复旧白名单的问题。

---

## 26. 第一阶段文件修改范围及最终 Git 状态

第一阶段允许新增的只有本报告。

没有修改 PHP、HTML、CSS、JavaScript。没有新增控制器、Service、Model、View 业务文件。没有执行 INSERT、UPDATE、DELETE、ALTER、DROP。没有插入吴银霞的授权。没有修改员工、角色、菜单、Redis、Session。没有提交或推送。

分析开始时：

- 分支 `master`
- HEAD `96eec74`
- 工作区干净

写入本报告后已再次核对 Git：分支仍是 `master`，HEAD 仍是 `96eec74`。未跟踪文件只有：

`内贸CRM_检查订单员工级本团队权限扩展功能分析报告.md`

没有已修改的业务文件。本地 `crm_check_user_permission` 仍为 0 行。
