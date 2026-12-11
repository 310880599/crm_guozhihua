# 内贸CRM——检查订单员工级本团队权限扩展功能实施报告

阶段：第二阶段，本地代码实施与非破坏性验证。  
实施日期：2026-12-11。  
本阶段没有提交 Git，没有推送远程，没有部署正式服务器，没有修改数据库结构，没有改动除 `crm_check_user_permission` 以外的业务表。

---

## 1. 本次业务需求

为员工增加可配置的检查订单本团队查看权限，权限类型只有 `check_order_team`。

开启后，该员工可以查看自己当前所属团队、且组织标记有交集的同事负责的审核通过订单，以及同一范围内的成交金额、利润、询盘数量和成单率，并可以查看这些订单派生的必要跟进只读信息。

关闭后保留授权记录，只把 `is_enabled` 改为 0，下一次请求恢复该员工原有检查订单范围。不要求重新登录，不删除原有菜单权限，不增加检查客户、客户或订单写入、打印、导出权限。

首个使用人是吴银霞（admin_id=374，group_id=11，主管，团队疯狂蚂蚁，组织 `,豫工,`）。功能没有把 374 写进 PHP。

## 2. 实际工作区及版本基线

| 项 | 结果 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 分支 | `master`，跟踪 `github3/master` |
| HEAD | `96eec74b8ed6f3f8e81695f132972b572b29bed5` |
| 提交说明 | 检查客户和检查订单，去除李燕慧和拜云梦和张二凤的权限 |
| 本地库 | `crmneimao`，`127.0.0.1:3306` |
| 实施前工作区 | 只有未跟踪的第一阶段分析报告，没有其他业务改动 |

实施前已重新核对 Git。没有覆盖其他未提交业务修改。

## 3. 数据库结构核实结果

本地只读核对 `SHOW COLUMNS` 与 `SHOW INDEX`。

| 项 | 结果 |
|---|---|
| 表 | `crm_check_user_permission` |
| 字段 | `id`、`admin_id`、`permission_key`、`is_enabled`、`created_by`、`updated_by`、`created_at`、`updated_at` |
| 索引 | `PRIMARY`、`uk_admin_permission`、`idx_permission_enabled` |
| 实施前行数 | 0 |
| 结构变更 | 无。没有执行建表或 ALTER |

`created_at`、`updated_at` 由数据库默认值维护。模型写入时不把它们转成 Unix 时间戳。实测新增记录的 `created_at` 为 `2026-12-11 15:44:24` 这种 datetime 字符串。

## 4. 第一阶段技术方案及本次确认的业务口径

采用第一阶段方案 C：新增独立权限服务，不改 `getAllowedUsernames()` 的默认结果。检查订单专用方法 `getCheckOrderVisibleUsernames()` 才读取新表。

本次按已确认口径实施：

1. 全部跟进弹窗仍显示客户名称、产品名称、主电话、辅助电话和跟进记录。扩展读取必须同时通过订单范围校验和订单与客户的唯一关联校验。不凭单独的 `leads_id` 或前端来源标识放行。独立客户详情和历史成交订单不增加入口。
2. 继续使用现有 `Order/details`。没有修改 `Order.php`。该接口原有的负责人校验不足问题本次没有修复，也不能视为已经具备团队隔离。
3. 计算团队成员时不因同事 `is_open=0` 排除历史订单。授权员工本人必须启用。订单仍必须 `check_status=2`。原有历史订单和统计公式没有改。

## 5. 实际修改及新增文件清单

修改 4 个现有业务文件：

1. `application/admin/controller/Client.php`
2. `application/admin/service/CheckOrderService.php`
3. `application/admin/view/client/check_order.html`
4. `public/static/admin/js/client_follow_dialogs.js`

新增 3 个业务文件：

1. `application/admin/model/CheckUserPermission.php`
2. `application/admin/service/CheckUserPermissionService.php`
3. `application/admin/view/client/check_permission_config.html`

另新增本报告。没有修改 `ClientFollowService.php`、`OrderService.php`、`Order.php`、`Common.php`、`Index.php`、`Auth.php`、检查客户模板、全局样式、数据库配置或 Redis 配置。

## 6. 每个文件的修改内容及行号

### `application/admin/controller/Client.php`

- 第 17 行引入 `CheckUserPermissionService`。
- 第 679–683 行：`getCheckOrderAllowedUsernames()` 改为调用 `CheckOrderService::getCheckOrderVisibleUsernames()`。检查客户名单仍在第 618 行和第 672 行，没有改。
- 第 1096–1218 行：新增配置页和四个接口。
- 第 1220–1266 行：订单绑定的跟进只读判断，以及扩展权限下的精简客户字段返回。
- 第 1268–1336 行：超级管理员判断和本功能独立 CSRF。
- 第 6070–6076 行：`getClientDetailAndComments()` 在原权限不通过时，才按可选 `order_id` 走扩展只读。
- 第 6359–6364 行：`getClientCommentsPage()` 使用同一规则。未通过扩展校验时仍拒绝；原客户权限通过时保持原查询。
- `details()` 仍在第 4086 行，`historyApprovedOrders()` 仍在第 4122 行，都没有增加 `order_id` 入口。

### `application/admin/service/CheckOrderService.php`

- 第 80–82 行：可见用户名和当前用户名都为空时，`search()` 直接返回空表，避免只剩 `check_status=2` 变成全员订单。
- 第 584–626 行：`appendLatestFollowFields()` 保留原 `canReadClientFollow()`。只有服务端重新确认订单属于有效团队范围，且客户关联一致时，才补一次只读。
- 第 713–722 行：`getAllowedUsernames()` 的 5 人名单和返回逻辑未改。
- 第 729–776 行：新增 `getCheckOrderVisibleUsernames()`。
- 第 782–841 行：`resolveAllowedUsernamesBySpecialAdminIds()` 的角色分组未改。团队角色仍是第 808 行的 `[17, 18]`，本人角色仍是第 809 行。
- 第 900–904 行：`resolveOrderClientForFollow()` 先走原只读，再允许有效团队扩展。
- 第 918–952 行：`allowsTeamOrderFollowRead()`，供全部跟进两个接口做订单绑定。
- 第 954 行起：`buildRestrictedFollowDialogClient()`，只组装弹窗需要的客户字段。

### `application/admin/view/client/check_order.html`

- 第 712 行：公共脚本增加 `?v=20261211-1`。
- 第 790 行：全部跟进改为 `openAllFollowDialog(leadsId, { order_id: orderId })`。

### `public/static/admin/js/client_follow_dialogs.js`

- 第 33 行：增加当前弹窗的 `currentOrderId`。
- 第 397–423 行：可选订单上下文只在订单 ID 大于 0 时加入请求。
- 第 1153–1249 行：`openAllFollowDialog(leadsId, orderContext)` 第二个参数可选。关闭弹窗、替换旧弹窗后清理该上下文。未传订单时请求参数与原来一致。

### 新增模型与服务

见第 7、8 节。配置页见第 11 节。

## 7. Model 层实现说明

`application/admin/model/CheckUserPermission.php` 只访问 `crm_check_user_permission`。

- `findByAdminAndPermission()` 第 18 行，按员工和权限类型点查，对应唯一索引。
- `insertDisabled()` 第 45 行，只写员工、权限类型、`is_enabled=0` 和操作人。时间字段留给数据库默认值。
- `updateEnabled()` 第 60 行，只更新 `is_enabled` 和 `updated_by`。`updated_at` 由数据库 `ON UPDATE` 维护。
- `paginateConfig()` 第 112 行，联查员工、角色和最后操作人，供配置列表使用。

模型不渲染页面，也不决定检查订单范围。

## 8. Service 层实现说明

`CheckUserPermissionService` 只处理 `check_order_team`。

有效扩展必须同时满足：员工存在、`is_open=1`、角色规则包含检查订单节点 344、团队非空、组织能解析出标记、授权记录存在且 `is_enabled=1`、团队用户名集合非空。

`getEffectiveTeamUsernames()` 第 131 行在查询失败、无记录或条件不成立时返回 `null`。检查订单调用方因此回退原有范围，不会取消负责人条件。

同一 PHP 请求内用静态缓存复用结果。新增和更新状态时清掉对应用户的缓存。不写 Redis，不写登录 Session。

## 9. 后台配置接口说明

入口仍是已有菜单：客户管理 → 检查权限配置，`Client/checkPermissionConfig`，auth_rule id=385。没有新增菜单，没有改 `auth_rule` 或 `auth_group`。

| 方法 | 行号 | 作用 |
|---|---|---|
| `checkPermissionConfig()` | 1096 | GET 渲染配置页并下发 CSRF |
| `getCheckUserPermissionList()` | 1114 | POST 分页列表，`code=0`、`msg=获取成功`、`count`、`data` |
| `getCheckPermissionCandidates()` | 1136 | POST 可新增员工 |
| `addCheckUserPermission()` | 1153 | 仅 POST，新增并固定关闭 |
| `updateCheckUserPermissionStatus()` | 1185 | 仅 POST，按记录主键开或关 |

失败返回非 0 状态码和中文说明。异常统一为「操作失败，请稍后重试」，不返回 SQL、堆栈或连接信息。

候选员工必须启用、拥有节点 344、团队和组织合法，并且不属于跨团队 5 人，也不属于已有团队查看能力的 group_id=17、18。已有同一权限记录的员工不再出现在候选里。

## 10. 超级管理员鉴权及 CSRF 防护

`CheckUserPermissionService::isStrictSuperAdminId()` 只接受整数 `1` 和字符串 `"1"`。`"01"`、`"1abc"`、浮点 `1.0`、布尔值、带空格的 `" 1"` 都拒绝。不使用 `group_id=1`。

配置页和四个接口都先做这个判断。未登录用户会被 `Common::initialize()` 转到登录页。已登录但不是 admin_id=1 的请求，由上述方法拒绝，不依赖菜单是否隐藏，也不依赖缺失权限节点时的默认放行。

写入接口使用独立 Session 键 `check_user_permission_csrf`。令牌为 `bin2hex(random_bytes(32))`，校验使用 `hash_equals`。实现位于 `Client::ensureCheckPermissionCsrfToken()` 第 1279 行和 `validateCheckPermissionCsrf()` 第 1311 行。没有改全局 CSRF。

`created_by`、`updated_by` 只取当前 Session 中的 admin_id。客户端传入的操作人、姓名、角色、团队和开关不会被新增接口用来打开权限。

## 11. 后台页面及开关交互说明

页面：`application/admin/view/client/check_permission_config.html`。

标题为「检查权限配置」。说明为：员工级检查订单权限扩展。开启后可以查看本人当前所属团队的审核通过订单，关闭后恢复原有权限。

查询区有员工姓名、权限状态（全部 / 开启 / 关闭）、查询和重置。工具栏有蓝色「新增授权员工」。弹窗内员工下拉支持搜索，角色和团队只读，权限类型固定显示「检查本团队订单」，默认状态显示「关闭」。

表格包含序号、姓名、员工 ID、角色、团队、权限类型、开关、原有范围、当前实际范围、状态说明、创建时间、最后修改时间和最后操作人。姓名、角色、团队和操作人实时联查，不写入权限表。

开关使用 Layui switch。开启和关闭都有规定的二次确认文案。取消、关闭弹窗、网络失败和后端失败都会把开关拨回原状态。请求期间禁用开关。保存成功后刷新当前页表格。新增提交期间禁用保存按钮。没有物理删除按钮。

员工停用、不存在、团队为空或组织无法解析时，记录仍显示，实际范围不会标成有效的本团队权限，关闭仍然允许。

## 12. 新增授权默认关闭机制

`addPermission()` 第 241 行不接收 `is_enabled`。`insertDisabled()` 固定写入 0。即使请求里带 `is_enabled=1`，控制器也不会把该值传给服务。

实测新增后数据库 `is_enabled=0`，重复新增返回「该员工已有此权限配置」，表中仍只有一行。开启必须再调用状态接口。

## 13. 检查订单专用权限调用链

`Client::getCheckOrderAllowedUsernames()` 第 679 行是检查订单的统一入口。以下读取都走它：

- `checkOrder()`
- `checkOrderSearch()`
- `resolveCheckOrderClientForFollow()`
- `getCheckOrderRecentFollows()`

`ClientFollowService` 仍调用未扩展的 `getAllowedUsernames()`。检查客户仍调用 `getCheckClientAllowedUsernames()`。

列表最新跟进在 `appendLatestFollowFields()` 内重新计算扩展范围，不信任订单行上的 `pr_user` 字符串单独授权。悬浮跟进仍只收 `order_id`，经 `resolveOrderClientForFollow()` 校验。全部跟进在解析出客户后，把 `order_id` 传给 `getClientDetailAndComments()` 和 `getClientCommentsPage()`。

## 14. 权限优先级

`getCheckOrderVisibleUsernames()` 第 729 行按下面顺序命中即返回：

1. 跨团队 5 人 `[1, 395, 391, 405, 407]`，返回原 `getAllowedUsernames()` 结果。此分支不读新表。
2. 数据库中的 group_id 为 17 或 18，且当前团队非空。返回原团队结果，不用本次组织条件收窄。
3. `check_order_team` 有效时，返回当前团队加组织交集的用户名。
4. 其他情况返回原本人范围。

原有权限优先。新表里的关闭记录不能取消第 1、2 步已经拥有的范围。

## 15. 团队及组织隔离方案

授权只存 `admin_id`。每次请求从 `admin` 表读取当前 `team_name` 和 `org`。

组织按逗号包裹标记拆分，`parseOrgTokens()` 第 93 行。可见同事必须至少有一个完全相同的组织标记。`,豫工,` 与 `,豫工机械,` 不会相交，避免用模糊搜索匹配组织名称的一部分。

团队用户名不按角色过滤，也不按同事 `is_open` 过滤。订单仍用 `pr_user` 文本匹配，并保持 `check_status=2`。业务员和团队筛选只在已授权用户名里收窄。

客户端传入的团队名不会参与授权计算。实测给吴银霞传入伪造团队「伪造团队」后，开启状态下可见用户名仍是数据库里的疯狂蚂蚁成员。

## 16. 原有白名单及角色权限保护结果

检查客户全员数组仍是 `Client.php` 第 618 行的 `[395, 391, 405, 392, 407]`，另有 admin_id=1 的原判断。

检查客户用户名数组仍是第 672 行的 `[1, 395, 391, 405, 407]`。叶诗龙 392 不在其中。

检查订单跨团队数组仍是 `CheckOrderService.php` 第 717 行的 `[1, 395, 391, 405, 407]`。

`ClientFollowService.php` 中的对应数组没有修改。李燕慧 350、拜云梦 375、张二凤 387 没有回到这些数组，也没有被自动写入或开启扩展权限。

实测：

- admin_id=395 的可见用户名与原方法一致，数量 79，权限表查询次数 0。
- admin_id=377（group_id=17，疯狂蚂蚁）的可见用户名与原方法一致，数量 8，权限表查询次数 0。

## 17. 客户详情及跟进只读权限隔离结果

原 `canReadClientFollow()` 通过时，详情和分页保持原来的返回结构。

只有原权限不通过，且下面条件全部成立时，才允许本次订单场景的只读：

1. 登录身份是规范的正整数 admin_id。
2. `check_order_team` 当前有效，包含节点 344。
3. 按真实 `order_id` 查到审核通过订单。
4. 订单负责人属于服务端计算的团队用户名。
5. 订单联系方式唯一解析出的客户 ID 与请求的 `leads_id` 一致。

扩展权限下，`buildRestrictedFollowDialogClient()` 只返回 `id`、`kh_name`、`product_name`、`main_phone`、`aux_phone`。详情接口的 `comments` 为空，跟进正文由分页接口提供。

未传 `order_id`、订单不存在、客户不匹配或授权已关闭时，不授予扩展读取。原负责人或协同人权限不因无效 `order_id` 被取消。

`details()` 和 `historyApprovedOrders()` 没有新入口。写跟进、编辑、删除、客户级别、转移、成交和删除客户的判断没有接入新表。

## 18. 空身份和空范围保护结果

`getCheckOrderVisibleUsernames()` 第 733 行：admin_id 和用户名都为空时返回空数组，不启用扩展。

`search()` 第 80 行：可见用户名和当前用户名都为空时返回空列表、0 金额、0 利润、0 询盘。实测该调用没有返回审核通过订单。

团队用户名计算结果为空时，扩展不生效，回退原范围，不会去掉 `pr_user` 条件。

## 19. 关闭权限即时生效机制

开关不写入 Session 或 Redis。每次请求读数据库。关闭后下一次 `getCheckOrderVisibleUsernames()` 回到本人用户名。

实测关闭后：

- 可见用户名恢复为「吴银霞」。
- `allowsTeamOrderFollowRead()` 对订单 153 返回 false。
- 悬浮最近跟进接口返回失败。

已经打开的浏览器表格要重新查询才会变。不需要退出登录。

## 20. 数据库查询次数及性能影响

未开启时，检查订单多一次按 `uk_admin_permission` 的点查。开启时再查当前员工和本团队成员。

实测在同一次进程中，先取可见用户名再取一条最新跟进，权限表 SQL 次数为 1。后续跟进使用请求内缓存，没有按订单行重复查权限表。

列表、统计、产品明细和凭证仍沿用原来的查询。筛选只能缩小范围。

## 21. 公共 JS 兼容性验证

`openAllFollowDialog()` 增加的订单参数是可选对象。我的订单、待审核订单、协同人客户继续只传 `leads_id`。我的客户、成交客户、检查客户使用各自页面里的同名函数，不经过这次修改的公共方法签名。

未传订单时，详情和分页请求不带 `order_id`。每个弹窗实例在打开时写入自己的 `currentOrderId`，关闭时清空。替换已打开弹窗时，先关闭旧层，再写入新的订单 ID，避免旧弹窗的结束回调清掉新上下文。

检查订单页脚本地址带 `?v=20261211-1`。其他页面仍引用不带版本号的地址；新脚本对它们保持原参数。本次没有改那些页面，也没有清空 Redis。

浏览器里逐页点击公共弹窗：未测，见第 27、28 节。

## 22. PHP 及 JavaScript 语法检查

| 检查 | 结果 |
|---|---|
| `php -l` 模型、两个服务、`Client.php` | 通过，PHP 7.4.3 |
| `node --check public/static/admin/js/client_follow_dialogs.js` | 通过 |
| `git diff --check` | 通过，无空白错误 |

## 23. 本地功能测试结果

测试通过 ThinkPHP 引导直接调用服务，并读取本地 `crmneimao`。没有修改员工、客户、订单或其他业务表。对比口径是 `check_status=2`，不按订单快照团队。

吴银霞本人审核通过订单 3 条，疯狂蚂蚁当前团队 4 条。多出的 1 条负责人是拜云梦，订单 ID 153。四条订单的 `order_time` 都在 2026 年 3 月。页面默认「本月」，2026 年 12 月这组订单数量是 0。验收时要把时间改成「今年」。

| 项 | 结果 | 标记 |
|---|---|---|
| 无授权时仅本人，列表 3 条，与 SQL 一致 | 通过 | PASS |
| 新增默认 `is_enabled=0` | 通过 | PASS |
| 关闭状态下列表仍为 3 条 | 通过 | PASS |
| 开启后列表 4 条，金额、利润与同一 `pr_user` 集合的 SQL 合计一致 | 通过 | PASS |
| 成单率等于返回值中的订单数 / 询盘数，公式未改 | 通过 | PASS |
| 业务员选择拜云梦，结果 1 条 | 通过 | PASS |
| 其他团队业务员、其他团队名称，结果 0 条 | 通过 | PASS |
| 伪造客户端团队名不能改变可见用户名 | 通过 | PASS |
| 订单 153 在开启后允许订单绑定跟进，客户 ID 51 | 通过 | PASS |
| 错误客户 ID、缺少订单 ID | 拒绝 | PASS |
| 该客户跟进记录数为 0。最新跟进状态为 `empty`（暂无跟进记录），悬浮接口成功且列表长度为 0 | 权限通过，无正文可展示 | PASS |
| 关闭后订单范围和派生跟进同时收回 | 通过 | PASS |
| 同一次进程内关闭后立即生效，未重新登录 | 通过 | PASS |

四条审核通过订单关联客户的未删除跟进都是 0 条，因此没有真实跟进正文和多页分页可供运行验证。

## 24. 安全测试及权限回归结果

| 项 | 结果 | 标记 |
|---|---|---|
| 整数 1 和字符串 `"1"` 通过，`01`、`1abc`、浮点、布尔、空格被拒绝 | 通过 | PASS |
| CSRF 令牌格式和 `hash_equals` 匹配 / 不匹配 | 通过 | PASS |
| 跨团队员工 395、角色团队员工 377、无团队的 392、非法 ID 不能新增 | 通过 | PASS |
| 重复新增不产生第二行 | 通过 | PASS |
| 非法状态、不存在的记录被拒绝；重复开启、重复关闭保持幂等 | 通过 | PASS |
| 关闭不删除行，`created_by` 和 `created_at` 不变 | 通过 | PASS |
| 395、377 的原可见范围不变，且不查询新表 | 通过 | PASS |
| 空身份不返回全员订单 | 通过 | PASS |
| 组织标记部分重叠不会相交 | 通过 | PASS |
| 团队外普通员工 admin_id=325 即使订单行写成吴银霞，最新跟进仍为 `forbidden` | 通过 | PASS |
| 未登录访问配置页、列表、候选、新增、改状态、检查订单 | HTTP 302 到 `/admin/login/index.html` | PASS |
| 吴银霞 admin 行的姓名、角色、团队、组织、启用状态在测试前后一致 | 通过 | PASS |
| 6 人、5 人数组和已撤销 3 人的源码位置 | 与基线一致 | STATIC |
| 已登录普通员工直接调用接口 | 代码会拒绝非严格 admin_id=1；没有使用真实员工 Session 做 HTTP | NOT TESTED |
| 配置页开关的取消、断网和失败回拨 | 代码已实现；浏览器未点击 | NOT TESTED |
| 同一团队名、不同组织的在职员工 | 本地分组统计为 0，没有现成样本 | NOT TESTED |
| 疯狂蚂蚁停用同事 | 当前 0 人。代码与 group 17/18 一样不按 `is_open` 排除同事 | STATIC |
| 调团后的范围 | 每次读数据库当前团队。没有改员工团队做实测 | STATIC |

未登录 HTTP 使用临时 `php -S 127.0.0.1:8099`，验证后已停止。phpstudy 的 `guoneizuixinone.hnyugong.com` 当时没有在 80 端口接受连接。

## 25. 本地权限表最终数据状态

测试结束后只保留一行，状态为关闭：

| 字段 | 值 |
|---|---|
| id | 5 |
| admin_id | 374 |
| permission_key | `check_order_team` |
| is_enabled | 0 |
| created_by | 1 |
| updated_by | 1 |
| created_at | 2026-12-11 15:44:24 |
| updated_at | 2026-12-11 15:44:25 |
| 总行数 | 1 |

没有其他员工的测试授权。正式库没有插入记录。

## 26. 已发现但暂缓修复的历史权限风险

`Order::details()` 仍按订单 ID 读取，前面没有负责人或团队校验。POST 保存仍会被原逻辑拒绝。本次没有修改 `Order.php`。

吴银霞开启本团队权限后，检查订单列表里的「订单详情」会打开本团队审核通过订单的现有只读详情页。这是原接口行为，不是本次新增的团队隔离，也不能描述为已经修复。

另外，`Client/checkOrderSearch` 等旧接口仍然没有独立菜单节点。它们只返回服务端重新算出的可见范围，本次没有重构这套全局鉴权。

## 27. 未测试事项

- 使用 admin 和吴银霞真实登录后的浏览器点击，包括配置页开关、新增弹窗和检查订单页面按钮。
- 已登录普通员工在浏览器中直接请求四个配置接口。缺少 CSRF 或错误 CSRF 的已登录 HTTP 请求。令牌函数已做单元验证。
- 有多条跟进记录时的最新跟进正文、悬浮 10 条正文和全部跟进分页。当前 4 条团队审核通过订单的跟进数为 0。
- 我的客户、协同人客户、成交客户、检查客户、我的订单、待审核订单上的公共跟进弹窗实点。
- 本地不存在的跨组织同名团队、停用同事、调团、停用授权员工。这些没有通过修改员工数据制造。
- 正式服务器。

## 28. 需要用户手动验收的项目

1. 用 admin 打开「客户管理 → 检查权限配置」。确认已有吴银霞一行，开关为关闭。
2. 搜索姓名、筛选开启/关闭、重置。打开新增弹窗，确认角色和团队只读，重复新增吴银霞会提示已有配置。
3. 开启前取消确认，确认开关回到关闭。再确认开启。
4. 用吴银霞打开检查订单，把时间从「本月」改成「今年」。关闭时应为本人 3 条，开启后应为团队 4 条，其中 1 条负责人是拜云梦。业务员可选本团队同事；选择其他团队应为空。
5. 看成交金额、利润、询盘数量、成单率是否与该 4 条范围一致。
6. 对这 4 条订单打开全部跟进和悬浮跟进。当前跟进数为 0，应看到暂无记录，而不是无权限。若以后有跟进正文，再确认分页。
7. 在不带订单入口的情况下打开独立客户详情和历史成交订单，确认没有因为团队权限被打开。检查客户列表仍是原范围。
8. 确认没有打印、导出、编辑、审核、删除，也不能写跟进。
9. 关闭开关后不退出，再次查询「今年」，应回到 3 条，团队订单的跟进入口同时失去扩展权限。
10. 用一名普通员工直接访问配置页和新增、改状态地址，应被拒绝。
11. 抽查一名未配置扩展的主管仍只看本人，一名 group_id=17 或 18 的员工仍按原角色看本团队。叶诗龙、李燕慧、拜云梦、张二凤本人的特殊权限没有恢复。

## 29. 正式部署文件清单

不需要执行 SQL。正式库的表已经由人工创建，部署时不要预先插入吴银霞的授权。

先上传新增文件，再上传依赖它们的控制器和页面：

新增：

- `application/admin/model/CheckUserPermission.php`
- `application/admin/service/CheckUserPermissionService.php`
- `application/admin/view/client/check_permission_config.html`

覆盖：

- `application/admin/controller/Client.php`
- `application/admin/service/CheckOrderService.php`
- `application/admin/view/client/check_order.html`
- `public/static/admin/js/client_follow_dialogs.js`

不要覆盖数据库配置、Redis 配置、`Order.php` 和 `ClientFollowService.php`。

PHP OPcache：上传后重启 phpstudy 的 PHP，或执行现有的 OPcache 重置，让新类和 `Client.php`、`CheckOrderService.php` 生效。

模板缓存：删除正式站点 `runtime/temp` 中的编译模板，至少包括 `check_order.html` 和 `check_permission_config.html` 的缓存。不要清空 Redis。

静态资源：检查订单页已使用 `client_follow_dialogs.js?v=20261211-1`。配置页是新页面。其他页面未改引用；公共脚本对不传 `order_id` 的调用保持原行为。

正式授权步骤：

1. admin 登录，打开检查权限配置。
2. 新增吴银霞，确认列表中为关闭。
3. 再手动开启。
4. 吴银霞刷新检查订单，时间选择「今年」或包含其历史订单的范围，确认变为本团队审核通过订单。
5. 再看检查客户，确认没有扩大。
6. 需要停用时，在配置页关闭。关闭后让吴银霞重新查询，不用重新登录。

不要在部署脚本或 PHP 中写死 admin_id=374。

## 30. 回滚方案

1. 用部署前版本覆盖本次修改的 4 个现有文件。
2. 删除本次新增的 3 个业务文件。若需保留文件但停止功能，只恢复 4 个旧文件即可，旧代码不读新表。
3. 保留 `crm_check_user_permission` 和已有授权记录，不 DROP，不删除历史行。
4. 不回滚 `96eec74`，不恢复李燕慧、拜云梦、张二凤的旧白名单。
5. 不删除菜单节点 385。
6. 回滚后重启 PHP 并清理模板缓存。员工刷新页面后，团队扩展立即停止。

## 31. 最终 Git 状态

分支仍为 `master`，HEAD 仍为 `96eec74`。没有 commit，没有 push。

修改：

- `application/admin/controller/Client.php`
- `application/admin/service/CheckOrderService.php`
- `application/admin/view/client/check_order.html`
- `public/static/admin/js/client_follow_dialogs.js`

未跟踪的新增业务文件：

- `application/admin/model/CheckUserPermission.php`
- `application/admin/service/CheckUserPermissionService.php`
- `application/admin/view/client/check_permission_config.html`

未跟踪的文档：

- `内贸CRM_检查订单员工级本团队权限扩展功能分析报告.md`（第一阶段已有）
- `内贸CRM_检查订单员工级本团队权限扩展功能实施报告.md`（本报告）
