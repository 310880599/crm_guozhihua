# 内贸CRM客户及订单电话号码脱敏与查看权限专项分析报告

- 报告阶段：第一阶段（只读分析）
- 报告日期：2026-12-17
- 分析性质：全面只读分析，未实施业务功能修改
- 需求名称：电话号码脱敏及完整号码查看权限控制（不是数据库电话号码加密）

---

## 1. 项目背景及需求说明

河南豫工机械内贸版 CRM 需要防止客户电话号码泄露。数据库继续保存真实号码，正常业务处理继续使用真实号码，仅在把电话号码输出给“无完整号码查看权限”的员工时做展示脱敏。

约定脱敏规则（仅针对 11 位手机号）：

- 保留前 3 位
- 保留后 4 位
- 第 4、5、6、7 位替换为 4 个英文星号
- 示例形态：`138****5689`（本报告不记录任何真实客户完整号码）

允许查看完整号码的三类人员：

1. 超级管理员 admin
2. 营销总监李营
3. 客户或订单的本人负责人

其余人员即使原有数据访问权限允许打开页面，查看非本人客户或订单时电话号码原则上脱敏。原有客户查看、订单查看、菜单、跨团队、合同附件、检查客户、检查订单权限，都不等于完整电话号码查看权限。本次需求不得扩大、缩小或改变原有数据访问范围。

---

## 2. 第一阶段分析范围及执行纪律

本阶段实际执行情况：

| 纪律项 | 执行结果 |
|---|---|
| 不修改 PHP / HTML / CSS / JS / Layui 业务代码 | 已遵守 |
| 不修改数据库结构、不写业务记录 | 已遵守，仅执行只读查询与聚合统计 |
| 不修改 Redis 数据、队列、缓存配置 | 已遵守 |
| 不修改角色、菜单、员工权限配置 | 已遵守 |
| 不执行数据库迁移 | 已遵守 |
| 不执行 Git commit / push / reset / checkout | 已遵守 |
| 不连接或修改正式生产环境 | 已遵守，仅访问本机配置库 `127.0.0.1` / `crmneimao` |
| 不安装新依赖 | 已遵守 |
| 不提前创建电话号码脱敏业务服务类 | 已遵守 |
| 不擅自修复已发现问题 | 已遵守，仅记录 |
| 不触发业务写入、通知、下单、客户归属变更接口 | 已遵守 |
| 本阶段唯一允许新增的项目文件 | 本 Markdown 报告 |

报告不记录真实客户完整电话号码、数据库密码、Redis 密码、登录密码。

---

## 3. 当前工作区和 Git 状态

### 3.1 已确认事实

| 项目 | 实际结果 |
|---|---|
| 当前工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 与预计路径是否一致 | 一致 |
| 是否内贸版 CRM | 是。证据：`config/database.php` 当前库名为 `crmneimao`；`config/cache.php` 缓存前缀为 `crm_in_`；页面标题为“豫工CRM”；`application/admin/model/Liberum.php` 注释写明“列表展示字段按内贸版补齐”；组织常量含“豫工” |
| Git 分支 | `master` |
| Git HEAD | `66ea3181b6d6f0eb210b35a2002524e4c59e3c71` |
| HEAD 说明 | `66ea318 供应链分析的供应商排行下面的中间列新增一个导出excel的按钮` |
| 分析开始时工作区 | `nothing to commit, working tree clean`；跟踪 `github3/master` 且 up to date |
| 是否存在未提交历史修改 | 分析开始时不存在未提交修改 |
| PHP 版本 | PHP 7.4.3 CLI（`php -v`） |
| ThinkPHP 版本 | 5.1.35 LTS（`thinkphp/library/think/App.php` 第 23 行 `const VERSION = '5.1.35 LTS'`） |
| MySQL | 本机 5.7.26，库名 `crmneimao` |
| 数据库表前缀 | 空字符串（`config/database.php` 的 `prefix`） |

### 3.2 合理说明

本机库 `crmneimao` 是当前项目配置指向的本地库，不是生产环境。本报告中的数据量、格式统计、负责人一致性统计均来自该本地库，不能直接等同于生产全量。

---

## 4. 当前系统整体架构

### 4.1 技术栈（已确认）

- ThinkPHP 5.1 + PHP 7.4
- MySQL 5.7
- Redis：Session、Cache、Queue 均指向本机 Redis；Session/Cache 使用独立库号配置
- Layui + jQuery 后台页面
- PhpSpreadsheet 用于部分后端 Excel 导出
- 业务代码位于 `application/`，符合本项目分层约定：Controller → Service → Model

### 4.2 `application/admin` 目录结构（已确认）

| 目录 | 数量 | 说明 |
|---|---|---|
| `application/admin/controller` | 42 个 PHP | 含 1 个备份文件 `Order - 最重要的一次备份副本.php` |
| `application/admin/model` | 32 个 PHP | 无 Helper 独立目录 |
| `application/admin/service` | 43 个 PHP | 含 `OrgWhereHelper.php` |
| `application/admin/view` | 208 个 HTML | 含若干“备份”页面 |
| `public/static/admin/js` | 17 个 JS | 另有大量页面内嵌脚本 |
| Helper 目录 | 不存在 | 组织条件工具放在 Service |

项目根目录还存在冲突查询 Worker：

- `conflict_worker.php`（当前主文件）
- `conflict_worker副本.php`
- `conflict_worker-副本.php`
- `conflict_worker-副本-副本.php`

### 4.3 主要业务表（已确认，来自 live `SHOW TABLES`）

与本专项直接相关的表包括：

- `admin`、`auth_group`、`auth_rule`
- `crm_leads`、`crm_contacts`
- `crm_client_order`、`crm_order_item`
- `crm_client_history_order`
- `crm_comment`
- `crm_client_owner_history`
- `crm_liberum_in_log`、`crm_liberum_pick_log`
- `crm_operation_log`
- `crm_order_notifications`
- `crm_shipping_apply`、`crm_shipping_apply_round_snapshot`
- `crm_success_client_apply`
- `crm_check_user_permission`、`crm_check_permission_config`

`crm_order_item` 表结构中不存在电话号码字段。询盘来源表 `crm_inquiry`、端口表 `crm_inquiry_port` 本身不保存客户电话。

本地库规模（只读统计，用于说明样本范围，不是生产规模）：

- `crm_leads`：110 条，其中客户 `status=1` 为 100，公海 `status=2` 为 10
- `crm_contacts`：225 条，全部有效
- `crm_client_order`：198 条
- `crm_client_history_order`：16 条，其中未删除 11 条

---

## 5. 登录身份及现有权限机制

### 5.1 登录写入的 Session 字段（已确认）

`application/admin/model/Admin.php` 的 `login()`（第 12-32 行）成功后写入：

- `session('username')`
- `session('aid')` = `admin.admin_id`
- `session('gid')` = `admin.group_id`
- `session('avatar')`
- `session('team_name')`
- `session('user_info')` = 整行管理员信息

登录成功条件：`admin.is_open == 1` 且密码匹配。

### 5.2 请求鉴权（已确认）

`application/admin/controller/Common.php` 的 `initialize()`（第 35-61 行）：

- 无 `session('aid')` 则跳转登录
- `session('aid') != 1` 时按 `auth_rule.href = 控制器/方法` 做菜单节点校验
- 若当前方法在 `auth_rule` 中没有对应 `href`，`Common::initialize()` 第 55-59 行会跳过节点校验，只要求已登录
- 超级管理员 `aid=1` 跳过菜单节点校验

后续请求主要信任 Session，`Common::initialize()` 不会再次校验 `admin.is_open`。若账号登录后被停用，旧 Session 在过期前仍可能继续访问。这是现有机制，不是本次新引入问题，但完整号码权限判断建议同时校验账号启用状态。

### 5.3 Session 字段不一致（已确认的既有风险）

登录写入的是 `gid`，但多处代码读取 `session('group_id')`，例如：

- `Client::canViewAllCheckClients()` 第 616 行
- `Client::canExportCheckClient()` 第 710 行
- `Client::canViewClientDetail()` 第 111 行
- `Client::getCurrentAdminContext()` 第 648 行
- `Client.php` 检查客户搜索第 5190 行

更稳妥的现有写法是 `Admin::getMyInfo()` 读取数据库中的 `group_id`，例如 `OrderService::canManageAllOrders()` 第 34 行。

本次完整号码权限不应依赖可能为空的 `session('group_id')`。应以 `session('aid')` 为准，必要时回源 `Admin::getMyInfo()`。

### 5.4 现有数据访问权限（已确认，必须保持不变）

客户列表（全部）`Client::buildClientSearchAllBaseQuery()`（`application/admin/model/Client.php` 第 1214-1294 行）：

- `group_id == 1`：按组织范围看全部
- 否则若有 `team_name`：看本团队全部负责人客户
- 否则只看自己

这意味着：有团队名的普通员工，在“客户列表”里本来就能看到同团队其他人的客户。本次只能对电话号码脱敏，不能因此缩小列表范围。

我的客户：`pr_user = 当前用户名`。

协同人客户：`joint_person` 包含当前 `admin_id`，且负责人不是自己（`Client.php` 第 1342-1348 行，使用 `FIND_IN_SET`）。

成交客户：非 `aid=1` 强制 `pr_user = 当前用户名`（`Client.php` 第 1050-1058 行）。注意这里只认 `aid===1`，不认李营。

订单列表：

- 全部订单 `Order::clientSearch()`：`OrderService::canManageAllOrders()` 为真时不限团队，否则按 `team_name` 过滤
- 我的订单：`at_user` 或 `pr_user` 等于当前用户名
- 待审核订单：超管或 `group_id in [13,15]` 可看全部，否则只看自己负责或自己创建的订单
- 运营成交订单：`PersonOrderService` 第 41-47 行把 `aid=1`、用户名 `admin`、以及 `group_id` 为 12、13、16 视为可看全部。本地角色注释中 16 为售后主管。该范围只决定能不能看到订单，不能继承为完整号码权限

`OrderService::canManageAllOrders()`（第 27-40 行）：

- `aid === 1`
- 或用户名为 `admin`
- 或 `group_id in [13, 15]`（产品总监、财务专员）

该规则只决定订单数据范围，不能继承为完整号码权限。

### 5.5 检查客户 / 检查订单 / 扩展权限（已确认，不得直接继承）

检查客户全员查看：`Client::canViewAllCheckClients()` 第 613-624 行，特殊员工 ID 含 `395, 391, 405, 392, 407`。

检查客户转移：仅 `admin_id in [1, 395]`（第 631-636 行）。

检查客户导出：仅超管或 `admin_id=392`（第 707-716 行）。

检查订单跨团队白名单：`CheckOrderService::getAllowedUsernames()` 第 815-821 行，名单为 `[1, 395, 391, 405, 407]`，不含 392。

员工级本团队检查订单扩展：`CheckUserPermissionService`，权限键 `check_order_team`。本地库 `crm_check_user_permission` 当前 2 条记录。

结论：这些白名单解决的是“能不能看到这条客户/订单”，不是“能不能看到完整电话”。李营 `395` 因本次独立需求可以看完整号码；范文清、李鹏、乔亚锋、叶诗龙等即使能检查跨团队数据，也不自动获得完整号码权限。

### 5.6 客户详情与编辑的现有权限

`Client::canEditClientByOwnership()`（第 58-83 行）：负责人按 **用户名** 比较 `pr_user`；协同人按 `joint_person` 中的员工 ID。

`Client::canEditAnyClientForOrder()` 复用 `OrderService::canManageAllOrders()`，因此产品总监、财务专员可以编辑任意客户。这与“非负责人不可看完整号码”存在业务冲突，见第 25 章待确认。

`Client::canViewClientDetail()` 走 `ClientFollowService::canReadClientFollow()`，范围包括本人、协同人、全量订单权限、客户列表可见、检查客户可见、检查订单可见。该范围大于“本人负责”。

---

## 6. 超级管理员与李营身份确认

### 6.1 超级管理员（已确认）

| 项 | 结果 |
|---|---|
| 本地库 `admin.admin_id` | `1` |
| 用户名 | `admin` |
| `group_id` | `1`（超级管理员） |
| `is_open` | `1` |
| 代码主判断 | 绝大多数业务以 `session('aid') == 1` 为准 |
| 其他并存判断 | 部分模块同时认 `username === 'admin'` 或 `group_id == 1`，例如 `HistoryOrder::isSuperAdmin()` 第 39-43 行、`Inquiry.php` 第 112 行 |

建议第二阶段完整号码权限对超管采用稳定 ID：`admin_id === 1`，不要只认中文名，也不要把所有 `group_id==1` 自动等同，除非管理层确认“超级管理员角色”整体放开。当前本地库 `group_id=1` 仅对应 `admin_id=1`。

### 6.2 李营（已确认）

| 项 | 结果 |
|---|---|
| 本地库员工 ID | `395` |
| 登录账号 `username` | `李营` |
| `realname` | 空 |
| `group_id` | `19`（主管加产经） |
| `is_open` | `1` |
| `team_name` | 超越队 |
| 同名账号 | 本地库用户名或真实姓名等于“李营”的账号仅 1 个 |
| 代码中的稳定引用 | `Client.php` 第 617、629 行；`CheckOrderService.php` 第 817 行；`CheckUserPermissionService::CROSS_TEAM_ADMIN_IDS` 含 `395` |

禁止仅按中文姓名硬编码判断。第二阶段应使用员工 ID `395`，并校验账号存在且 `is_open=1`。若未来李营改名或账号变更，只改配置/常量中的 ID，不改姓名匹配。

李营当前角色是“主管加产经”，原有数据范围不等于全公司。本次需求是：李营在**原有数据访问范围内**可看完整号码，不是给李营新增跨团队数据权限。

---

## 7. 客户及订单负责人归属关系

### 7.1 客户归属（已确认）

`crm_leads` 关键字段：

| 字段 | 含义 | 是否适合作为“当前负责人”依据 |
|---|---|---|
| `pr_user_id` | 当前负责人 admin_id | 推荐作为主依据 |
| `pr_user` | 当前负责人姓名快照 | 现有大量权限仍按姓名比较，可作为辅助，但不能单独作为最终依据 |
| `at_user` / `at_user_id` | 创建人 | 不能代表当前负责人 |
| `pr_user_bef` / `pr_user_bef_id` | 前负责人 | 不能代表当前负责人 |
| `joint_person` | 协同人员工 ID 列表 | 不是负责人 |
| `status` | 0 线索 / 1 客户 / 2 公海 / 3 删除 | 公海客户通常无有效负责人 |

本地库统计：

- 客户状态 `status=1` 且缺少负责人 ID：0
- `pr_user` 与 `admin.username` 不一致：0
- 负责人 ID 在 `admin` 中不存在：0
- 有姓名但无 ID：0
- 客户负责人账号已停用：1 条
- 本地 `admin.username` 无重名
- 公海 10 条中，无负责人 6 条
- 公海客户仍可能保留联系人电话

推荐规则：

- 客户当前负责人以 `crm_leads.pr_user_id` 等于当前登录 `admin_id` 为准
- `pr_user_id` 为空、为 0、账号不存在或已停用时，按安全优先默认脱敏
- 历史负责人、创建人、协同人都不视为“本人负责”
- 客户转移后，以转移后的当前 `pr_user_id` 为准；原负责人立即失去完整号码权限

### 7.2 订单归属（已确认）

`crm_client_order` 关键字段：

| 字段 | 含义 | 建议 |
|---|---|---|
| `pr_user_id` | 订单负责人 ID | 推荐作为订单“本人负责”主依据 |
| `pr_user` | 订单负责人姓名 | 现有“我的订单”仍按姓名匹配 |
| `at_user` / `at_user_id` | 创建人 | 我的订单列表会包含自己创建的订单，但不等于负责人 |
| `joint_person` | 订单协同人 | 不是负责人 |
| `audit_user_id` | 审核人 | 不是负责人 |
| `team_name` | 团队快照 | 只用于原有列表范围 |

本地库：198 条订单全部有负责人 ID；负责人姓名与账号名不一致数为 0。

订单新增 `Order::add()` 第 1193-1194 行会同时写入 `pr_user` 和 `pr_user_id`。订单编辑 `Order::edit()` 第 2449 行会按请求改写 `pr_user`，当前编辑保存路径未检索到同步改写 `pr_user_id`。因此第二阶段判断订单“本人负责”时，必须以 `pr_user_id` 为主，不能只看姓名；若后续发现姓名已改而 ID 未改的历史数据，默认脱敏并列为待确认。

历史订单 `crm_client_history_order`：

- 负责人字段：`pr_user_id` / `pr_user`
- 列表权限却按 `create_user_id` 限制，超管看全部（`HistoryOrder::historyOrderSearch()` 第 63-65 行）
- `HistoryOrder::detail()` 第 229-259 行按 ID 取记录后直接展示，未见创建人或负责人校验。这是既有越权风险，本阶段只记录。
- 历史订单新增/编辑要求手机号为 11 位数字，且必须能在 `crm_contacts` 中找到客户（`validateHistoryOrderClientPhone()` 第 634-652 行）。编辑时若改号，会按新号码重新解析 `client_id`（第 197-207 行）
- 历史订单导入 `HistoryOrder::importDo()` 第 515-516 行写入 `pr_user_id = 0`，只保留表格中的 `pr_user` 姓名。这类数据不能单靠负责人 ID 判断“本人负责”；在 ID 仍为 0 时建议默认脱敏，除非管理层确认改用创建人或姓名，本阶段不擅自定案

### 7.3 客户负责人与订单负责人可能不一致（已确认）

本地库通过 `crm_client_order.contact = crm_contacts.contact_value` 关联后，订单负责人 ID 与客户当前负责人 ID 不一致的记录数为 **9**。

因此必须把客户号码和订单号码分开判断，不能默认“能看客户就能看该客户全部订单号码”，也不能默认“能看订单就能看客户全部号码”。

建议口径（待管理层最终确认，本阶段不擅自定案）：

| 场景 | 建议 |
|---|---|
| 员工 A 查看客户资料中的客户电话 | 按客户当前负责人判断 |
| 员工 B 查看订单中的订单电话 | 按订单负责人判断 |
| 员工 A 是客户负责人，但不是该订单负责人，查看该订单电话 | 建议脱敏 |
| 员工 B 是订单负责人，但不是客户当前负责人，查看客户详情电话 | 建议脱敏 |
| 客户详情页嵌套订单 | 客户电话按客户负责人；嵌套订单电话按各订单负责人 |
| 订单详情页嵌套客户信息 | 订单电话按订单负责人；带出的客户主辅电话按客户负责人 |
| 发货申请中的客户电话快照 | 建议按关联订单负责人判断，同时单独确认收货人电话 |

### 7.4 特殊情况建议

| 情况 | 建议 | 对业务影响 |
|---|---|---|
| 负责人为空 / 公海未领取 | 默认脱敏 | 领取前看不到完整号码，领取后成为负责人即可看 |
| 负责人账号停用或删除 | 其他人默认脱敏；超管和李营仍按原数据范围看完整号码 | 停用负责人自己若无法登录，不影响他人 |
| 员工改名 | 用 ID 判断，不受改名影响 | 现有部分权限仍按姓名，属于既有机制 |
| 同名员工 | 本地库当前无重名；仍必须用 ID | 若未来出现重名，姓名判断会串权 |
| 历史数据缺少负责人 ID | 本地客户/订单当前未发现；一旦出现默认脱敏 | 可能造成原负责人暂时看不到完整号码，需先补数据或确认 |
| 一条数据多个电话 | 客户主号可多个，列表里 `main_phone` 可能逗号拼接 | 必须逐个号码脱敏，不能只处理第一个 |
| 客户与订单归属不一致 | 分别判断 | 页面上可能出现“客户号码完整、订单号码脱敏”或相反 |

---

## 8. 数据库电话号码字段完整清单

以下类型来自 live `information_schema`，业务含义结合代码与字段注释确认。

### 8.1 本次建议纳入脱敏范围的字段

| 表名 | 字段 | 类型 | 业务用途 | 客户电话 | 订单电话 | 联系人电话 | 员工电话 | 供应商/其他 | 本次范围 | 负责人字段 | 主要代码 | 前端别名 | 多号合并 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `crm_contacts` | `contact_value` | char(11) | 客户主/辅电话真源 | 是 | 间接 | 是 | 否 | 否 | 是 | `crm_leads.pr_user_id` | Client / Liberum / Operator / Follow | `main_phone` `aux_phone` `phone` `contact` `phone2` | 同一客户可多条主号 |
| `crm_contacts` | `vdigits` | varchar(255) | 纯数字检索辅助 | 是 | 否 | 是 | 否 | 否 | 输出侧通常不直接展示，但冲突查询会读 | 同上 | conflict_worker | 一般不直接展示 | 否 |
| `crm_client_order` | `contact` | varchar(100) | 订单联系方式，业务上按客户手机号使用 | 是 | 是 | 是 | 否 | 否 | 是 | `pr_user_id` | Order / CheckOrder / Operator | 列表字段 `contact` | 本地未见多号拼接 |
| `crm_client_order` | `cphone` | varchar(100) | 注释为客户手机号 | 是 | 是 | 否 | 否 | 否 | 建议纳入，但本地 198 条全为 NULL | `pr_user_id` | SuccessClientOrderService 候选列 | 当前页面主用 `contact` | 未验证生产是否有值 |
| `crm_client_history_order` | `client_phone` | varchar(50) | 历史订单客户手机号 | 是 | 是 | 否 | 否 | 否 | 是 | `pr_user_id`，列表权限却看 `create_user_id` | HistoryOrder | `client_phone` | 本地均为 11 位 |
| `crm_order_notifications` | `contact` | varchar(50) | 通知中的联系方式 | 是 | 是 | 否 | 否 | 否 | 是 | 通知目标 `target_user` 为订单负责人姓名 | Index 通知 | `contact`，且 `message` 文本含号码 | 否 |
| `crm_shipping_apply` | `customer_phone` | varchar(100) | 发货申请客户电话快照 | 是 | 是 | 否 | 否 | 否 | 建议纳入，待确认 | 申请关联订单负责人 | ShippingApplyService | 详情页当前主要展示收货电话 | 否 |
| `crm_shipping_apply` | `receiver_phone` | varchar(100) | 收货联系电话 | 可能与客户电话相同 | 可能 | 可能是收货人 | 否 | 可能是收货人 | **待确认** | 发货申请人 / 订单负责人，规则未定 | Ship / ShippingApplyService | `receiver_phone` | 否 |
| `crm_operation_log` | `main_phone` | varchar(255) | 客户主电话审计字段 | 是 | 否 | 否 | 否 | 否 | 若对员工展示则纳入；本地该列当前全空 | 对应客户负责人 | Client 导入日志等 | 导入失败日志可能带出描述 | 描述 JSON 中可含多个号码 |
| `crm_shipping_apply_round_snapshot` | `header_json` | mediumtext | 发货提交快照 JSON | 是 | 是 | 否 | 否 | 可能含收货电话 | 若快照回显给员工则纳入 | 关联申请/订单 | ShippingApplyRoundSnapshotService | 页面是否完整回显待确认 | JSON 内多字段 |

补充：

- `crm_contacts.contact_type`：1 主电话，3 辅助电话。内贸代码里 3 被当作辅助电话；`ContactMap` 里 3 仍注释为 WhatsApp。这是历史外贸字段语义残留。内贸列表按 1/3 取主辅电话。
- `crm_contacts.contact_value` 存在唯一索引 `idx_contact_value`。
- `crm_leads` **没有**独立 `phone` 列。客户电话全部在 `crm_contacts`。
- `crm_leads.kh_contact` 注释为“客户联系人”，本地 110 条全空，未见 11 位数字。它不是当前内贸电话真源。
- 列表展示字段 `main_phone`、`aux_phone`、`main_phone_position_titles` 是 PHP 组装字段，不是独立库列。`main_phone_position_titles` 会把完整号码和职位拼在一起，脱敏时不能漏掉该拼接字段。

### 8.2 不纳入本次客户/订单脱敏范围的字段

| 表名 | 字段 | 原因 |
|---|---|---|
| `admin` | `tel` | 员工内部电话 |
| `system` | `tel` | 公司电话 |
| `system` | `mobile` | 实际是“是否开启手机端”开关，不是电话号码 |
| `users` | `mobile` | 前台会员表，非内贸后台客户主链路 |
| `message` | `tel` | 旧留言表 |
| `countries` | `phone_code` | 国家区号，不是客户号码 |
| `plugin` | `scene` | 使用场景枚举，被关键词误伤 |

### 8.3 非结构化或半结构化载体

| 载体 | 本地统计 | 说明 |
|---|---|---|
| `crm_comment.reply_msg` | 未删除跟进中，含连续 11 位数字的记录 3 条 | 自由文本，普通字段脱敏无法覆盖 |
| `crm_leads.remark` | 含 11 位数字 0 条 | 仍可能被人工写入号码 |
| `crm_client_order.remark` | 含 11 位数字 0 条 | 同上 |
| `crm_operation_log.description` | 含 11 位数字 217 条 | 新增/编辑客户日志会写入主辅电话 JSON |
| 合同附件、收款凭证、询盘分配图、历史订单凭证 | 未做 OCR | 图片/PDF 可能含号码 |
| 发货快照 JSON | 4 条快照均含 `customer_phone` 与 `receiver_phone` 键 | 若接口回传快照即泄露 |

---

## 9. 电话号码显示页面完整清单

统计口径：以当前在用页面为准，备份 HTML 不计入“在用页面”，但单独列为残留风险。在用且会显示客户或订单电话的页面/弹窗，补入“我的客户快速跟进表”后共 **47** 个。

| 序号 | 菜单/模块 | 页面 | 路由 | Controller | 模板 | 号码来源 | 当前是否返回完整号码 | 建议接入点 |
|---|---|---|---|---|---|---|---|---|
| 1 | 控制面板 | 首页冲突查询 | `Client/conflict` | `Client::conflict` / `getConflictResult` | `client/conflict.html`、`index/main.html`、`operator/op_main.html` | 首页本身不列出客户电话，只提供查重入口；冲突结果才返回 `main_phone` `assist_phone` `repeat_info` | 是 | `getConflictResult` 输出前 |
| 2 | 客户管理 | 客户列表 | `Client/index` | `Client::index` / `clientSearchAll` | `client/index.html` | `main_phone` `aux_phone` 及职位拼接字段 | 是 | `clientSearchAll` 返回前 |
| 3 | 客户管理 | 我的客户 | `Client/perCliList` | `perCliList` / `personClientSearch` | `personclient/index.html` | 同上 | 是 | 列表 JSON 返回前 |
| 3a | 客户管理 | 我的客户快速跟进表 | `Client/quickFollowList` | `quickFollowList` | `personclient/index.html` 第 5675-5676、5841 行 | `main_phone` `aux_phone` | 是 | `buildQuickFollowListRows` 返回前 |
| 4 | 客户管理 | 协同人客户 | `Client/joiCliList` | `joiCliList` / `jointPersonClientSearch` | `jointclient/index.html` | 同上 | 是 | 列表 JSON 返回前 |
| 5 | 客户管理 | 成交客户 | `Client/successCliList` | `chengjiao` / `chengjiaoClientSearch` | `client/chengjiao.html` | `main_phone` `aux_phone`；订单子弹窗 `phone` | 是 | 列表与 `getSuccessClientOrders` |
| 6 | 客户管理 | 检查客户 | `Client/checkClient` | `checkClientSearch` | `checkclient/index.html` | `main_phone` `aux_phone` | 是 | `checkClientSearch` |
| 7 | 客户管理 | 客户详情 | `Client/details` | `Client::details` | `client/details.html` | `mainPhoneList[].phone` `auxPhone` | 是 | `ClientDetailService::buildDetailViewData` 之后、assign 之前 |
| 8 | 客户管理 | 新增客户 | `Client/add` | `Client::add` | `client/add.html` | 录入页，本身不回显他人号码 | 录入完整号码 | 保存链路保持真号 |
| 9 | 客户管理 | 编辑客户 | `Client/edit` | `Client::edit` GET/POST | `client/edit.html` | 回填完整主辅电话到 input 和 JS 变量 | 是 | GET 回填阶段；POST 防覆盖 |
| 10 | 客户管理 | 转移客户确认 | `Client/alterPrUser` 等 | `alterPrUser` / `alterPrUserPri` / `alterPrUserCheck` | `client/alter_pr_user.html` 等 | 二次确认 `main_phone` | 是 | `buildAlterTransferClientList` |
| 11 | 客户管理 | 移入公海 | `Client/toMoveGh` | `toMoveGh` GET 第 4806-4882 行按传入 ID 装配电话，方法内未见负责人或列表可见范围校验 | `client/move_gh.html` 第 45、77-79 行 | `main_phone`、`aux_phone`、`display_phone` | 是 | 先补原有可见范围判断，再在 assign 前脱敏 |
| 12 | 跟进 | 写跟进/全部跟进弹窗 | `Client/getClientDetailAndComments` | 同左 | `common/client_follow_dialogs.html` 及各列表页内嵌 | 多数页面展示 `main_phone` `aux_phone`。客户列表页跟进弹窗第 1233 行展示的是 `kh_contact`，但接口仍返回完整主辅电话 | 是 | 该 JSON 接口返回前 |
| 13 | 跟进 | 检查订单受限跟进 | 同上，受限分支 | `jsonRestrictedCheckOrderFollowDetail` | 跟进弹窗 | `CheckOrderService::buildRestrictedFollowDialogClient` 仍返回完整主辅电话 | 是 | 受限 payload 也要脱敏 |
| 14 | 客户跟进 | 客户跟进管理 | `ClientFollow/index` | `followSearch` | `client_follow/index.html` 第 609 行 | 页面展示 `main_phone_display`；JSON 同时含 `main_phone`、`aux_phone`、`aux_phone_display`、`phone_summary` | 是 | Service 列表输出前一并处理 |
| 15 | 客户跟进 | 客户跟进团队 | `FollowTeam/index` | 团队跟进列表 | `follow_team/index.html` | 同上 | 是 | 同上 |
| 16 | 公海 | 客户公海 | `Liberum/index` | `Liberum::index` | `liberum/index.html` | `main_phone` `aux_phone` | 是 | 公海列表 JSON |
| 17 | 公海 | 公海详情接口/弹层 | `Liberum/getClientDetails` | `getClientDetails` | `liberum/index.html` 详情拼装 | `phone` | 是 | 该 JSON |
| 18 | 公海 | 公海旧弹窗 | `Liberum/libdialog` | `libdialog` | `liberum/libdialog.html` | 模板读取 `$result.phone`，但该方法只查 `crm_leads`，未装配 contacts | 当前很可能显示空号，属于既有缺陷 | 若修复装配，必须同时脱敏 |
| 19 | 公海 | 领取记录 | `Liberum/pickLog` | `getPickLogList` | `liberum/picklog.html` | `client_phone` | 是 | 列表与导出 |
| 20 | 公海 | 流入记录 | `Liberum/inLog` | `getInLogList` | `liberum/inlog.html` | `client_phone` | 是 | 列表与导出 |
| 21 | 公海 | 自动公海候选 | `Liberum/autoCandidate` | `getAutoCandidateList` | `liberum/auto_candidate.html` | `phone` | 是 | 列表 JSON |
| 22 | 公海 | 首次超时分配 | `Liberum/firstTimeout` | `getFirstTimeoutList` | `liberum/first_timeout.html` | `main_phone` | 是 | 列表 JSON |
| 23 | 公海 | 首次超时详情 | `Liberum/firstTimeoutDetail` | `firstTimeoutDetail` | `liberum/first_timeout_detail.html` | `main_phone` `assist_phone` | 是 | 详情输出 |
| 24 | 业绩订单 | 全部订单 | `Order/index` | `clientSearch` | `order/index.html` | `contact` | 是 | `clientSearch` |
| 25 | 业绩订单 | 我的订单 | `Order/personindex` | `personClientSearch` | `order/personindex.html` | `contact` | 是 | 列表 JSON |
| 26 | 业绩订单 | 协同人订单 | `Order/collabIndex` | `collaboratorClientSearch` | `order/collabindex.html` | `contact` | 是 | 列表 JSON |
| 27 | 业绩订单 | 待审核订单 | `Order/pendingindex` | `pendingClientSearch` | `order/pendingindex.html` | `contact` | 是 | 列表 JSON |
| 28 | 业绩订单 | 审核失败订单 | `Order/failedindex` | `failedClientSearch` | `order/failedindex.html` | `contact` | 是 | 列表 JSON |
| 29 | 业绩订单 | 订单草稿 | `Order/draftindex` | `draftClientSearch` | `order/draftindex.html` | `contact` | 是 | 列表 JSON |
| 30 | 业绩订单 | 导出订单 | `Order/exportindex` | 列表复用 `clientSearch` | `order/exportindex.html` | 前端 XLSX 导出 `contact` | 是 | 列表接口先脱敏，导出自然跟随 |
| 31 | 业绩订单 | 新增订单 | `Order/add` | `Order::add` | `order/add.html` | 输入完整 `contact`；`changeyewu` 按完整号码反查客户 | 输入真号 | 内部查询保持真号 |
| 32 | 业绩订单 | 编辑订单 | `Order/edit` | GET 回填 / POST 保存 | `order/edit.html` | 完整 `contact` 回填到输入框和 `window.originalContact` | 是 | GET 输出脱敏；POST/草稿保存防覆盖 |
| 33 | 业绩订单 | 订单详情 | `Order/details` | `Order::details` | `order/details.html` | 只读输入框输出完整 `contact` | 是 | assign 前脱敏 |
| 34 | 业绩订单 | 检查订单 | `Client/checkOrder` | `checkOrderSearch` | `client/check_order.html` | `contact` | 是 | `CheckOrderService::search` 返回前 |
| 35 | 运营 | 我的询盘 | `Operator/perList` | `perSearch` | `operator/per_list.html` 第 519-520 行展示 `contact` 数组 | 页面显示 `contact`；`perSearch` 第 207-267 行还会把 `main_phone`、`aux_phone` 放进 JSON，即使表格未渲染这两列 | 是 | `perSearch` 返回前同时处理 `contact`、`main_phone`、`aux_phone` |
| 36 | 运营 | 成交订单 | `Operator/order` | `personOrderSearch` | `operator/order.html` | `contact` | 是 | 列表 JSON |
| 37 | 运营 | 询盘对话/详情 | `Operator/dialogue` | `dialogue` | `operator/dialogue.html` | 页面展示 `kh_contact`，不是主电话真源 | 当前主电话不一定在此页 | 保持观察 |
| 38 | 历史订单 | 历史订单列表 | `HistoryOrder/index` | POST 搜索 | `history_order/index.html` | `client_phone` | 是 | 列表 JSON |
| 39 | 历史订单 | 历史订单详情 | `HistoryOrder/detail` | `detail` | `history_order/detail.html` | 只读完整 `client_phone` | 是 | 详情 assign 前 |
| 40 | 历史订单 | 历史订单编辑 | `HistoryOrder/edit` | GET/POST | `history_order/edit.html` | 完整号码回填 input | 是 | GET 脱敏 + POST 防覆盖 |
| 41 | 历史订单 | 历史订单新增 | `HistoryOrder/add` | add | `history_order/add.html` | 可从订单页带 `client_phone` 查询参数进入 | 是，URL 也可能带完整号码 | 入口参数与回填都要控权 |
| 42 | 发货 | 新建/编辑发货 | `Ship/createShip` 等 | ShippingApplyService 取订单 `contact` 作为默认收货电话 | `ship/create_ship.html` | `contact` / `default_receiver_phone` / `receiver_phone` | 是 | 订单选择接口与草稿回填 |
| 43 | 发货 | 发货详情 | `Ship/applyDetail` | 详情 JSON | `ship/apply_detail.html` 第 297 行 | 展示 `receiver_phone`。`getApplyDetailForView()` 第 12104-12128 行当前返回收货电话，未见把 `customer_phone` 放进详情头 | 是 | 详情输出 |
| 44 | 控制面板 | 审核通知 | `Index/main`、`Index/getNotifications` | Index | `index/main.html` 第 323-361、505-536 行 | 页面只渲染 `message`。当前写入代码把完整号码存在 `contact`，`message` 使用订单编号。`getNotifications()` 第 526-549 行仍返回完整通知行，含 `contact` | JSON 会返回完整 `contact`；本地历史 `message` 仍可能含号码 | 通知 JSON 输出；历史文案需单独处理 |
| 45 | 客户导入 | 导入失败日志 | `Client/importLog` | `importLog` | 我的客户/检查客户页弹窗 | 失败描述和原始行可能含电话 | 是 | 日志展示脱敏；存储策略另定 |
| 46 | 系统设置 | 员工资料 | `Auth/adminList` | Auth | `auth/admin_list.html`、`adminForm.html` | 员工 `tel` | 是，但是员工电话 | **不纳入本次客户号码范围** |

补充排除：

- 发货草稿/我的/待审/失败/全部列表当前不展示电话列；订单选择接口 `searchOrdersForApply()` 第 222-238 行也不返回电话。电话出现在新建/编辑发货和发货详情。
- 成交客户审核 `SuccessClientApply` 列表和详情模板未检索到电话字段。
- 失败订单提醒 `failed_order_reminder.js` 展示订单号、拒绝时间和原因，未见电话。

备份页面如 `client/index基本正确的备份.html`、`personclient/index正确的备份.html`、`Order - 最重要的一次备份副本.php` 不在菜单主路径，但若被误发布仍会输出完整号码。第二阶段不必改备份，但应避免把备份当正式入口。

旧模块 `Clues`、`personclues` 仍有 `phone` 列页面，是否还在内贸菜单中未作为主路径验证，标记为未完全验证。

---

## 10. 电话号码输出接口完整清单

下表列出本阶段核对到的相关接口。其中多数当前会把完整客户/订单电话返回浏览器。按“响应会把完整号码返回浏览器”的口径，补核后计 **44** 个。未把纯保存接口算进本表。

| 序号 | 接口 | 文件与方法 | 返回中的号码字段 | 当前权限 | 适合后端输出脱敏 | 绕过风险 |
|---|---|---|---|---|---|---|
| 1 | `Client/clientSearchAll` 或 `Client/index` POST | `Client::clientSearchAll` 339 行 | `main_phone` `aux_phone` `main_phone_position_titles` | 团队/组织客户列表范围 | 是 | 直接 POST 即可拿 JSON |
| 2 | `Client/personClientSearch` | `personClientSearch` 4984 行 | 同上 | 仅本人客户 | 是 | 本人客户本应看完整号码 |
| 3 | `Client/jointPersonClientSearch` | 5355 行 | 同上 | 协同人 | 是 | 协同人按需求应脱敏 |
| 4 | `Client/checkClientSearch` | 5175 行 | 同上 | 检查客户范围 | 是 | 检查权限不等于号码权限 |
| 5 | `Client/chengjiaoClientSearch` | 5493 行 | 同上 | 超管或本人 | 是 | 直接调接口 |
| 6 | `Client/details` | 4086 行 | 页面回填完整号码 | `canViewClientDetail` | 是 | 详情页源码/HTML |
| 7 | `Client/edit` GET | 3849 行起 | 完整号码进入 input 和 JS | 负责人/协同人/全量编辑角色 | 是 | 编辑页源码直接可见 |
| 8 | `Client/getClientDetailAndComments` | 6057 行 | `client.main_phone` `aux_phone` | 跟进可读范围，大于本人 | 是 | F12 看响应 |
| 9 | `Client/getClientCommentsPage` | 6339 行 | 返回跟进记录 `com.*`，不含客户电话字段。跟进正文 `reply_msg` 仍可能含号码 | 同详情权限 | 结构化电话字段无需脱敏；自由文本另案 | 当前响应本身不是结构化号码泄露点 |
| 10 | `Client/historyApprovedOrders` | 4122 行 | 返回字段为 `id,order_no,order_time,money,profit,product_name,pr_user`，**不返回**订单电话。内部用客户真号匹配订单 | 客户详情权限 | 内部匹配保持真号 | 当前响应本身不是号码泄露点 |
| 11 | `Client/getSuccessClientOrders` | 5776 行 | 订单 `phone` | 超管或客户负责人/前负责人 | 是 | 前负责人是否算本人待确认 |
| 12 | `Client/conflict` 页面 + `getConflictResult` | 7700 / 7836 行 | `main_phone` `assist_phone`，且 `repeat_info` 可拼入完整匹配号码 | 登录即可查全库冲突 | 是 | 冲突查询是最大泄露面之一；`task_id` 未绑定当前员工 |
| 13 | `Client/exportCheckClientExcel` | 5208 行 | 主电话、辅助电话 | 超管或 392 | 是 | Excel 文件落地 |
| 14 | 转移确认列表 | `buildAlterTransferClientList` 6548 行 | `main_phone` | 转移权限 | 是 | 弹窗 JSON |
| 15 | `Liberum/index` POST | `Liberum::index` 72 行 | `main_phone` `aux_phone` | 能进公海菜单即可 | 是 | 公海无负责人，应默认脱敏 |
| 16 | `Liberum/getClientDetails` | 1297 行 | `phone`、`whatsapp`，以及 `l.*` | 第 1348-1351 行要求创建人等于当前用户名，或 `Session::get('role')` 为 `admin`/`manager`。登录代码未写入 `role`，该角色分支在当前登录实现下通常不会命中 | 是 | 直接传公海客户 ID |
| 17 | `Liberum/getPickLogList` | 218 行 | `client_phone` | 菜单权限 | 是 | 列表 JSON |
| 18 | `Liberum/getInLogList` | 398 行 | `client_phone` | 菜单权限 | 是 | 列表 JSON |
| 19 | `Liberum/getAutoCandidateList` | 411 行 | `phone` | 菜单权限 | 是 | 列表 JSON |
| 20 | `Liberum/getFirstTimeoutList` | 231 行 | `main_phone` | 菜单权限 | 是 | 列表 JSON |
| 21 | `Liberum/firstTimeoutDetail` | 195 行 | 主辅电话 | 菜单权限 | 是 | 详情页 |
| 22 | `Liberum/exportPickLog` | 301 行 | 客户电话 | 菜单权限 | 是 | Excel |
| 23 | `Liberum/exportInLog` | 543 行 | 客户电话 | 菜单权限 | 是 | Excel |
| 24 | `Order/clientSearch` 及 `Order/index` POST | 4183 行 | `contact` | 团队或全量订单权限 | 是 | JSON / 前端导出 |
| 25 | `Order/personClientSearch` | 4571 行 | `contact` | 本人订单 | 本人订单可完整 | 仍要防详情 ID 遍历 |
| 26 | `Order/collaboratorClientSearch` | 5746 行 | `contact` | 协同订单 | 是 | 协同人应脱敏 |
| 27 | `Order/pendingClientSearch` | 5890 行 | `contact` | 审核范围 | 是 | 财务/产品总监可看全部 |
| 28 | `Order/failedClientSearch` | 6125 行 | `contact` | 失败订单范围 | 是 | 同上 |
| 29 | `Order/draftClientSearch` | 4805 行 | `contact` | 本人草稿 | 草稿属本人时可完整 | 草稿自动保存覆盖风险见第 12 章 |
| 30 | `Order/details` | 3386 行 | 完整 `contact` | **按 ID 取订单，方法内未见归属校验** | 是 | 高风险：知道 ID 可能看到详情 |
| 31 | `Order/edit` GET | 2896 行 | 完整 `contact` | **按 ID 加载，方法内未见与详情同级的归属校验** | 是 | 高风险 |
| 32 | `Order/changeyewu` | 1840 行 | 按完整号码反查客户。成功时返回客户名、负责人、渠道等，**不回传电话**。前端用 GET `?contact=` 传号，见 `order/add.html` 第 636 行 | 需完整号码才能下单 | 内部查询保持真号 | 可用完整号码探测客户是否存在；号码会出现在 URL 查询串 |
| 33 | `Order/checkReturnOrderRule` | 2119 行 | JSON `data.phones` 为该客户全部主辅电话，`data.matched_contact` 为匹配号码 | 输入完整号码 | 内部匹配保持真号；返回给浏览器的 `phones` / `matched_contact` 必须按权限处理 | 知道一个完整号码后，可拿到该客户其余主辅电话 |
| 34 | `Order/checkHistoryOrderMissing` | 2175 行 | 规则结果，未见回传电话。前端同样可能把号码放进请求参数 | 输入完整号码 | 内部真号 | 同上 |
| 35 | `Client/checkOrderSearch` | 1022 行 | `contact` | 检查订单范围 | 是 | 跨团队检查人员默认应脱敏 |
| 36 | `Operator/perSearch` | 49 行 | 询盘联系方式 | 运营数据范围 | 是 | 导出 `exportAll` 同源 |
| 37 | `Operator/exportAll` | 317 行 | Excel 含联系方式 | 能进我的询盘即可导出 | 是 | Excel |
| 38 | `Operator/personOrderSearch` | 516 行 | `contact` | 运营成交订单范围 | 是 | JSON |
| 39 | `HistoryOrder/index` POST | 53 行 | `client_phone` | 超管或创建人 | 是 | 支持手机号模糊搜索 |
| 40 | `HistoryOrder/detail` | 229 行 | 完整 `client_phone` | **方法内未见权限校验** | 是 | 高风险 |
| 41 | `HistoryOrder/edit` GET | 166 行 | 完整号码回填 | 超管或创建人 | 是 | 编辑页源码 |
| 42 | `Index/getNotifications` | 510 行 | 返回完整通知行，含 `contact`。页面主要用 `message`。当前写入的 `message` 为订单编号文案，本地历史正文仍统计到 11 位数字形态 | 仅当前用户通知 | 通知发给负责人本人时可完整；JSON 中的 `contact` 仍要控权 | 历史文案已落库 |
| 43 | 发货订单详情/草稿/保存相关接口 | `ShippingApplyService` 约 354-355、615、920、12123 行等 | 选单详情回传 `contact` / `default_receiver_phone`；草稿和详情回传 `receiver_phone`；保存时快照 `customer_phone`。发货列表和订单选择列表当前不返回电话 | 发货菜单与审批链 | 是 | 审批人通常不是订单负责人 |
| 44 | `Client/importLog` | 7958 行 | 失败详情可能含原始电话 | 超管或本人导入日志 | 是 | HTML 片段直接输出 |
| 45 | `DataStatistics/exportInquirySummary` | 1679 行 | 原始明细 `contact_text`，表头为“手机号/电话” | 数据统计模块访问角色，模块内不做按当前登录人收口 | 是 | 统计导出可带出全量客户电话 |
| 46 | `DataStatistics/exportOperationInquirySummary` | 3118 行 | 原始客户询盘明细 `contact_text` | 同上 | 是 | 同上 |
| 47 | `Operator/exportInquirySummary` | 4540 行 | 与数据统计询盘汇总导出同类，表头含“手机号/电话” | 运营页 `operator/main_content.html` 第 2004 行调用 | 是 | 与 DataStatistics 重复实现，两处都要脱敏 |
| 48 | `Operator/exportOperationInquirySummary` | 4782 行 | 运营询盘汇总原始明细电话 | `operator/main_content.html` 第 2124 行调用 | 是 | 同上 |
| 49 | `Order/getLatestDraft` | 5268 行 | `formData.contact` | 仅当前员工自己的草稿 | 草稿属本人时可完整 | 草稿回填页会拿到完整号码 |
| 50 | `Client/quickFollowList` | 5870 行 | `main_phone` `aux_phone` | 我的客户快速跟进范围 | 是 | 列表 JSON |

说明：上表按本阶段核对到的相关接口列出。其中 `getClientCommentsPage`、`historyApprovedOrders`、`changeyewu`、`checkHistoryOrderMissing` 当前响应不回传结构化客户/订单电话，不计入“会把完整号码返回浏览器”的口径。按该口径，补核后客户/订单号码输出接口计 **44** 个。订单列表查询多为 `SELECT` 整行，JSON 会带 `contact`；若库中 `cphone` 有值，也会随整行返回。客户列表还返回 `aux_phone_position_titles`，脱敏时不能只处理 `main_phone_position_titles`。询盘汇总页面本身未在模板中直接检索到电话列，电话主要出现在导出的原始明细中。

另外，完整号码还会进入部分 GET 查询串或页面 URL，例如 `Order/changeyewu?contact=`、`Order/checkReturnOrderRule?contact=`、`HistoryOrder/add?client_phone=`（`order/add.html` 第 349 行）。即使响应不回传号码，访问日志、浏览器历史和代理日志仍可能留下真号。本阶段只记录，不改现有请求方式。

---

## 11. 客户查重及冲突检测调用链路

### 11.1 必须保持真实完整号码的内部环节

以下环节必须继续使用真实号码，不能改成脱敏号码：

- 新增/编辑客户查重
- 客户名称以外的电话唯一性判断
- 订单通过 `contact` 精确关联 `crm_contacts.contact_value`
- 返单规则、历史订单缺失检查
- 公海领取
- Excel 导入查重
- Redis 冲突队列内部 SQL

### 11.2 首页/冲突查询链路（已确认）

1. 首页 `application/admin/view/index/main.html` 第 128-138 行提交客户名称或手机号到 `Client/conflict`；运营首页 `application/admin/view/operator/op_main.html` 第 271-274 行也提交同一冲突查询
2. `Client::conflict()` 第 7700-7833 行生成任务，`taskId` 使用 `uniqid('', true)`（第 7712 行），Lua 原子写入 Redis 队列 `waimao_conflict_queue`，状态键 `waimao_conflict_status:{taskId}`，TTL 300 秒。队列任务体保留原始 `keyword`，用户若输入完整号码，队列内容本身会带真号
3. `conflict_worker.php` 消费队列，对 `crm_leads.kh_name`、`crm_contacts.contact_value`、`vdigits` 做 LIKE 模糊匹配。联系人查询第 418-443 行未见 `LIMIT`，也未见按 `crm_leads.status` 过滤，因此可同时命中私海客户、公海客户和残留线索行
4. 结果写入 `waimao_conflict_result:{taskId}`，其中包含完整 `main_phone`、`assist_phone`（worker 约 534-613 行）。若命中联系方式，`repeat_info` 会拼成“主电话：/辅助电话：”加完整号码（第 617-626 行）
5. 前端轮询 `Client::getConflictResult()` 第 7836-7887 行，把 Redis 中的完整结果原样返回浏览器
6. `client/conflict.html` 第 210、236 行直接显示完整电话；第 217-218、258-259 行还会展示 `repeat_info`

关键结论：

- 冲突查询是全库检索，不按负责人过滤
- 内部匹配使用真实号码，这一点必须保持
- 泄露点在最终输出，不在 Redis 内部存储本身
- `getConflictResult()` 只校验 `task_id`，未把结果绑定到发起查询的员工。若 task_id 被他人获得，存在读取他人查询结果的风险
- Redis 结果里保存完整号码。这可以保留为后端内部结果，但返回前端前必须按权限脱敏。脱敏时不能只处理 `main_phone` / `assist_phone`，`repeat_info` 里的完整号码也要处理
- 冲突查询只拒绝空关键词，没有最少输入位数，也没有结果条数上限
- Worker 文件名和 Redis 键仍带 `waimao_` 前缀，属于历史命名，不影响本次“只在输出层脱敏”的判断
- 项目根目录还有备份 Worker 文件，使用旧队列名；当前主链路以 `conflict_worker.php` 和 `waimao_conflict_queue` 为准。运行中进程是否误启备份 Worker，本阶段未验证

### 11.3 新增客户查重（已确认）

- 入口：`Client::add()` POST，第 3209 行起
- 电话解析：`parsePhoneWithPositionTitles()` 第 2831-2886 行，去非数字后必须 11 位
- 查重：`checkDuplicateNew()` 第 2760-2787 行，按 `crm_contacts.contact_value` 精确查，且 `is_delete=0`。新增保存第 3351-3356 行调用该函数
- 若重复，第 2784 行把库中已存在的完整电话和负责人姓名拼进错误提示：`$contactExist['contact_value'] . '客户信息已存在，当前所属人' . $owner`
- 保存：写入 `crm_contacts.contact_value` 与 `vdigits`
- 该链路内部必须继续使用用户输入的真实 11 位号码；返回给前端的失败提示属于输出泄露点

### 11.4 编辑客户查重（已确认）

- `Client::edit()` POST 第 3728-3766 行
- 先调用同一套 `checkDuplicateNew()`，排除自身 `leads_id` 后按完整 `contact_value` 查重；失败时同样走第 2784 行，回显他人完整电话和负责人姓名
- 随后还有一次额外精确查重。若发现重复，错误信息会把**其他客户的完整电话**拼进提示：第 3762 行  
  `'电话号码 ' . $duplicateContact['contact_value'] . ' 已存在于其他客户信息中'`
- 这是输出泄露点。查重本身可继续用真号，但返回给前端的提示不应暴露他人完整号码，或仅对有权查看该客户完整号码的人显示。此点需纳入第二阶段，但提示文案策略待确认。

### 11.5 列表手机号搜索（已确认，存在推断风险）

- `Client::getContactSearch()` 第 470-494 行
- `Client::getContactSearchAll()` 第 1433-1453 行
- 公海 `Liberum::buildPhoneSearchWhere()` 第 135-150 行
- 均为 `contact_value LIKE %keyword%`

风险：员工即使列表号码被脱敏，仍可用 1 位、2 位、3 位逐步试探，观察是否命中某客户，从而推断完整号码。冲突查询同样是 LIKE 模糊匹配，且命中后当前会回传完整主辅电话和 `repeat_info`，推断风险更高。

本阶段不建议擅自改成仅精确匹配，因为会改变现有搜索习惯。可选方案仅作为待确认：

1. 保持模糊搜索，接受一定推断风险
2. 对无完整号码权限的人，限制最少输入位数，例如至少 7 位或必须 11 位
3. 无完整号码权限时只允许精确 11 位搜索

### 11.6 订单侧号码链路（已确认）

- 新增/编辑订单要求 11 位纯数字：`Order::add()` 第 1063-1071 行，`Order::edit()` 第 2313-2318 行
- `OrderService::normalizeContact()` 第 126-139 行只去掉 `+`、`-`、空白，不去掉星号
- `Order::changeyewu()` 第 1840 行起用完整 `contact_value` 精确查找客户
- 返单与历史订单检查：`checkReturnOrderRule()`、`checkHistoryOrderMissing()` 使用完整号码精确匹配。`OrderService::getReturnOrderRuleByContact()` 第 731-803 行在匹配到客户后，把 `matched_contact` 和 `getClientAllPhones()`（第 642-676 行）得到的该客户全部主辅电话放进返回数组；`Order::checkReturnOrderRule()` 第 2141-2146 行把该数组原样 JSON 返回。前端新增页主要使用 `must_return`，但浏览器仍能从接口响应看到这些完整号码
- `checkHistoryOrderMissing()` 主要返回布尔/规则结果，未见把客户电话列表回传
- 订单列表搜索则是 `contact LIKE %keyword%`，例如 `Order::clientSearch()` 第 4248-4249 行

### 11.7 公海领取与导入

- 公海领取 `Liberum::robClient()` 第 1103 行起，领取逻辑按客户 ID 和公海状态，不依赖脱敏号码。领取侧的“冲突”主要是并发领取和唯一日志，不是再做一次电话号码唯一性判断
- 客户导入 `Client::xlsUpload()`、`application/admin/job/ExcelImport.php` 会把真实号码写入 `crm_contacts.contact_value`（约第 408-426 行）。当前导入任务内未检索到应用层按 `contact_value` 的查重查询，运行时唯一性依赖数据库唯一索引 `idx_contact_value`。导入写入和失败回显都必须继续按真实号码处理，不能改成脱敏号
- 本阶段未运行导入，避免写库
- 当前 `Inquiry.php` 未检索到询盘转客户方法。旧线索转客户在 `Clues` 模块，是否仍对内贸员工开放，仍标记未验证

### 11.8 脱敏切入结论

客户查重、冲突检测、Redis 匹配、订单关联都可以保持不变。脱敏只能放在：

- Worker 写完结果之后、返回浏览器之前
- 各列表/详情/导出最终输出之前

不能放在 Model 获取器或全局查询层，否则 `contact_value` 被改成星号后，订单关联、查重、保存会全部失效。

---

## 12. 新增、编辑及保存风险分析

### 12.1 现有编辑回填方式（已确认）

客户编辑 `client/edit.html`：

- 后端把 `$mainPhoneList` 以 JSON 注入页面，第 442 行：`var initMainPhoneList = {$mainPhoneList|raw};`
- 前端把完整号码写入 `more_phones[]` 和 `phone2` 输入框
- 提交时 Layui 序列化整个表单

客户详情 `client/details.html` 同样把完整号码写入只读 input 和同一份 JSON。

订单编辑 `order/edit.html`：

- 输入框 `#contact`
- JS 变量 `window.originalContact` 保存完整号码，第 2503 行
- 历史订单新增页还可通过 URL 参数 `client_phone` 带入完整号码（`history_order/add.html` 第 155-159 行）

结论：当前系统把真实号码放在 HTML、JS 变量和表单字段中。若只在前端把 input 改成星号，F12 仍能看到真号。

### 12.2 脱敏号码覆盖真号的风险（已确认存在，但表现不完全相同）

场景：无完整号码权限的员工打开编辑页，页面若显示脱敏号码，未改电话只改其他字段后保存。

客户编辑：

- `parsePhoneWithPositionTitles()` 会先 `preg_replace('/\D/', '', ...)`
- `138****5689` 去掉星号后只剩 7 位，触发“号码应为11位纯数字”
- 因此更常见的结果是**保存失败**，不是直接把星号写入 `char(11)` 字段
- 但这会阻断“只改其他字段”的正常编辑，属于必须处理的 P1，且若前端校验被绕过、提交了另一串 11 位数字，仍可能改掉别人客户的真号

订单正式保存：

- `normalizeContact()` 不去掉星号
- `ctype_digit()` 失败后返回“请输入11位纯数字联系方式”
- 正式提交较不容易把星号写入订单
- 但同样会阻断正常保存

订单草稿自动保存是更高风险点：

- `Order::autosaveDraft()` 第 5500 行直接 `$data['contact'] = OrderService::normalizeContact(Request::param('contact', ''));`
- 草稿保存未见与正式提交相同的 11 位纯数字强制校验
- 若编辑页把脱敏号码放进 `contact` 并触发自动保存，**存在把订单草稿真号覆盖成带星号字符串的 P0 风险**

历史订单编辑：

- `HistoryOrder::edit()` 会校验 `client_phone`
- 若回填脱敏号码再提交，预期校验失败，但仍需后端明确“无修改权限时忽略电话字段”

发货收货电话：

- 新建发货时默认收货电话来自订单完整 `contact`
- 若该默认值被脱敏后再次保存，可能把 `receiver_phone` 写成星号。发货保存校验细节本阶段未把每一条提交校验都跑通，列为高风险待第二阶段逐项加保护。

### 12.3 查看权限与修改权限必须分开

已确认的现有修改能力：

- 客户负责人可编辑自己的客户，包括电话
- 协同人也可编辑客户，包括电话
- 产品总监、财务专员通过 `canManageAllOrders` 可编辑任意客户
- 订单负责人可编辑自己的订单联系方式
- 财务、产品总监可管理全部订单

本次需求只规定“非本人不能看完整号码”，没有授权取消这些人的原有编辑权。于是出现冲突：

- 协同人、财务、产品总监、主管可能仍能打开编辑页
- 若编辑页必须回填电话才能保存，就会泄露完整号码
- 若编辑页不回填真号，又必须保证保存时不覆盖真号

### 12.4 防覆盖方案比较

**方案 1：后端按原记录回填真号，忽略前端传来的脱敏号码（推荐）**

- 无完整号码查看权限时，编辑页电话框只显示脱敏值，并标记只读
- 保存时后端不采用请求中的电话字段，改为使用数据库原值
- 若请求值含 `*`，一律视为“未提供新号码”，保留原值
- 同时拒绝把任何非 11 位纯数字写入电话字段
- 优点：不把真号放到前端，能保住其他字段可保存
- 缺点：无权限人员不能改电话；若管理层要求其保留改号能力，需要另开“修改但不回显”的流程

**方案 2：无权限时编辑页不展示电话，保存时电话字段缺失则保留原值**

- 前端不提交电话，或提交空值
- 后端发现无完整号码权限且请求未提供合法新号码时，保留原号码
- 优点：前端更干净
- 缺点：要改所有相关表单和自动保存；空值与“用户故意清空”难以区分。客户主电话不允许为空，因此客户场景可用；订单草稿允许不完整，必须额外判断

**不推荐方案：把完整号码放进 hidden、data 属性或 JS 变量，页面只显示星号**

- 这不能防止 F12 / Network / 源码泄露
- 明确禁止作为正式方案

手工构造请求绕过前端时，后端必须自己判断：

1. 当前员工有没有完整号码查看权限
2. 当前员工有没有原有电话修改权限
3. 请求中的电话是真号、脱敏号还是非法值
4. 无查看权限时，即使对方提交了 11 位数字，也不能借编辑接口读取或覆盖其无权查看的号码；是否允许其改号，取决于待确认的修改权限策略

---

## 13. Excel 及其他导出渠道分析

本阶段确认、会带出客户或订单电话的导出/打印通道共 **20** 类。此前写成 16 类，是因为把多页 Layui 打印合并成一类，并且误判“询盘汇总导出不含客户手机号”。补核后更正如下。

| 序号 | 通道 | 实现方式 | 号码字段 | 说明 |
|---|---|---|---|---|
| 1 | 检查客户导出 | 后端 `Client::exportCheckClientExcel` 第 5208 行起 | 主电话、辅助电话；“最新跟进记录”也可能含号码 | 资格判断为超管、`group_id==1` 或 392；当前读的是 `Session::get('group_id')` |
| 2 | 我的询盘导出全部 | 后端 `Operator::exportAll` 第 317 行 | 联系方式 | 与 `perSearch` 同源 |
| 3 | 公海领取记录导出 | 后端 `Liberum::exportPickLog` | 客户电话 | `LiberumPickLogService::getPickLogList()` 未见按当前员工收口 |
| 4 | 公海流入记录导出 | 后端 `Liberum::exportInLog` | 客户电话 | 同类全量日志导出 |
| 5 | 团队询盘汇总原始明细 | 后端 `DataStatistics::exportInquirySummary` 第 1679 行，表头第 1761 行 | `contact_text`，表头“手机号/电话” | 页面 `data_statistics/inquiry_summary_table.html` 第 662 行发起导出。统计模块 `DataStatistics::initialize()` 第 22-30 行只判断模块角色，注释写明不做按当前登录人数据范围收口 |
| 6 | 运营询盘汇总原始明细 | 后端 `DataStatistics::exportOperationInquirySummary` 第 3118 行，表头第 3161 行 | `contact_text` | 页面 `data_statistics/operation_inquiry_summary_table.html` 第 885 行 |
| 7 | 运营页团队询盘汇总导出 | 后端 `Operator::exportInquirySummary` 第 4540 行 | `contact_text` | 与第 5 类重复实现，页面 `operator/main_content.html` 第 2004 行 |
| 8 | 运营页运营询盘汇总导出 | 后端 `Operator::exportOperationInquirySummary` 第 4782 行 | `contact_text` | 与第 6 类重复实现，页面第 2124 行 |
| 9 | 导出订单页自定义 Excel | 前端 `order/exportindex.html` 用列表数据生成 xlsx | `contact` | 列表接口脱敏后，该导出可跟随 |
| 10 | 客户列表 Layui 导出+打印 | `client/index.html` 第 1195 行 `defaultToolbar: ['filter', 'print', 'exports']` | 主辅电话 | **未见超管门槛**。能进客户列表的人即可导出当前表格数据。分页上限含 `9999999` |
| 11 | 全部订单 Layui 导出/打印 | `order/index.html` 第 667 行仅 `aid==1` | `contact` | 导出当前表格数据 |
| 12 | 我的订单 Layui 导出/打印 | `order/personindex.html` 第 799 行仅 `aid==1` | `contact` | 本人订单可完整 |
| 13 | 待审核订单 Layui 导出/打印 | `order/pendingindex.html` 第 934 行仅 `aid==1` | `contact` | 财务等可看他人订单，但 Layui 导出按钮仅超管显示 |
| 14 | 审核失败订单 Layui 导出/打印 | `order/failedindex.html` 第 534 行仅 `aid==1` | `contact` | 同上 |
| 15 | 协同人订单 Layui 导出/打印 | `order/collabindex.html` 第 573 行仅 `aid==1` | `contact` | 协同订单建议脱敏 |
| 16 | 草稿订单 Layui 导出/打印 | `order/draftindex.html` 第 571 行仅 `aid==1` | `contact` | 本人草稿 |
| 17 | 检查订单 Layui 导出/打印 | `client/check_order.html` 第 1032-1033 行仅 `aid==1` | `contact` | 超管本可看完整号码 |
| 18 | 运营成交订单 Layui 导出/打印 | `operator/order.html` 第 594-596 行仅 `aid==1` | `contact` | 按运营数据范围 |
| 19 | 我的询盘 Layui 打印 | `operator/per_list.html` 第 563 行 `defaultToolbar: ['filter', 'print']`，无 `exports` | 联系方式 | 打印当前表格可见列 |
| 20 | 浏览器打印 | 多个已开启 `print` 的 Layui 工具栏 | 当前表格可见列 | 与页面显示同一数据源 |

订单详情 `order/details.html` 的产品明细导出当前导出的是明细表，不是主联系方式；页面本身仍显示完整 `contact`。该明细导出不计入上述 20 类客户/订单电话通道。

未发现独立 PDF 导出客户资料的主流程。合同附件是原文件预览/下载，不是字段导出。未发现客户电话 CSV 下载主流程。历史订单列表显示 `client_phone`，未发现独立导出方法。发货菜单存在 `Ship/exportShip`，当前 `Ship.php` 未检索到对应方法。

我的客户、成交客户、协同人客户、检查客户列表当前 `defaultToolbar` 仅为 `['filter']`，未见 Layui 导出按钮：`personclient/index.html` 第 3329 行、`client/chengjiao.html` 第 1565 行、`jointclient/index.html` 第 1078 行、`checkclient/index.html` 第 2118 行。这些页面仍会在列表 JSON 中返回完整电话，只是没有独立 Layui 导出通道。检查客户仍有独立后端 Excel 导出。

建议：Excel 与网页使用同一套完整号码权限，不改变原有导出资格、筛选、排序和数据范围。询盘汇总导出的原始明细必须纳入第二阶段，不能因为汇总页本身不展示电话就跳过。本阶段未改任何导出代码。

供应链排行、业务人员/团队业绩、订单产品汇总、询盘产品汇总等导出，抽查未见客户手机号列，不纳入上述 20 类。

---

## 14. 非结构化数据电话号码泄露风险

| 类型 | 风险 | 实现难度 | 业务影响 | 建议 |
|---|---|---|---|---|
| 跟进内容 `crm_comment.reply_msg` | 本地已有含 11 位数字的跟进；检查客户 Excel 的“最新跟进记录”会带出 `last_up_records` | 高，需文本识别，误伤金额/订单号 | 跟进是核心协作内容 | 单列待确认，不纳入第一批字段脱敏 |
| 客户/订单备注 | 本地样本暂未扫到 11 位数字 | 中高 | 备注可能被继续写入号码 | 先提示，不自动清洗 |
| 操作日志 description | 本地 217 条含 11 位数字 | 中 | 导入失败弹窗会把原始数据回显 | 展示层可做文本打码，存储是否改写待确认 |
| 通知 `contact` / `message` | 当前写入把完整号码存在 `crm_order_notifications.contact`；当前 `message` 使用订单编号。首页只显示 `message`，但 `getNotifications` 返回整行 `contact`。本地 543 条通知的联系方式和正文仍统计到 11 位数字形态 | 中 | 历史通知正文可能已把号码写进句子；即使正文无号码，JSON 仍带 `contact` | 新通知继续评估是否展示完整 `contact`；旧通知需决定是否展示时替换 |
| 合同附件、图片、PDF | 无法靠字段脱敏 | 很高，涉及 OCR 和原文件权限 | 擅自改附件会影响审核与法务留存 | 明确排除出第一批；不改合同附件权限 |
| 发货快照 JSON | 快照内保存完整客户电话和收货电话 | 中 | 审批回放可能再次带出 | 若接口返回快照，输出前处理 |

本阶段不建议为了号码脱敏去改合同原文件，也不建议直接改历史跟进原文。

---

## 15. Redis 及缓存风险分析

### 15.1 已确认的缓存/Redis 用途

| 机制 | 配置位置 | 是否发现保存并回传客户完整号码 |
|---|---|---|
| Session | `config/session.php`，Redis | Session 保存登录身份，不保存客户列表 |
| ThinkPHP Cache | `config/cache.php`，前缀 `crm_in_` | `Common::initialize()` 缓存菜单、模块、系统配置，未见客户电话结果缓存 |
| Queue 配置 | `config/queue.php` | 导入等队列；客户电话会随导入任务存在，属内部处理 |
| 冲突查询 Redis | `Client::conflict` / `conflict_worker.php` | **是**。结果键保存完整 `main_phone`、`assist_phone`，随后原样返回前端 |
| 业务 Redis 锁 | `Common::redisLock()` | 锁，不是号码缓存 |
| 页面列宽 localStorage | 多个列表页 | 只存列宽/列配置，未见存电话 |
| 失败订单提醒 localStorage | `failed_order_reminder.js` 注释写明不保存客户信息 | 当前实现按订单 ID 等元数据，未见存电话 |
| 发货提交意图 localStorage/sessionStorage | `ship/create_ship.html` | 本阶段未发现把客户电话作为长期本地缓存的证据，完整 payload 是否短暂写入未 100% 排除，标记待确认 |
| 我的询盘搜索状态 sessionStorage | `operator/per_list.html` 第 392-410、487 行，键含当前用户名 | 会保存搜索条件 `keyword.contact`。这是用户自己输入的筛选项，不是列表结果行；切账号后若旧键残留，可能留下上一账号输入过的号码片段 |
| 快捷跟进草稿 localStorage | `personclient/index.html` 第 3435、4530-4538 行，键 `quick_follow_draft_{leadsId}` | 保存跟进文本，员工若在跟进里写入电话，本地草稿会留下该文本 |

### 15.2 风险判断

1. 未发现“超管查询后的完整号码列表被缓存，再给普通员工复用”的共享页面缓存。
2. 冲突查询结果缓存在 Redis，键与 `task_id` 绑定，不与员工绑定。结果在返回前必须按**当前读取者**权限脱敏，不能按“当初发起查询的人”脱敏后缓存成品。
3. 客户转移负责人后，如果未来有人把列表 JSON 做跨请求缓存，会出现旧负责人继续看到完整号码。当前主列表是现查现出，风险较低。
4. 浏览器表格数据在内存中。账号退出后 `Index::logout()` 会 `session(null)`。Layui 表格数据一般随页面销毁；多标签未关时仍可能残留上一账号已加载的完整号码。这是前端残留风险，不是服务端共享缓存。
5. 推荐保留后端内部真号缓存和查重队列，只在最终输出阶段按当前用户脱敏。不要把脱敏结果写回 Redis 业务真源。

本阶段未读取、未修改任何 Redis 业务数据。

---

## 16. 异常电话号码数据情况

以下统计全部来自本地 `crmneimao` 只读聚合，不输出具体号码。

| 数据源 | 总量 | 11 位纯数字 | 空值 | 非 11 位 | 空格/横杠/加号/星号 | 多号分隔 |
|---|---|---|---|---|---|---|
| `crm_contacts.contact_value` | 225 | 225 | 0 | 0 | 0 | 字段本身单号；3 个客户有多条主号 |
| `crm_client_order.contact` | 198 | 181 | 17 条空字符串 | 0 | 0 | 0 |
| `crm_client_order.cphone` | 198 | 0 | 198 条全 NULL | 0 | 0 | 0 |
| `crm_client_history_order.client_phone` | 16 | 16 | 0 | 0 | 0 | 0 |
| `crm_shipping_apply.customer_phone` | 11 | 11 | 0 | 0 | 0 | 0 |
| `crm_shipping_apply.receiver_phone` | 11 | 11 | 0 | 0 | 0 | 0 |
| `crm_order_notifications.contact` | 543 | 543 | 0 | 0 | 0 | 0 |

其他：

- `crm_contacts.vdigits` 与 `contact_value` 不一致：0
- 订单非空 `contact` 都能在有效联系人中找到对应号码：本地未匹配数为 0
- 客户备注、订单备注本地未扫到 11 位数字
- 跟进内容本地有 3 条含 11 位数字
- 未发现已脱敏星号号码，说明当前库仍是真号存储，符合“不要改库内真号”的前提

处理建议：

- 11 位标准号码：按前 3 + `****` + 后 4
- 空值：保持空，不显示星号
- 非 11 位、含符号、多号码：无完整号码权限时不得回传真号。建议统一显示为固定掩码，或“前 3 + 星号 + 后 4”的保守变体；具体规则待确认
- 已含星号的值：视为已脱敏，避免重复处理；同时保存链路必须拒绝把这种值写回数据库
- 列表中逗号拼接的多个主号：拆开后逐个脱敏再拼接
- `main_phone_position_titles` 这类“号码-职位”拼接字段，必须先拆出号码再脱敏
- 本阶段不清洗历史数据，不改号码格式

本地库几乎全是 11 位测试形态号码，**不能证明生产没有固话、+86、空格或历史脏数据**。第二阶段上线前应在授权前提下对生产做同样的只读聚合。

---

## 17. 三种技术方案对比

### 方案 A：纯前端脱敏

做法：Layui templet、CSS、HTML 把号码显示成星号。

- 优点：改动看起来快，页面效果直观
- 缺点：PHP 已经把完整号码给了浏览器
- 泄露途径：F12、Network、页面源码、Layui 导出、打印、JS 变量
- 结论：不能满足“防止泄露”，否决

### 方案 B：统一后端脱敏服务 + 各输出接口接入

做法：业务查询、查重、保存仍用真号；Controller/最终 JSON/HTML/Excel 输出前，按当前登录人和数据归属决定是否脱敏。

- 优点：浏览器拿不到无权查看的真号；不影响查重和保存；符合本项目 Controller 输出、Service 做规则的分层
- 缺点：输出点多，必须有清单并逐个接入；编辑保存要另做防覆盖
- 结论：推荐

### 方案 C：Model 获取器、中间件或全局响应统一替换

做法：查询结果一出来就把电话改成星号，或对所有响应做全局替换。

- 优点：表面上接入点少
- 缺点：本项目大量内部逻辑直接读 `contact_value`、`contact`、`client_phone`。订单关联客户、返单判断、查重、导入、草稿匹配都依赖真号。全局替换会污染这些链路
- 中间件若对所有响应文本替换 11 位数字，还会误伤订单号、金额、日志 ID
- 结论：不适合作为主方案

---

## 18. 推荐的统一脱敏架构

推荐采用方案 B。第二阶段再创建独立服务，建议路径：

`application/admin/service/PhonePrivacyService.php`

本阶段未创建该类。

建议能力：

1. 读取当前有效登录员工，主依据 `session('aid')`，并校验账号启用
2. 判断超管 `admin_id === 1`
3. 判断李营，使用员工 ID，不使用中文姓名
4. 判断是否客户当前负责人，主依据 `pr_user_id`
5. 判断是否订单负责人，主依据订单 `pr_user_id`
6. 判断是否可看完整号码
7. 单号脱敏、多号脱敏、已脱敏值不重复处理
8. 客户行、订单行、列表批量处理
9. 支持页面字段别名：`main_phone`、`aux_phone`、`main_phone_position_titles`、`aux_phone_position_titles`、`main_phone_display`、`aux_phone_display`、`phone_summary`、`display_phone`、`contact`、`client_phone`、`customer_phone`、`receiver_phone`、`phone`、`assist_phone`
10. 支持 Excel 行数据
11. 空值、NULL、异常号码安全处理
12. 只处理输出副本，不改内部业务数组的真号，除非该数组已经确定只用于输出

推荐接入位置，按优先级：

1. 所有列表 JSON 返回前：Client / Order / Liberum / Operator / HistoryOrder / CheckOrder / Follow
2. 详情与编辑 GET 的 assign 前：`ClientDetailService` 结果、`Order::details`、`Order::edit`、`HistoryOrder::detail/edit`
3. 跟进弹窗 JSON：`getClientDetailAndComments` 及受限跟进 payload
4. 冲突查询最终返回：`getConflictResult`
5. 导出：检查客户、询盘、公海记录等后端 Excel；前端 Layui 导出只要列表 JSON 已脱敏即可跟随
6. 通知输出：新通知文案与历史文案分开处理
7. 保存保护：客户编辑、订单编辑、订单草稿自动保存、历史订单编辑、发货保存

不建议接入的位置：

- `Client` / `Contacts` Model 获取器
- `getContactSearch*` 查询条件
- `conflict_worker.php` 内部 SQL
- 订单 `changeyewu`、返单检查、历史订单缺失检查的内部匹配
- Redis 队列中的原始任务数据

身份与负责人判断必须在单次请求内缓存，列表行直接使用已查出的 `pr_user_id`，禁止逐行查库。

---

## 19. 性能及 N+1 风险分析

本项目出现过检查订单因重复查询和循环创建对象导致 MySQL 连接数问题，因此本次必须避免逐行查负责人。

| 问题 | 分析结论 |
|---|---|
| 登录身份能否单次请求复用 | 能。`session('aid')` + 一次 `Admin::getMyInfo()` 即可 |
| 超管和李营是否只需判断一次 | 能。做成请求级静态变量 |
| 能否复用列表已有负责人字段 | 能。客户列表 `l.*` 已含 `pr_user_id`；订单行通常含 `pr_user_id` |
| 是否需要为脱敏额外查负责人 | 大多数列表不需要。少数只返回姓名、不返回 ID 的接口，应改为带上已有 ID，而不是逐行反查 |
| 是否需要批量负责人映射 | 仅当某输出没有负责人 ID、只有客户 ID 或电话时，才允许一次 `whereIn` 批量补齐 |
| N+1 风险 | 若实现成“每行查一次客户负责人”就会出现。必须禁止 |
| 循环中 new Controller | 现有代码已专门用 `OrgWhereHelper` 避免该问题。脱敏服务不得 new Controller |
| 循环中重复连接数据库 | 服务内复用现有 Db 连接，不要每行重连 |
| 分页性能 | 脱敏是内存字符串处理，对分页 SQL 无影响 |
| 大批量导出 | 与列表现有查询共用结果集，导出前批量脱敏即可 |
| 新索引 | 原则上不需要。现有 `pr_user_id`、`contact`、`contact_value` 索引已覆盖主要判断和查重 |
| 新表新字段 | 原则上不需要 |

公海列表、冲突结果如果缺少负责人 ID，应在现有批量查询中顺带取出，不要按电话再查一次客户。

---

## 20. 第二阶段预计新增和修改文件清单

以下是基于当前代码的**预计**清单，第二阶段实施前应按最终确认范围再收缩。本阶段未改这些文件。

### 20.1 预计新增

| 文件 | 目的 |
|---|---|
| `application/admin/service/PhonePrivacyService.php` | 统一身份、归属、脱敏、批量输出处理、保存保护辅助判断 |

如需避免服务类过重，可再评估是否拆一个仅负责掩码算法的小类。默认先 1 个新文件。

### 20.2 预计修改的后端文件

| 文件 | 预计修改位置 | 目的 |
|---|---|---|
| `application/admin/controller/Client.php` | 各列表返回、详情、编辑 GET/POST、跟进 JSON、冲突结果、检查客户导出、转移确认、导入失败日志 | 输出脱敏与保存保护 |
| `application/admin/controller/Order.php` | 各订单列表、详情、编辑 GET/POST、`getLatestDraft`、草稿自动保存、`checkReturnOrderRule` 回传电话 | 输出脱敏与保存保护。`changeyewu` 内部匹配保持真号 |
| `application/admin/controller/Liberum.php` | 公海列表、详情、领取/流入/候选/首次超时、导出 | 公海及日志输出脱敏 |
| `application/admin/controller/HistoryOrder.php` | 列表、详情、编辑 | 历史订单号码控权 |
| `application/admin/controller/Operator.php` | `perSearch`、`exportAll`、`personOrderSearch`、`exportInquirySummary`、`exportOperationInquirySummary` | 运营侧号码输出和询盘汇总导出 |
| `application/admin/controller/DataStatistics.php` | `exportInquirySummary`、`exportOperationInquirySummary` 原始明细中的 `contact_text` | 统计导出号码脱敏 |
| `application/admin/controller/Index.php` | `getNotifications` 及首页通知赋值 | 通知中的号码 |
| `application/admin/controller/ClientFollow.php` | 跟进列表 | 列表号码脱敏 |
| `application/admin/controller/FollowTeam.php` | 团队跟进列表 | 同上 |
| `application/admin/controller/Ship.php` 及/或 `ShippingApplyService.php` | 发货详情、默认收货电话、保存 | 发货号码输出与防覆盖 |
| `application/admin/service/ClientDetailService.php` | `buildDetailViewData` | 详情/编辑回填前可在 Controller 处理；若多处复用则在返回后统一处理 |
| `application/admin/service/ClientFollowService.php` | 跟进列表与弹窗客户信息 | 输出前脱敏 |
| `application/admin/service/CheckOrderService.php` | `search` 返回、受限跟进 payload | 检查订单号码脱敏 |
| `application/admin/service/LiberumPickLogService.php` | 列表组装 `client_phone` 之后 | 可由 Controller 统一处理 |
| `application/admin/service/LiberumInLogService.php` | 同上 | 同上 |
| `application/admin/service/LiberumFirstTimeoutService.php` | 列表/详情号码 | 输出脱敏 |
| `application/admin/service/LiberumAutoCandidateService.php` | 候选电话 | 输出脱敏 |
| `application/admin/service/SuccessClientOrderService.php` | 成交客户订单 `phone` | 输出脱敏 |
| `application/admin/service/ClientOrderService.php` | 客户详情历史订单 | 输出脱敏 |
| `conflict_worker.php` | 原则上不改内部匹配；若要避免 Redis 长期存放可回传真号，也可改为 worker 仍存真号、仅 PHP 出口脱敏 | 保持查重 |

`conflict_worker.php` 推荐保持内部真号，只改 `getConflictResult()` 出口。这样 Redis 逻辑不变。

### 20.3 预计修改的前端文件

后端脱敏后，列表页通常不必为了“显示星号”再改一遍，因为接口已经返回脱敏值。但仍建议修改这些编辑/回填页，避免无权限人员把脱敏值当可编辑真号提交：

- `application/admin/view/client/edit.html`
- `application/admin/view/client/details.html`
- `application/admin/view/order/edit.html`
- `application/admin/view/order/add.html`
- `application/admin/view/order/details.html`
- `application/admin/view/history_order/edit.html`
- `application/admin/view/history_order/add.html`
- `application/admin/view/history_order/detail.html`
- `application/admin/view/ship/create_ship.html`

前端修改只做展示和只读控制，不能作为安全边界。

### 20.4 明确不改

- 数据库结构
- Redis 查重键和 Lua 入队逻辑
- 角色、菜单、检查权限配置
- 合同附件权限与原文件
- Model 获取器
- 生产环境

---

## 21. 第二阶段最小必要实施计划

### 21.1 数量估计

| 项 | 估计 |
|---|---|
| 新增业务文件 | 1 |
| 修改业务文件 | 约 23 到 31 个，取决于发货、通知、跟进 Service 是否都单独改，还是尽量在 Controller 出口收口。补核后需把 `DataStatistics.php` 计入 |
| 数据库结构调整 | 否 |
| Redis 业务逻辑调整 | 否。仅最终读取结果后脱敏 |
| 原有角色权限调整 | 否 |
| 前端模板调整 | 是，主要是编辑/详情回填页 |
| Excel 导出调整 | 是，后端导出点必须改；前端表格导出依赖列表接口 |
| 编辑保存安全保护 | 是，必须做 |

可共用的接入点：

- 客户列表都走 `main_phone` / `aux_phone` 组装，适合列表返回前统一处理
- 订单列表都走 `contact`
- 跟进弹窗集中在 `getClientDetailAndComments`
- 公海日志电话集中在 `client_phone`

### 21.2 推荐实施顺序

1. 先做 `PhonePrivacyService` 和单测式本地脚本，只验证掩码与权限判断，不接业务页
2. 先接只读列表和详情 JSON/HTML，确认 F12 看不到真号
3. 再接冲突查询、检查客户/订单、公海、跟进、通知
4. 再接导出
5. 最后做编辑页和保存保护，优先处理订单草稿自动保存
6. 全量回归查重、下单、领取、审核

### 21.3 推荐测试顺序

1. 先测查重、冲突、下单、保存，确认真号业务未被破坏
2. 再测各角色页面显示和接口响应
3. 再测编辑不改电话直接保存
4. 再测导出、通知、切账号
5. 最后做列表和导出性能观察

### 21.4 回滚

第二阶段应保持小步提交。回滚方式是恢复本阶段列出的业务文件到修改前版本。因为不改库结构、不改库内真号，回滚不需要数据修复。若草稿自动保存已经把星号写入个别草稿，回滚代码后仍需按订单 ID 人工核对这些草稿，这是保存保护必须先做的原因。

---

## 22. 完整号码查看权限测试矩阵

本阶段只制定方案，不执行会改数据的测试。

| 编号 | 账号/场景 | 预期数据范围 | 预期号码 |
|---|---|---|---|
| 1 | 超管查看本人客户 | 保持原范围 | 完整 |
| 2 | 超管查看其他员工客户 | 保持原范围 | 完整 |
| 3 | 超管查看本人及其他员工订单 | 保持原范围 | 完整 |
| 4 | 李营查看其原权限内本人客户/订单 | 不扩大原范围 | 完整 |
| 5 | 李营查看其原权限内其他员工客户/订单 | 不扩大原范围 | 完整 |
| 6 | 普通员工查看本人客户 | 仅本人 | 完整 |
| 7 | 普通员工查看本人订单 | 仅本人 | 完整 |
| 8 | 普通员工查看同团队他人客户 | 若原列表可见 | 脱敏 |
| 9 | 普通员工查看有权访问的他人订单 | 若原列表可见 | 脱敏 |
| 10 | 主管查看下属客户 | 保持团队范围 | 下属号码脱敏 |
| 11 | 主管查看下属订单 | 保持原范围 | 脱敏 |
| 12 | 协同人查看客户 | 协同列表仍可见 | 脱敏 |
| 13 | 财务查看他人订单 | 保持财务原范围 | 脱敏 |
| 14 | 售后查看他人客户或订单 | 保持售后原范围 | 脱敏 |
| 15 | 跨团队检查客户/检查订单人员 | 保持检查范围 | 非本人脱敏 |
| 16 | 公海无负责人客户 | 保持公海可见 | 脱敏 |
| 17 | 公海领取后 | 领取人成为负责人 | 领取人完整，其他人脱敏 |
| 18 | 客户转移前 | 原负责人 | 原负责人完整 |
| 19 | 客户转移后 | 新负责人 | 新负责人完整，原负责人脱敏 |
| 20 | 客户负责人与订单负责人不一致 | 各自原范围 | 客户号按客户负责人，订单号按订单负责人 |
| 21 | 原本无数据权限账号 | 仍不可见该数据 | 不能靠详情 ID 看到号码 |
| 22 | 直接访问详情接口 | 先服从原访问控制 | 即使能进详情，无号码权限也只返回脱敏 |
| 23 | 浏览器 F12 查看接口 | 与页面一致 | 响应中无完整号码 |
| 24 | Excel 导出 | 原导出资格不变 | 按同一号码权限 |
| 25 | 编辑页不改电话直接保存 | 原编辑资格不变 | 真号不被覆盖，其他字段可保存 |
| 26 | 手工提交带星号电话 | 保存失败或忽略电话字段 | 库内仍是真号 |
| 27 | 手工构造请求绕过前端 | 以后端为准 | 不能读到或写坏真号 |
| 28 | 客户查重 | 规则不变 | 内部真号匹配 |
| 29 | 冲突检测 | 规则不变 | 结果展示按权限脱敏 |
| 30 | Redis 查重 | 队列与匹配不变 | 出口脱敏 |
| 31 | 完整电话搜索 | 原搜索能力先保持 | 结果号码按权限显示 |
| 32 | 订单新增及编辑 | 原流程不变 | 下单仍用真号关联客户 |
| 33 | 原有审核流程 | 不变 | 审核人看他人订单时号码脱敏 |
| 34 | 账号切换 | 退出后重新登录 | 不能看到上一账号完整号码 |
| 35 | 大批量列表/导出 | 原性能量级 | 无逐行查库 |

---

## 23. 原有业务功能回归测试清单

- 首页冲突查询可按名称、完整手机号、部分手机号查出原结果集
- 新增客户、编辑客户、电话唯一性提示仍可用
- 我的客户、客户列表、协同客户、成交客户、检查客户列表筛选和分页不变
- 客户详情、写跟进、全部跟进、负责人历史可打开
- 客户转移后负责人变更、原负责人权限变化符合现有规则
- 公海列表、领取、分配、流入/领取记录、首次超时、自动候选
- 我的订单、全部订单、协同订单、草稿、待审核、审核失败、检查订单
- 新增订单时输入完整手机号仍能带出客户、返单规则、历史订单缺失提示
- 订单审核通过/拒绝、失败重提
- 历史订单新增、编辑、导入
- 发货申请默认带出收货电话、提交、审批
- 成交客户审核
- 询盘列表与导出
- 通知已读/删除
- 合同附件原有预览权限不被本次改动
- 检查权限配置页仍仅超管可操作

---

## 24. 数据安全与接口绕过测试清单

- 无权限账号直接请求各列表 JSON，确认响应已脱敏
- 无权限账号直接请求 `Client/details`、`Client/edit`、`Order/details`、`Order/edit`、`HistoryOrder/detail`
- 无权限账号持有冲突 `task_id` 读取 `getConflictResult`
- 无权限账号导出 Excel、Layui 导出、打印
- 编辑页查看源码、JS 变量、hidden、data 属性，确认无真号
- 提交 `138****5689`、提交 7 位数字、提交他人客户真号
- 订单草稿自动保存是否写坏 `contact`
- 客户新增/编辑错误提示是否回显他人完整号码
- `Order/checkReturnOrderRule` 响应中的 `phones`、`matched_contact` 是否按权限脱敏
- 导入失败日志是否回显原始电话
- 通知接口 `message` 是否仍含完整号码
- 发货详情是否返回收货电话和客户电话
- 询盘汇总、运营询盘汇总导出原始明细中的电话是否按权限脱敏
- 客户列表 Layui 导出/打印是否跟随列表接口脱敏
- 切换账号后旧标签页和本地缓存，包括询盘搜索 `sessionStorage` 和快捷跟进草稿
- 用模糊搜索逐步试探号码的可行性，记录为已知残余风险

---

## 25. 待管理层确认的业务边界

1. 协同人能否查看完整客户电话。需求正文倾向于不能。但协同人当前可以编辑客户。
2. 财务、产品总监、售后在审核或处理他人订单时，是否一律脱敏。需求正文倾向于脱敏。
3. 主管查看下属客户/订单时是否一律脱敏。需求正文倾向于脱敏。
4. 李营是否只在原数据范围内看完整号码。本报告按“是”分析。
5. 超管是否严格限定 `admin_id=1`，还是所有 `group_id=1` 或用户名 `admin` 都算。
6. 客户负责人与订单负责人不一致时，是否确认“客户号看客户负责人、订单号看订单负责人”。
7. 公海未领取客户是否一律脱敏。建议是。
8. 收货人电话是否纳入本次范围。它经常等于客户电话，但业务角色不同。
9. 发货审批人不是订单负责人时，是否脱敏。
10. 历史订单按创建人可见，创建人与 `pr_user_id` 不一致时以谁为准。导入历史订单当前会把 `pr_user_id` 写成 0，这类数据的完整号码判断口径也需一并确认。
11. 无完整号码权限但原本能编辑电话的人，是否保留改号能力。
12. 冲突查询、列表模糊搜号是否继续允许无权限人员用部分号码搜索。
13. 查重失败提示是否继续回显他人完整号码。
14. 跟进、备注、通知历史文案、合同附件是否纳入第二阶段，还是单独立项。
15. 异常号码的统一掩码文案。
16. 通知发给订单负责人本人时，是否允许完整号码。建议允许，因为接收人就是负责人。
17. 成交客户接口把前负责人 `pr_user_bef` 也视为可查看订单的人，前负责人是否还能看完整号码。
18. 数据统计和运营询盘汇总导出是否允许继续导出完整号码，还是与网页使用同一套完整号码权限。本报告建议后者。
19. 售后主管角色当前可看运营成交订单全部联系方式，是否一律脱敏。

这些事项未确认前，不建议开始第二阶段写业务代码。

---

## 26. 风险等级及回滚方案

### 26.1 P0：严重泄露或原始数据损坏

1. 后端列表/详情/编辑页/冲突结果把完整号码直接返回浏览器。
2. 订单草稿自动保存缺少 11 位校验，脱敏号可能覆盖草稿真号。
3. 若保存链路未拦截，手工请求可能改写电话字段。
4. 冲突查询结果含他人完整号码，且结果读取未绑定当前员工。
5. `Order::details`、`Order::edit` GET、`HistoryOrder::detail` 存在按 ID 取数后缺少归属校验的既有风险，会放大号码泄露。
6. 新增/编辑客户查重失败时，错误信息回显其他客户完整号码。`checkDuplicateNew()` 第 2784 行，以及编辑额外查重第 3762 行。
7. 导入失败日志可能回显原始电话。
8. 询盘汇总、运营询盘汇总导出的原始明细含完整“手机号/电话”，且统计模块不按当前登录人收口数据范围。

P0 数量：8

### 26.2 P1：主要功能及权限风险

1. 客户/订单正式保存遇到脱敏号会校验失败，导致无法只改其他字段。
2. 协同人、财务、产品总监的编辑权与号码隐藏冲突。
3. 模糊搜号可被用于推断完整号码。
4. 通知正文、操作日志、跟进文本中的号码不会被字段脱敏自动覆盖。
5. 客户负责人与订单负责人不一致时，若判断口径未确认，容易做错权限。
6. 公海、检查权限、跨团队权限若被误当成完整号码权限，会造成继续泄露。
7. `changeyewu` 等接口可被用于探测某完整号码是否存在客户。`checkReturnOrderRule()` 在匹配成功后还会把该客户全部主辅电话放进 JSON `phones`。
8. Session 使用 `group_id` 与登录写入的 `gid` 不一致，若误用于号码权限会造成误判。
9. 历史订单详情缺少权限校验。
10. 发货默认收货电话来自订单完整联系方式，审批链路人员可能看到真号。
11. `Client::toMoveGh()` GET 按传入客户 ID 装配并展示电话，方法内未见负责人或列表可见范围校验。移入公海 POST 第 4730-4741 行只检查客户状态和是否成交，该段也未见负责人校验。

P1 数量：11

### 26.3 P2：显示、兼容与维护风险

1. 多主号逗号拼接、号码与职位拼接字段容易漏脱敏。
2. `cphone` 当前本地为空，但代码仍把它当候选电话列。
3. 备份控制器、备份页面、旧线索页面可能成为遗漏入口。
4. 公海旧弹窗 `libdialog` 电话字段可能本来就没装配成功。
5. Layui 打印/导出依赖前端当前页数据，若某页自己又请求了未脱敏接口会漏。
6. 本地样本几乎全是 11 位号码，生产异常格式仍待复核。
7. 账号切换后的前端残留。
8. Redis 冲突结果继续保存真号，虽可接受，但要求出口处理必须全覆盖。

P2 数量：8

### 26.4 回滚原则

- 第一阶段无业务回滚问题，因为没有改业务代码。
- 第二阶段不改库内真号，回滚以代码回退为主。
- 保存保护上线前，不要先把编辑页改成只显示星号，否则会先造成保存失败或草稿损坏。

---

## 27. 第一阶段最终结论

1. 当前工作区就是内贸版 CRM，路径、Git、PHP、ThinkPHP、本地库均已核实。
2. 客户电话真源是 `crm_contacts.contact_value`，订单电话主字段是 `crm_client_order.contact`。`crm_leads` 没有独立电话列。
3. 超管实际 ID 为 `1`，李营实际 ID 为 `395`，账号启用，角色为“主管加产经”。
4. 客户当前负责人可靠字段是 `crm_leads.pr_user_id`，订单可靠字段是 `crm_client_order.pr_user_id`。现有不少权限仍按姓名判断，第二阶段号码权限应改用 ID，但不借此改掉原有数据范围逻辑。
5. 本地库已存在客户负责人与订单负责人不一致，必须分开判断。
6. 当前所有主要页面和接口都返回完整号码。只做前端星号无法防止泄露。
7. 查重、冲突检测、Redis 匹配、订单按电话关联客户，都可以保持真号内部处理不变。
8. 存在编辑回填真号、草稿自动保存覆盖、冲突结果全库回传等明确风险。
9. 推荐方案是独立后端脱敏服务，在最终输出阶段处理，并同步做保存保护。
10. 不建议改数据库结构，不建议改 Redis 查重逻辑，不建议继承检查客户/检查订单白名单作为完整号码权限。
11. 跟进文本、通知历史文案、合同附件、收货人电话属于需要管理层确认的边界。
12. 第一阶段只读分析已完成，具备提交审核的条件。第二阶段必须等报告审核和待确认事项有结论后再开始改业务代码。

### 未完全验证或未完成项

- 未连接生产库，生产异常号码和数据量未验证
- 未登录浏览器逐页点击，页面清单以菜单、控制器、模板和接口代码为准
- `Client/getClientCommentsPage` 已按代码核对为返回跟进记录，不含客户电话字段；跟进正文仍可能含号码。未做实际响应抓取
- 首页仍链接 `Client/dialogue`，当前 `Client.php` 未检索到 `dialogue()` 方法，是否 404 未做浏览器实测
- 发货列表接口和订单选择接口已核对为不返回电话；发货详情当前返回 `receiver_phone`，未见把 `customer_phone` 放进详情头。发货快照若另有回显接口，仍待单独确认
- 发货导出菜单在 `auth_rule` 中存在 `Ship/exportShip`，当前 `Ship.php` 未检索到对应方法，标记未验证
- 旧模块 `Clues` 是否仍对内贸员工开放，未做菜单实测
- 合同附件、凭证图片未做 OCR
- 未读取 Redis 中现存冲突结果，避免接触可能含真号的缓存内容
- 子目录备份文件未逐一做运行验证
- 备份冲突 Worker 是否仍在运行未验证
- 导入任务是否仅依赖数据库唯一索引、失败时如何回显电话，本阶段只核对了写入代码，未实际跑导入
- 冲突查询、导出等动作是否都已写入 `auth_rule.href`，本阶段未对本地菜单表做逐条核对。若缺少 `href`，现有鉴权只会要求登录

---

## 附录 A. 关键代码定位索引

| 主题 | 位置 |
|---|---|
| 登录写 Session | `application/admin/model/Admin.php` `login()` 12-32 行 |
| 菜单鉴权 | `application/admin/controller/Common.php` `initialize()` 35-61 行 |
| 超管/李营检查客户 | `application/admin/controller/Client.php` 613-636 行 |
| 客户列表团队范围 | `application/admin/model/Client.php` `buildClientSearchAllBaseQuery()` 1249-1283 行 |
| 客户电话批量组装 | `application/admin/model/Client.php` 1342-1416 行 |
| 手机号模糊搜索 | `application/admin/model/Client.php` `getContactSearchAll()` 1433-1453 行 |
| 客户编辑回填 | `application/admin/controller/Client.php` 3849 行起；`application/admin/view/client/edit.html` 442 行 |
| 客户编辑保存与真号删除重插 | `application/admin/controller/Client.php` 3787-3790 行 |
| 客户电话格式校验 | `application/admin/controller/Client.php` `parsePhoneWithPositionTitles()` 2831-2860 行 |
| 冲突入队 | `application/admin/controller/Client.php` `conflict()` 7700-7833 行 |
| 冲突结果出口 | `application/admin/controller/Client.php` `getConflictResult()` 7836-7887 行 |
| 冲突模糊匹配与完整号码回填 | `conflict_worker.php` 418-439、534-613、617-626 行 |
| 新增客户查重失败回显 | `application/admin/controller/Client.php` `checkDuplicateNew()` 2760-2787 行 |
| 返单规则回传客户全部电话 | `application/admin/service/OrderService.php` `getReturnOrderRuleByContact()` 731-803 行；`getClientAllPhones()` 642-676 行 |
| 运营首页冲突查询入口 | `application/admin/view/operator/op_main.html` 271-274 行 |
| 询盘汇总导出含手机号 | `application/admin/controller/DataStatistics.php` `exportInquirySummary()` 1679、1761 行；`exportOperationInquirySummary()` 3118、3161 行 |
| 运营页同类询盘汇总导出 | `application/admin/controller/Operator.php` `exportInquirySummary()` 4540 行；`exportOperationInquirySummary()` 4782 行 |
| 客户列表 Layui 导出无超管门槛 | `application/admin/view/client/index.html` 1195 行 |
| 运营成交订单全量范围含售后主管角色 | `application/admin/service/PersonOrderService.php` 41-47 行 |
| 全量订单权限 | `application/admin/service/OrderService.php` `canManageAllOrders()` 27-40 行 |
| 订单号码清洗 | `application/admin/service/OrderService.php` `normalizeContact()` 126-139 行 |
| 订单正式保存校验 | `application/admin/controller/Order.php` 1063-1071、2313-2318 行 |
| 订单草稿自动保存写 contact | `application/admin/controller/Order.php` `autosaveDraft()` 5500 行 |
| 订单详情按 ID 加载 | `application/admin/controller/Order.php` `details()` 3386-3397 行 |
| 检查订单跨团队名单 | `application/admin/service/CheckOrderService.php` 815-821 行 |
| 受限跟进仍返回真号 | `application/admin/service/CheckOrderService.php` `buildRestrictedFollowDialogClient()` 1056-1094 行 |
| 公海列表电话组装 | `application/admin/model/Liberum.php` 226-290 行 |
| 历史订单详情 | `application/admin/controller/HistoryOrder.php` `detail()` 229-259 行 |
| 发货默认收货电话 | `application/admin/service/ShippingApplyService.php` 354-355 行 |
| 订单草稿回填电话 | `application/admin/controller/Order.php` `getLatestDraft()` 5268-5285 行 |
| 客户详情历史订单不返回电话 | `application/admin/service/ClientOrderService.php` 57、109 行 |
| 通知接口返回整行 contact | `application/admin/controller/Index.php` `getNotifications()` 526-549 行 |
| 当前通知写入不含号码文案 | `application/admin/controller/Order.php` 3857-3866 行；`OrderService.php` 2103-2112 行 |
| 历史订单导入负责人 ID 写 0 | `application/admin/controller/HistoryOrder.php` `importDo()` 515-516 行 |
| 缺少菜单 href 时跳过节点校验 | `application/admin/controller/Common.php` `initialize()` 55-59 行 |
| 我的客户快速跟进表电话 | `application/admin/controller/Client.php` `quickFollowList()` 5870 行；`ClientFollowService::buildQuickFollowListRows()` 1296-1297 行 |
| 移入公海确认页装配电话 | `application/admin/controller/Client.php` `toMoveGh()` GET 4806-4882 行 |
| 公海详情权限读取 Session role | `application/admin/controller/Liberum.php` `getClientDetails()` 1348-1351 行 |

## 附录 B. 本地库只读统计摘要

- 联系人电话 225 条，全部为 11 位纯数字
- 订单 198 条，其中联系方式为空 17 条，其余为 11 位
- `cphone` 全空
- 客户与订单负责人不一致 9 条
- 公海客户 10 条
- 评论中含 11 位数字 3 条
- 操作日志描述中含 11 位数字 217 条
- 通知 543 条，联系方式和正文均含 11 位数字形态

以上数字只描述本地库，不含任何真实完整号码。
