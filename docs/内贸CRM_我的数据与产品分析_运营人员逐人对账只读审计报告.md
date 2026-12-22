# 内贸 CRM“运营管理 → 我的数据、产品分析”第一阶段只读专项审计报告

> 审计性质：第一阶段只读专项审计（仅读取代码、配置、模板与本地 MySQL 只读查询；未修改任何业务代码、模板、配置或数据库；未执行 commit/push/deploy）。  
> 敏感信息说明：报告中涉及端口名称内嵌手机号等敏感字段，已统一脱敏为 `138****3643` 形式。  
> **口径订正说明（2026-12-22 业务方确认）**：经本地库 `crm_inquiry` 核实，刘彪（`admin_id=317`）的 `inquiry_id = 12` 确实对应 `inquiry_name = 'C端'`（`channel = 'C端'`，`port_id = ''`）。业务方确认刘彪为 **C 端运营管理人员**，其 `port_id` 为空表示查看**整个 C 端渠道（`inquiry_id = 12`）**的统计（含 C 端下所有端口，包括未配置端口及未分配给具体运营人员的 C 端端口），既不是返回 0，也不是查看全组织所有渠道。刘彪作为**明确的管理特例**处理；其他 `port_id` 为空的运营账号不得自动获得整渠道查看范围，仍应返回空集。本文相关结论、修改建议与验收断言已同步订正。

---

## 一、项目基线与文件调用链

### 1.1 工作区与运行环境基线

| 核验项 | 实际结果 |
|---|---|
| 工作区绝对路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 分支 | `master`（上游跟踪 `github3/master`） |
| Git HEAD | `8c37213ef4052036dd5ef98a00e6ab7bcbec2b2a` |
| 审计前工作区状态 | 干净（无未提交修改） |
| 数据库配置 | `config/database.php`：`127.0.0.1:3306`，库名 **`crmneimao`**，前缀 `''`，确认为**内贸版 CRM** |
| 数据库与 PHP 版本 | MySQL `5.7.26`；PHP `7.4.3` |
| 时区与采样基准时间 | 应用 `config/app.php` `default_timezone = Asia/Shanghai`；MySQL `@@session.time_zone = SYSTEM`、`@@global.time_zone = SYSTEM`；审计采样时刻数据库 `NOW()` = `2026-12-22 11:00:26`，与 PHP `Asia/Shanghai` 一致 |
| 本地库数据规模 | `crm_leads` 共 **112 条**（`at_time` 跨度 `2025-08-21` ~ `2026-12-18`，`to_kh_time` 跨度 `2026-05-13` ~ `2026-08-20`）；`crm_client_order` 共 **199 条**（`order_time` 跨度 `2025-12-17` ~ `2026-12-01`）；`admin` 全部属于 `org = ',豫工,'` |

### 1.2 菜单权限与真实路由

从 `auth_rule` 与 `auth_group` 表核对得到：

| 菜单层级 | `auth_rule.id` | `pid` | `href` | `menustatus` | `authopen` | 当前拥有该菜单权限的角色组（`auth_group.rules`） |
|---|---|---|---|---|---|---|
| 运营管理（父级） | `314` | `0` | `Operator` | `1` | `0` | `group_id=1`(超级管理员)、`group_id=12`(运营) 等 |
| 运营管理 → 我的数据 | `317` | `314` | `Operator/perPanel` | `1` | `0` | `group_id=1`(超级管理员)、`group_id=12`(运营) |
| 运营管理 → 产品分析 | `324` | `314` | `/admin/products/main` | `1` | `1` | `group_id=1`(超级管理员)、`group_id=12`(运营)、`group_id=13`(产品总监) |

> 注：`Common::initialize()`（`application/admin/controller/Common.php:55`）按 `where('href', MODULE_NAME . '/' . ACTION_NAME)`（即 `products/main`）查 `auth_rule.id`，而菜单 `324` 的 `href` 带了前缀 `/admin/products/main` 且 `authopen=1`，故访问 `Products/main` 时 `$this->HrefId` 实际查不到规则记录（非超管即使未授权菜单也可直访 URL）。此外 `Index::index()`（`application/admin/controller/Index.php:73-75`）将 `group_id=13`（产品总监）的默认首页指向 `Products/main`，将 `group_id=12`（运营）的默认首页指向 `Operator/main`。

### 1.3 完整文件调用链

#### （1）运营管理 → 我的数据（`Operator/perPanel`）

1. **GET 首屏加载**：`application/admin/controller/Operator.php::perPanel()`（L750–L762）
   - 默认强行注入 `$params['keyword']['timebucket'] = 'today'`，立即调用 `getPerPanelData($params)`（L1051–L1183），渲染 `application/admin/view/operator/per_panel.html`，内嵌 `{include file="operator/per_content"/}`。
2. **POST 查询刷新（AJAX）**：`per_panel.html`（L349–L359）
   - 点击“查询数据”触发 `POST {:url('Operator/perPanel')}`，参数 `{ keyword: data.field }`（包含 `timebucket`、`at_time`），服务端调用 `getPerPanelData($params)`，渲染局部模板 `application/admin/view/operator/per_content.html` 并覆盖 `#search-con`。
3. **核心查询调用链**：
   - 账号获取：`Admin::getMyInfo()`（`application/admin/model/Admin.php:40-54`，优先读 `session('user_info')`）+ 二次查库 `Db::table('admin')->where('admin_id', $current_admin['admin_id'])->find()`（`Operator.php:1060`）。
   - 角色分支：`Common.php:27-29` 定义 `$yygid = 12`（运营）、`$ywzgid = 11`（业务主管）、`$ywgid = 10`（业务员）。`getPerPanelData()` L1064–L1065 判定 `$is_yw = in_array(group_id, [10, 11])`、`$is_yy = (group_id == 12)`。
   - 组织条件：`Common::getOrgWhere()` → 委托 `application/admin/service/OrgWhereHelper.php::getOrgWhere()`（`org IN (...) OR org LIKE '%,org,%'`）。
   - 时间条件：`Common::buildTimeWhere()`（L411–L460）与 `Common::getClientimeWhere()`（L475–L482，`at_time BETWEEN ... OR to_kh_time BETWEEN ...`）。
   - 左侧两张表（`yw_data.list` 业务员询盘汇总、`yw_data.total` 团队询盘汇总）：调用 `Operator::getLeadsSubQuery($l_where_sub, 'pr_user')`（L1185–L1238），对 `admin a`（`org` + `is_open=1` + `group_id IN (10,11)`）做 `LEFT JOIN` 子查询 `l`。
   - 右侧表（`product_data.oper_prod` 询盘产品汇总）：`Operator.php:1138–L1177`，直接查 `crm_leads l LEFT JOIN crm_products p ON l.product_name = p.id`，按 `IFNULL(p.product_name, l.product_name)` 分组。

#### （2）运营管理 → 产品分析（`Products/main`）

1. **GET 首屏加载**：`application/admin/controller/Products.php::main()`（L585–L609）
   - GET 请求**不执行任何统计查询**，仅传 `$data['org']`，渲染 `application/admin/view/products/main.html`（内嵌空数据 `main_content.html`）。
2. **首屏自动 + 手动 POST 查询（AJAX）**：`products/main.html`（L291–L318）
   - `$(document).ready` 立即发起 `POST {:url('Products/main')}`，携带 `{ keyword: { timebucket: $('#dateRange').val() || 'today', at_time: $('#at_time').val() } }`；点击“查询数据”同样 `POST Products/main`。
3. **核心查询调用链**（`Products.php:590–L1361`）：
   - 时间取值：`$timebucket = !empty($keyword['timebucket']) ? $keyword['timebucket'] : ($keyword['at_time'] ?? '');`（L592）。
   - `getOperProdData($org, $timebucket)`（L612–L675）：询盘产品汇总。
   - `getOrderProdData($org, $timebucket)`（L678–L807）：销售产品汇总（`crm_client_order` + `crm_order_item` 两段合并）。
   - `productCategoryCount($org, $timebucket)`（L812–L1009）：询盘产品厂家汇总（`oper_prod_category`）+ 销售产品厂家汇总（`order_prod_category`）。
   - `productCountryCount($org, $timebucket)`（L1012–L1361）：销售产品地区汇总（`order_prod_country`）以及 3 组已在 `products/main_content.html`（L195–L378）中被 HTML 注释掉、但后端仍每次全量执行的地区统计查询（`oper_prod_country`、`order_prod_category_country`、`oper_prod_category_country`）。

#### （3）关联对照入口（`Operator/main` 控制面板与 `Operator/perList` 我的询盘）

- `Operator::main()` → `getPanelData()`（`Operator.php:764–L1019`）与 `getYyLeadsSubQuery()`（L1245–L1348）：运营控制面板的业务员汇总、运营人员汇总（`yy_data`）、运营团队汇总（`yy_data.total`）、询盘产品 TOP10（`oper_prod`，不含 `p.is_deleted=0`）、`getProdAll()`（L1350–L1494，注意询盘时间仅查 `at_time` 未查 `to_kh_time`）。
- `Operator::perList()` → `perSearch()`（L52–L188）：运营“我的询盘”列表，使用 `applyInquirySummaryExcludeRepeatLead` 排除返单，且仅当 `port_id` 非空时才叠加端口过滤（即若只配了 `inquiry_id` 未配 `port_id`，按整个渠道展示，与 `perPanel` 行为不一致）。

---

## 二、两页逐指标统计口径对照表

| 指标模块 | 所在页面 / 方法 | 数据源主表 | 人员/权限过滤口径 | 渠道与端口匹配方式 | 组织（`org`）过滤 | 状态与软删除过滤 | 时间字段与边界 | 分组与计数方式 |
|---|---|---|---|---|---|---|---|---|
| 业务询盘汇总（按业务员） | 我的数据 `Operator::getPerPanelData` → `getLeadsSubQuery` | `admin a` LEFT JOIN `crm_leads l` | `a.group_id IN (10,11)` 且 `a.is_open=1`；登录者按角色分支：<br>• `$is_yw(10/11)`: `l.pr_user=本人`<br>• `$is_yy(12)` 且配齐 `inquiry_id+port_id`: 按本人渠道端口<br>• **其他角色(含 `admin`)或 `port_id` 为空的运营(如刘彪)**: **无个人/渠道过滤，放开全量** | `l.inquiry_id = admin.inquiry_id` AND `(FIND_IN_SET(p, l.port_id)>0 OR ...)` | `a.org` 过滤 + 子查询 `pr_user IN (本组织全部admin.username)` | `l.status = 1`（排除公海 `status=2`） | `at_time BETWEEN ... OR to_kh_time BETWEEN ...`；若同时传 `timebucket` 和 `at_time` 会叠加 AND | `GROUP BY a.username, a.team_name`，`COUNT(l.id)`（含 0 值行） |
| 业务询盘汇总（按团队） | 我的数据 `Operator::getPerPanelData` → `getLeadsSubQuery` | 同上 | 同上（**同样排除 `group_id NOT IN (10,11)` 与 `is_open=0` 的跟进人**） | 同上 | 同上 | `l.status = 1` | 同上 | `CASE WHEN team_name为空 THEN '未分组' ELSE TRIM(team_name) END`，`COUNT(l.id)` |
| 询盘产品汇总（个人） | 我的数据 `Operator::getPerPanelData`（L1138–L1177） | `crm_leads l` LEFT JOIN `crm_products p` | 仅 `$is_yw` 或 (`$is_yy` 且 `inquiry_id+port_id` 非空) 才执行查询；**其余角色（含 `admin`、未配端口运营）直接返回 `[]`** | 运营：`l.inquiry_id = 本人` AND `FIND_IN_SET(p, l.port_id)>0`（代码中叠加了两次相同条件） | **无 `org` 过滤**（未过滤 `p.org` 和 `l.pr_user` 所属组织） | `l.status = 1`；`l.product_name <> '' AND IS NOT NULL`；**无 `p.is_deleted=0` 过滤** | 同上（`at_time OR to_kh_time`） | `GROUP BY IFNULL(p.product_name, l.product_name)`，`COUNT(l.id)` |
| 运营人员汇总 / 运营团队汇总（对照） | 控制面板 `Operator::getPanelData` → `getYyLeadsSubQuery` | `admin a` LEFT JOIN `crm_leads l` | 本组织 `group_id=12`、`is_open=1`、`inquiry_id+port_id` 非空 | ON 条件按每位运营拼接 `(a.admin_id=X AND l.inquiry_id=Y AND FIND_IN_SET(...))` | `a.org` 过滤（`l` 无独立 `org` 过滤） | `l.status = 1`；团队汇总额外 `a.team_name <> ''` | `at_time OR to_kh_time` | `COUNT(l.id)`（多人共享端口时会按人/按团重复计入） |
| 询盘产品汇总（组织级） | 产品分析 `Products::getOperProdData`（L612–L675） | `crm_leads l` LEFT JOIN `crm_products p` | 查询本组织 `is_open=1` 且 `inquiry_id+port_id` 非空的 **全部 `admin`（未限 `group_id=12`）**；**若结果为空则不加渠道条件，退化为全库询盘** | 所有命中运营的 `(l.inquiry_id='X' AND (FIND_IN_SET(...)))` 以 `OR` 合并入 `WHERE` | 仅在查 `admin` 时滤 `org`；**主查询无 `p.org` 与 `l` 组织过滤** | `l.status = 1`；`l.product_name` 非空；**`WHERE p.is_deleted = 0`（将 LEFT JOIN 退化为 INNER JOIN）** | `timebucket` 优先，为空才取 `at_time`；字段 `at_time OR to_kh_time` | `GROUP BY IFNULL(p.product_name, l.product_name)`，`COUNT(l.id)` |
| 询盘产品厂家汇总 | 产品分析 `Products::productCategoryCount`（L904–L925） | `crm_leads l` LEFT JOIN `crm_products p` LEFT JOIN `crm_product_category c` | 同 `getOperProdData`（若无运营配置则退化为全库） | 同 `getOperProdData` | **`p.org` 过滤**（与 `getOperProdData` 不一致） | `l.status=1`、`p.is_deleted=0`、`c.is_deleted=0`、`c.category_name` 非空 | 同上（`at_time OR to_kh_time`） | `GROUP BY c.category_name`，`COUNT(*)` |
| 销售产品汇总 | 产品分析 `Products::getOrderProdData`（L678–L807） | `crm_client_order o`（`query1`）；`o LEFT JOIN crm_order_item oi`（`query2`，仅 `o.product_name` 为空） | 同 `getOperProdData` 选人规则（无 `group_id=12` 限制；无运营配置时退化为全库订单） | 将运营的 `inquiry_id`/`port_id` 转为 `inquiry_name`/`port_name`，按 `o.source='...' AND (o.source_port='...' OR ...)` 文本精确匹配 | **无 `o.org` 过滤，无 `pr_user` 组织过滤** | **无 `check_status` 过滤**（未审/待审/驳回订单全部计入）；**无 `p.is_deleted` 过滤** | `order_time BETWEEN ...` | `query1`：`COUNT(o.id)`（订单头数）；`query2`：`COUNT(o.id)`（明细行数）；**均非产品件数 `SUM(oi.qty)`** |
| 销售产品厂家汇总 | 产品分析 `Products::productCategoryCount`（L928–L1008） | `o`（或 `o+oi`）LEFT JOIN `crm_products p ON product_name = p.product_name` LEFT JOIN `crm_product_category c` | 同 `getOrderProdData` | 同 `getOrderProdData` | `p.org` 过滤 | **无 `check_status` 过滤**；`p.is_deleted=0`、`c.is_deleted=0` | `order_time BETWEEN ...` | 按**产品名称文本 JOIN `crm_products`** 后 `COUNT(*)`；**同组织同名产品会触发笛卡尔积翻倍计数** |
| 销售产品地区汇总 | 产品分析 `Products::productCountryCount`（L1150–L1266） | `crm_client_order o`（+ `oi`） | 同 `getOrderProdData` | 同 `getOrderProdData` | 无 `o.org` 过滤 | 无 `check_status` 过滤；要求 `(province+city)` 或 `country` 非空 | `order_time BETWEEN ...` | PHP 合并 `province+' '+city` 或 `country`，`COUNT(*)` |

---

## 三、运营人员逐人对账表（7 名重点人员 + 其余 6 名运营组 + admin）

### 3.1 人员身份与配置普查结论

通过对 `admin` 表执行全表排查（检索条件：目标 7 人姓名 + `admin_id=1` + `group_id=12` + 任意非空 `inquiry_id`/`port_id`/`channel`），共确认 **14 个相关账号**（除下表外，数据库无任何其他账号拥有 `group_id=12` 或配置了 `inquiry_id`/`port_id`/`channel`）：

- **姓名勘误（重要）**：重点名单中的“**靳明亮**”在 `admin` 表中**不存在**；实际对应运营账号为 `admin_id = 321`、姓名 **`晋明亮`**（`group_id=12`，猛虎队，C 端，已配置 11 个端口）。报告按真实库名 `晋明亮`（并注明对应原名单“靳明亮”）进行对账。
- **未遗漏补充核查的运营组账号（6 人）**：`张渊明(320)`、`刘彪(317)`、`韩舒心(322)`、`杨康(406)`，以及已禁用运营账号 `胡旭(316, is_open=0)`、`抖音备用(315, is_open=0)`。
- **对比账号（1 人）**：`admin(1, group_id=1)`（现有截图登录账号）。

### 3.2 逐人行为与配置核对（7 项通用核查）

1. **多值配置核对**：
   - `admin.inquiry_id`：所有 13 名运营账号均为**单值**（`10`/`11`/`12`）；`admin(1)` 为 `NULL`。
   - `admin.port_id`：**10 名运营为逗号分隔多值**（如关浩/张渊明/晋明亮各 11 个端口、王腾 10 个端口、韩舒心 5 个端口、常卢鑫 3 个端口、丁振明/李鹏辉各 2 个端口）；2 名为单值（翟巧巧 `21`、杨康 `82`，另禁用账号胡旭 `23`、抖音备用 `22` 为单值）；**1 名为空（刘彪 `admin_id=317`，`inquiry_id=12, port_id=''`）**。
   - `crm_leads.port_id`：字段类型为 `varchar(255)`，但当前本地 `crmneimao` 全部 112 条记录中 **多值 `port_id`（含逗号）为 0 条**（全为单值或空串）。
2. **回溯口径核对**：`crm_leads.oper_user` 在本地库 112 条记录中 **全部为 `NULL`**；两页均不按录入时运营负责人统计，而是 **100% 按当前 `admin.inquiry_id` + `admin.port_id` 回溯匹配全部历史询盘**。一旦运营交接/调整端口配置，历史各月统计即时整体漂移。
3. **同渠道端口多人共享核对**：当前本地库 13 名运营的 `(inquiry_id, port_id)` **无任何重叠（重叠数 = 0）**。但在代码层，若生产库将同一 `(inquiry_id, port_id)` 同时配给多人：
   - `Operator/perPanel` 各自登录查看时均会完整计入该询盘，个人汇总相加会产生重复；
   - `Operator/main` 的 `getYyLeadsSubQuery`（`yy_data.list` / `yy_data.total`）因按 `admin a LEFT JOIN l` 统计，**个人之和与团队之和均会重复计数**；
   - `Products/main`（`getOperProdData`）在 `WHERE` 中用 `OR` 拼接，**单页合计不会按运营人数重复**。
4. **禁用人员与未配置端口人员处理**：
   - 禁用账号（`is_open=0`）：`胡旭(316, port_id=23)` 无法登录，`Products/main` 与 `Operator/main` 均因 `is_open=1` 排除其名下 **2 条 `status=1` 历史询盘（ID `27, 33`）**。
   - 未配端口账号：`刘彪(317, group_id=12, inquiry_id=12[C端], port_id='')` 是 **C 端运营管理人员（明确管理特例）**，业务口径应统计整个 C 端渠道（`inquiry_id = 12`，含未配置端口及未分配给具体运营人员的 C 端端口）。但现代码登录“我的数据”时，因 `!empty($current_admin_info['port_id'])` 为假，**`yw_data` 取消了 `inquiry_id = 12` 筛选，直接泄露全组织非 C 端数据（88 条，其中多算非 C 端 85 条、同时因非 10/11 组漏算 C 端 `id=5`）；而 `oper_prod` 直接返回空数组 `[]`（漏算全部 4 条 C 端有效询盘）**。其他非特例的 `port_id` 为空运营账号，不得自动获得整渠道范围，应返回空集。
5. **询盘转移与跟进人角色变化影响**：询盘在 `crm_leads` 转移给非 `group_id IN (10,11)` 角色（如 `group_id=14` 产品经理、`18` 产经加检委、`19` 主管加产经、`22` 副主管加产经）或已禁用跟进人（如 `闫雪 is_open=0`）后，**`Operator/perPanel` 的业务员汇总与团队汇总会立即漏计该询盘，而同一页面的询盘产品汇总仍然计入**，造成同页左右口径撕裂。
6. **状态、公海回捞、组织与软删产品影响**：
   - `status=2`（公海）被两页全部排除（本地库共 10 条，其中丁振明端口 7 条、张渊明端口 1 条、B2B 2 条）。
   - `getClientimeWhere` 使用 `at_time BETWEEN ... OR to_kh_time BETWEEN ...`，导致跨月从公海回捞的 **7 条 `status=1` 询盘**（ID `11, 32, 36, 74, 76, 86, 94`）同时出现在录入月与回捞月，按月加总必然重复。
   - `Products::getOperProdData` 的 `WHERE p.is_deleted = 0` 会剔除已软删除产品的历史询盘（本地库剔除 **11 条 `status=1` 询盘**：丁振明 9 条、李鹏辉 1 条、张渊明 1 条），而 `Operator/perPanel` 未过滤 `p.is_deleted`，导致两页同一运营、同一时间段产品数不一致。

### 3.3 逐人询盘对账表（本地 `crmneimao` 固定全量样本：`2025-08-01 00:00:00` ~ `2026-12-31 23:59:59`）

> **关于“页面显示值”的明确声明**：本阶段为只读审计，未修改用户密码或伪造登录态进入各账号浏览器会话，因此所有账号“页面显示的询盘数”均严格标记为 **`未取得页面值`**，以下独立重算值均基于当前仓库实际代码 SQL 在本地 `crmneimao` 数据库执行得出。  
> **关于样本窗口说明**：当前系统“今天”为 `2026-12-22`，本地库当天 0 条询盘；为确保 14 名账号的每条差异询盘均暴露无遗，主表采用固定全量区间 `2025-08-01 00:00:00 ~ 2026-12-31 23:59:59`（覆盖库内全部 112 条询盘），并在 3.5 节补充固定年度（`2026全年`）、固定单月（`2026-03`）及固定单日（`2026-07-03`、`2026-08-20`）样本对账。

| 分类 | 姓名 | `admin_id` | 角色 / 团队 / 状态 | 渠道与端口配置（手机号脱敏） | 页面显示询盘数 | 现代码重算：`perPanel` 业务汇总 (`yw_data`) | 现代码重算：`perPanel` 产品汇总 (`oper_prod`) | 按唯一询盘 ID 重算（`status=1` / 全状态） | 重复计入数 | 漏计数（相对本人 `status=1` 唯一 ID） | 差额涉及询盘 ID | 差额原因 |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| **重点7人** | **丁振明** | `312` | 运营(`12`) / 亮剑队 / 启用 | 竞价(`10`)：`12`(竞价卡1-138\*\*\*\*3643), `14`(竞价卡3-189\*\*\*\*0759) | 未取得页面值 | **43** | **50** | **50** / 57 | 0 | `yw_data` 漏 **7**；`Products/main` 漏 **9**；公海排除 **7** | `yw` 漏：`4,34,41,46,51,56,107`；删品漏：`4,8,11,13,14,15,16,17,18`；`status=2`：`7,9,10,37,57,71,75` | 1) 7 条跟进人属 `group_id=14/18/19` 或 `is_open=0`(闫雪)，被 `yw_data` 过滤；2) 9 条关联已删产品 `ID:107`，`Products/main` 剔除而 `perPanel` 保留；3) 7 条在公海 |
| **重点7人** | **李鹏辉** | `311` | 运营(`12`) / 亮剑队 / 启用 | 竞价(`10`)：`13`(竞价卡2-187\*\*\*\*7423), `15`(竞价卡4-189\*\*\*\*5091) | 未取得页面值 | **9** | **12** | **12** / 12 | 0 | `yw_data` 漏 **3**；`Products/main` 漏 **1** | `yw` 漏：`35,43,49`；删品漏：`12` | 1) 3 条跟进人均为 `group_id=14` 产品经理（申振宇/李燕慧/周岚），被 `yw_data` 过滤；2) `id=12` 关联已删产品 `ID:107`，`Products/main` 剔除 |
| **重点7人** | **关浩** | `319` | 运营(`12`) / 猛虎队 / 启用 | C端(`12`)：`25,26,27,28,29,31,32,33,34,35,81`（11个店铺端口） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 本地库无其配置端口询盘（但有 1 笔历史成交订单 `ID=149` 京东豫发） |
| **重点7人** | **王腾** | `323` | 运营(`12`) / 猛虎队 / 启用 | C端(`12`)：`54,55,56,60,61,62,57,63,58,64`（10个店铺端口） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 本地库无其配置端口询盘（但有 1 笔历史成交订单 `ID=87` 京东路达机械） |
| **重点7人** | **晋明亮**（原名单“靳明亮”） | `321` | 运营(`12`) / 猛虎队 / 启用 | C端(`12`)：`37,38,39,42,43,44,45,40,47,41,46`（11个店铺端口） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 库中无“靳明亮”，核实为“晋明亮”；本地库无其端口询盘（有 5 笔历史订单 `33,46,155,240,247`） |
| **重点7人** | **常卢鑫** | `313` | 运营(`12`) / 聚量队 / 启用 | 抖音(`11`)：`19,20,18`（抖音卡1/2/3-189/190\*\*\*\*） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 本地库抖音渠道仅有 `port_id=78`(微信搜索,10条未分配) 与 `port_id=23`(胡旭,2条) |
| **重点7人** | **翟巧巧** | `314` | 运营(`12`) / 聚量队 / 启用 | 抖音(`11`)：`21`（抖音卡4-189\*\*\*\*7253/199\*\*\*\*0759） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 本地库无 `port_id=21` 询盘 |
| 其他运营 | **张渊明** | `320` | 运营(`12`) / 猛虎队 / 启用 | C端(`12`)：`30,36,53,59,65,66,67,69,70,24,68`（11个端口） | 未取得页面值 | **3** | **4** | **4** / 5 | 0 | `yw_data` 漏 **1**；`Products/main` 漏 **1**；公海排除 **1** | `yw` 漏 & 删品漏：`5`；`status=2`：`65` | `id=5` 跟进人为安晓娜(`group_id=14`)且关联已删产品 `ID:29`；`id=65` 在公海 |
| 其他运营（管理特例） | **刘彪** | `317` | 运营(`12`) / 猛虎队 / 启用（C端运营管理） | C端(`12`)：**`port_id` 为空 `""`（整 C 端渠道）** | 未取得页面值 | **88（多算非C端85条、漏算C端1条）** | **0（漏算4条）** | **4** / 5（公海 `65`） | **多算非C端 85** | `yw_data` 漏 C端 **1**；`oper_prod` 漏 C端 **4**；`Products/main` 漏 C端删品 **1** | 多算非C端 85 条（全量非12渠道且属10/11组）；`yw` 漏 C端：`5`；`oper_prod` 漏 C端：`5,39,100,114`；`status=2`：`65` | **代码缺陷**：`port_id` 为空时 `getPerPanelData` 跳过整个运营过滤分支，导致 `yw_data` 取消 `inquiry_id=12` 放开全组织（多算 85 条非 C 端），且 `group_id IN (10,11)` 漏算 C 端 `id=5`；`oper_prod` 返回空（漏算全部 4 条 C 端） |
| 其他运营 | **韩舒心** | `322` | 运营(`12`) / 猛虎队 / 启用 | C端(`12`)：`48,49,50,51,52`（5个店铺端口） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 本地库无其配置端口询盘 |
| 其他运营 | **杨康** | `406` | 运营(`12`) / 猛虎队 / 启用 | C端(`12`)：`82`（淘宝河南豫工机械制造） | 未取得页面值 | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 本地库无其配置端口询盘 |
| 禁用运营 | **胡旭** | `316` | 运营(`12`) / 聚量队 / **禁用(`0`)** | 抖音(`11`)：`23`（抖音卡6-133\*\*\*\*0364） | 未取得页面值（无法登录） | *(若按现代码逻辑=2)* | *(若按现代码逻辑=2)* | **2** / 2 | 0 | 在 `Products/main` 与 `Operator/main` 整人漏计 **2** | `27, 33` | 账号 `is_open=0`，无法登录且在 `Products/main`、`Operator/main` 中被排除，2 条有效询盘归属“蒸发” |
| 禁用运营 | **抖音备用** | `315` | 运营(`12`) / 聚量队 / **禁用(`0`)** | 抖音(`11`)：`22`（抖音卡5-191\*\*\*\*2641） | 未取得页面值（无法登录） | 0 | 0 | 0 / 0 | 0 | 0 | 无 | 禁用账号，本地库无 `port_id=22` 询盘 |
| 截图对照 | **admin** | `1` | 超级管理员(`1`) / 无团队 / 启用 | `inquiry_id=NULL`, `port_id=""` | 未取得页面值（截图显示“我的数据”产品为空） | **88（全组织业务汇总）** | **0（必为空）** | 本人配置=0 / 全组织 `status=1`=102 | — | `oper_prod` 全空；`yw_data` 缺 14 条非 10/11 组询盘 | 非 10/11 组 14 条：`4,5,34,35,41,43,44,46,49,51,56,81,106,107` | **截图根因**：`group_id=1` 既非 `$is_yw` 又非 `$is_yy`，故 `yw_data` 无个人过滤看全组织（88条），而 `oper_prod` 直接返回 `[]` |

### 3.4 逐人产品统计对账表（固定全量样本：`2025-08-01 ~ 2026-12-31`）

> 关浩(319)、王腾(323)、晋明亮(321)、常卢鑫(313)、翟巧巧(314)、韩舒心(322)、杨康(406)、抖音备用(315) 在本地库全量区间内询盘产品均为 0 条，不展开空行；`admin(1)` 在 `perPanel` 的 `oper_prod` 恒返回 `[]`；刘彪(317) 为 C 端运营管理特例，按整 C 端渠道（`inquiry_id=12`）重算应为 4 条（现代码 `perPanel` 误返回 `[]`）。以下列出全部有数据的运营账号（含刘彪 C 端管理口径对照）：

| 运营人员 (`admin_id`) | 产品名称（原始产品 ID） | 产品状态 (`is_deleted`) | 页面显示数量 | 独立重算：`perPanel` `oper_prod` | 独立重算：`Products/main` 口径（本人端口） | 差额及原因 |
|---|---|---|---:|---:|---:|---|
| 丁振明 (`312`) | 全地形消防车111 (`ID:160`) | 正常 (`0`) | 未取得页面值 | 22 | 22 | 一致 |
| 丁振明 (`312`) | 养护器 (`ID:120` 12条 + `ID:106` 3条) | 正常 (`0`) | 未取得页面值 | **15**（两 ID 同名合并） | **15**（两 ID 同名合并） | 无数量差，但 `ID:106`(洛阳天振) 与 `ID:120`(河南华宏) 因按 `product_name` 分组被合并为一行 |
| 丁振明 (`312`) | 三维恢复后测试摊铺机 (`ID:107`) | **已删除 (`1`)** | 未取得页面值 | **9** | **0** | **差额 -9**（询盘 ID `4,8,11,13,14,15,16,17,18`）：`Products/main` 有 `WHERE p.is_deleted=0`，`perPanel` 无此条件 |
| 丁振明 (`312`) | 冲剪机 (`ID:122`) | 正常 (`0`) | 未取得页面值 | 2 | 2 | 一致 |
| 丁振明 (`312`) | 冲锋舟 (`ID:132`) | 正常 (`0`) | 未取得页面值 | 1 | 1 | 一致 |
| 丁振明 (`312`) | 冷弯机 (`ID:117`) | 正常 (`0`) | 未取得页面值 | 1 | 1 | 一致 |
| **丁振明小计** | — | — | 未取得页面值 | **50** | **41** | **两页相差 9 条**（均来自已删产品 `ID:107`） |
| 李鹏辉 (`311`) | 全地形消防车111 (`ID:160`) | 正常 (`0`) | 未取得页面值 | 7 | 7 | 一致 |
| 李鹏辉 (`311`) | 养护器 (`ID:120` 3条 + `ID:106` 1条) | 正常 (`0`) | 未取得页面值 | **4**（两 ID 同名合并） | **4**（两 ID 同名合并） | 同名不同厂家产品合并为一行 |
| 李鹏辉 (`311`) | 三维恢复后测试摊铺机 (`ID:107`) | **已删除 (`1`)** | 未取得页面值 | **1** | **0** | **差额 -1**（询盘 ID `12`）：`Products/main` 按 `p.is_deleted=0` 剔除 |
| **李鹏辉小计** | — | — | 未取得页面值 | **12** | **11** | **两页相差 1 条** |
| 张渊明 (`320`) | 全地形消防车111 (`ID:160`) | 正常 (`0`) | 未取得页面值 | 2 | 2 | 一致 |
| 张渊明 (`320`) | 养护器 (`ID:120`) | 正常 (`0`) | 未取得页面值 | 1 | 1 | 一致 |
| 张渊明 (`320`) | 光伏板清洗机22222 (`ID:29`) | **已删除 (`1`)** | 未取得页面值 | **1** | **0** | **差额 -1**（询盘 ID `5`）：`Products/main` 按 `p.is_deleted=0` 剔除 |
| **张渊明小计** | — | — | 未取得页面值 | **4** | **3** | **两页相差 1 条** |
| 刘彪 (`317`, C端管理特例) | 全地形消防车111 (`ID:160`) | 正常 (`0`) | 未取得页面值 | 现代码 **0**（订正应为 **2**） | 2（仅因本地C端端口全分配） | 现代码 `perPanel` 漏算 2 条（`39,100`） |
| 刘彪 (`317`, C端管理特例) | 养护器 (`ID:120`) | 正常 (`0`) | 未取得页面值 | 现代码 **0**（订正应为 **1**） | 1（仅因本地C端端口全分配） | 现代码 `perPanel` 漏算 1 条（`114`） |
| 刘彪 (`317`, C端管理特例) | 光伏板清洗机22222 (`ID:29`) | **已删除 (`1`)** | 未取得页面值 | 现代码 **0**（订正应为 **1**） | **0** | 现代码 `perPanel` 漏算 1 条（`5`）；`Products/main` 按 `p.is_deleted=0` 剔除 |
| **刘彪（整C端）小计** | — | — | 未取得页面值 | 现代码 **0**（订正应为 **4**） | **3** | 现代码 `perPanel` 漏算全部 4 条；`Products/main` 未按 `inquiry_id=12` 整渠道覆盖（生产库若存在未分配/空端口 C 端询盘也会漏算） |
| 胡旭 (`316`, **禁用**) | 全地形消防车111 (`ID:160`) | 正常 (`0`) | 未取得页面值 | *(无法登录)* | **0（被 `is_open=1` 排除）** | **全组织漏计 2 条**（询盘 ID `27, 33`） |

### 3.5 多固定时间窗口补充样本对账（年度 / 单月 / 单日）

| 样本窗口 | 全库区间 `status=1` 唯一询盘 | 丁振明 (`perPanel yw` / `oper_prod` / `Products/main`) | 李鹏辉 (`yw` / `oper_prod` / `Products/main`) | 张渊明 (`yw` / `oper_prod` / `Products/main`) | 刘彪 (`现yw` / `现oper_prod` / `订正整C端`) | `admin` (`yw` / `oper_prod`) | `Products/main` 询盘产品合计 | 核心差异说明 |
|---|---:|---|---|---|---|---|---:|---|
| **2026全年** (`2026-01-01 ~ 2026-12-31`) | **89** | 34 / 40 / 39 | 8 / 11 / 11 | 3 / 3 / 3 | **77** / 0 / **3** | **77** / 0 | **53** | 丁振明 `yw` 漏 6 (`34,41,46,51,56,107`)、删品漏 1 (`11`, 因 `to_kh_time=2026-08-20` 跨年回捞!)；李鹏辉 `yw` 漏 3 (`35,43,49`)；刘彪现 `yw` 多算非 C 端 **74 条**、现 `oper_prod` 漏 C 端 **3 条**(`39,100,114`)；全库 35 条未命中启用运营（含胡旭 2 条 `27,33`） |
| **单月样本 `2026-03`** (`2026-03-01 ~ 2026-03-31`) | **30** | 11 / 16 / 16 | 1 / 4 / 4 | 1 / 1 / 1 | **21** / 0 / **1** | **21** / 0 | **21** | 丁振明 `yw` 漏 5 (`34,41,46,51,56`)；李鹏辉 `yw` 漏 3 (`35,43,49`)；刘彪现 `yw` 多算非 C 端 **20 条**、现 `oper_prod` 漏 C 端 **1 条**(`39`)；9 条未命中启用运营（含胡旭 `id=33` 及微信搜索/闲鱼/返单/B2B/空渠道） |
| **单日样本 `2026-07-03`**（本地单日最多） | **12** | 3 / 3 / 3 | 2 / 2 / 2 | 1 / 1 / 1 | **12** / 0 / **1** | **12** / 0 | **6** | 6 条未分配运营端口（`92,94,97,98` 微信搜索、`96,103` 返单），`Products/main` 只计 6 条；刘彪现 `yw` 多算非 C 端 **11 条**、现 `oper_prod` 漏 C 端 **1 条**(`100`) |
| **单日样本 `2026-08-20`**（回捞+删品） | **4** | 3 / 3 / **2** | 0 / 0 / 0 | 0 / 0 / 0 | **4** / 0 / **0** | **4** / 0 | **2** | 当日 4 条 (`11,36,86,94`) 全为非 C 端历史询盘公海回捞（`to_kh_time`）；丁振明 `id=11` 为已删产品 `ID:107`，`perPanel` 计 3 而 `Products/main` 计 2；刘彪现 `yw` 多算非 C 端 **4 条** |
| **单日样本 `2025-12-11`**（C 端角色+删品漏算） | **1** | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 1 / 0 | **0** / 0 / **1** | **0** / 0 | **0** | 当日唯一有效询盘为 C 端 `id=5`（`port_id=70`，跟进人安晓娜 `group_id=14` 产品经理，产品 `ID:29` 已软删）：刘彪现 `yw` 因角色过滤漏算、`oper_prod` 因空端口漏算、`Products/main` 因 `p.is_deleted=0` 漏算 |
| **当前系统今天 `2026-12-22`** | **0** | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / **0** | 0 / 0 | **0** | 本地库当天无数据（最新 `at_time` 为 `2026-12-18`） |

---

## 四、团队、全组织统计及重复/遗漏/异常的具体证据

### 4.1 个人之和、团队之和与全组织唯一询盘数的关系（以全量 `2025-08-01 ~ 2026-12-31` 为例）

| 统计层级 / 页面 | 数值 | 与全库 `status=1` 唯一询盘（102 条）的关系及缺口拆解 |
|---|---:|---|
| 全库 `crm_leads` 总记录 | **112** | 其中 `status=1` 有效客户 **102 条**，`status=2` 公海 **10 条**（被所有统计排除） |
| `admin` / `刘彪` 登录 `perPanel` 的 `yw_data` 汇总 | **88** | 比 102 少 **14 条**（`4,5,34,35,41,43,44,46,49,51,56,81,106,107`），因为这 14 条的 `pr_user` 不是 `group_id IN (10,11)` 或 `is_open=0` |
| 启用运营个人 `oper_prod` 之和（丁50 + 李12 + 张4） | **66** | 等于 `Operator/main` 的 `yyData` 之和（66）和 `yyData_total` 团队之和（亮剑队 62 + 猛虎队 4 + 聚量队 0 = 66）；比全库 `status=1`（102）少 **36 条** |
| `Products/main` `getOperProdData` 询盘产品合计 | **55** | 比启用运营之和（66）再少 **11 条**（均因 `WHERE p.is_deleted=0` 剔除已删产品 `ID:107` 10条 + `ID:29` 1条） |

**未命中启用运营账号的 36 条 `status=1` 询盘明细（本地库实证）**：
- `抖音(11) - 微信搜索(78)`：**10 条**（ID `42,44,50,70,72,85,92,94,97,98`）——无任何运营绑定端口 `78`；
- `B2B(19) - B2B(76)`：**9 条**（ID `60,67,73,74,79,81,118,119,120`）——无任何运营绑定渠道 `19`；
- `返单(13) - 老客户返单(73) / 转介绍(79) / C端返单(71) / 竞价返单(72)`：**10 条**（ID `59,82,96,103,105,106,108,110,111,113`）——无任何运营绑定渠道 `13`；
- `抖音(11) - 抖音卡6(23)`：**2 条**（ID `27,33`）——归属已禁用运营 `胡旭(316, is_open=0)`；
- `闲鱼(16) - 闲鱼(75)`：**2 条**（ID `58,117`）——无任何运营绑定渠道 `16`；
- `空渠道空端口`：**2 条**（ID `61,63`）；
- `测试询盘来源(24) - 测试运营端口(87)`：**1 条**（ID `121`）。

> **重复计入风险实证（代码层已证实，生产库待验证）**：虽然当前本地库 13 名运营的 `port_id` 无交集，但 `Operator::getYyLeadsSubQuery()`（L1311–L1347）按每个运营 `admin_id` 构建 `LEFT JOIN` 条件，若生产库存在同一端口配给 2 名运营，同一询盘会在 `yyData`（个人汇总）与 `yyData_total`（团队汇总）中被**计入 2 次**，导致“个人之和 / 团队之和 > 全组织唯一询盘数”。

### 4.2 `LEFT JOIN`、`GROUP BY` 与 `COUNT(l.id)` 引发的问题

1. **大量零数据行**：`Operator::getLeadsSubQuery` 以 `admin a` 为左表 `LEFT JOIN` 子查询，导致在 `crmneimao` 中无论运营是否有询盘，`perPanel` 左侧两张表每次都会渲染全部 **42 名启用业务员**（`group_id IN (10,11)`）和 **10 个团队**的 0 值行；`Operator/main` 的 `yyData` 同样为 10 名启用运营全部输出 0 值行。
2. **`LEFT JOIN` 被 `WHERE` 条件静默降级为 `INNER JOIN`**：
   - `Products::getOperProdData`（L634–L638）写了 `LEFT JOIN crm_products p ON l.product_name = p.id` + `WHERE p.is_deleted = 0`，但 `SELECT` 和 `GROUP BY` 又写了 `IFNULL(p.product_name, l.product_name)`。一旦 `l.product_name` 是未入产品库的文本或指向不存在/已删除的产品 ID，`p.is_deleted` 为 `NULL` 或 `1`，整行被 `WHERE` 过滤，`IFNULL` 兜底彻底失效。
3. **跨组织与跨团队风险**：
   - `Products::getOperProdData`、`getOrderProdData` 均未限制 `admin.group_id = 12`（只要任意非运营角色被误配了 `inquiry_id`+`port_id`，就会扩大全组织统计范围），且在 `crm_leads` / `crm_client_order` 上无 `org` 过滤。
   - **空运营列表兜底退化为全库**：`Products.php` L641、L699、L916、L947、L1113、L1175 等处均使用 `if (!empty($yy_conditions)) { $query->whereRaw(...); }`——当某组织下没有配置完整 `(inquiry_id, port_id)` 且 `is_open=1` 的运营时，**不会返回空集，而是直接去掉运营条件、意外扩大为全库无过滤统计**！

### 4.3 产品归类缺陷：同名产品、隐式类型转换与厂家统计翻倍

1. **同组织同名产品导致“销售产品厂家汇总”真实翻倍（已由本地库实证）**：
   - `crm_products` 中在 `org=',豫工,'` 且 `is_deleted=0` 下存在 **20 组同名产品**（如 `排涝机器人` 4 条、`永磁泵车`/`浮筒泵`/`浮艇泵`/`清淤机器人` 各 3 条、`养护器` 2 条 `ID:106` 与 `ID:120`）。
   - `Products::productCategoryCount`（L936、L958）用 **`o.product_name = p.product_name` 按名称文本 JOIN** `crm_products`，结果在 **2026 全年** 样本中：
     - `Products::getOrderProdData`（销售产品汇总）合计 = **11**；
     - `Products::order_prod_category`（销售产品厂家汇总）合计 = **12（比总销量还多 1！）**——直接证据：**订单 `ID = 202`**（`2026-04-26`，`养护器`，`竞价/竞价卡1`）因匹配到 `crm_products` 两条同名记录（`ID:106` 洛阳天振、`ID:120` 河南华宏），被**重复计入 2 次**！
     - 在全量样本中，`getOrderProdData` 合计 13、`order_prod_category` 合计 13 仅是“巧合抵消”：**订单 `ID = 33`**（`三维激光摊铺机`，无有效 `crm_products` 匹配，`-1`）与 **订单 `ID = 202`**（`养护器` 翻倍，`+1`）相互抵消。
2. **MySQL `varchar = int` 隐式类型转换隐患（代码层已证实）**：
   - `crm_leads.product_name` 为 `varchar(100)`，`crm_products.id` 为 `int(11)`。两页均使用 `ON l.product_name = p.id`。当前本地库 112 条 `crm_leads.product_name` 均为纯数字 ID（暂无脏文本），但若生产库存在历史文本如 `'50型压路机'` 或数字前缀产品名，MySQL 会将其隐式截断转为整数 `50` 并错误关联到 `crm_products.id = 50`！

### 4.4 “销售数量”口径失真与订单头/明细并存漏算（已由本地库实证）

1. **实际统计的既不是统一订单数，也不是产品件数**：
   - `Products::getOrderProdData`（L748–L780）中，`query1`（`o.product_name` 非空）执行 `COUNT(o.id)` = **订单头数**；`query2`（`o.product_name` 为空时 JOIN `crm_order_item`）执行 `COUNT(o.id)` = **订单明细行数**；两段**均未对 `crm_order_item.qty` 求和**，与 `Operator::buildOrderProductSummaryProductSalesQuery` 的 `SUM(oi.qty)` 口径不一致。
2. **订单头与明细并存时 `query2` 完全失效（本地库 182/182 笔实证）**：
   - 本地库全部 **182 笔**拥有 `crm_order_item` 明细的订单，其订单头 `crm_client_order.product_name` **全部非空**（`only_items = 0`）！多产品订单头存为 `"主产品名 等"`，导致 `query2` 永远命中 0 条，其余明细产品全部漏算且按字面量 `"xxx 等"` 归类（无法关联厂家）：
     - 订单 `ID = 117`（`2026-02-02`，B2B）：订单头 `划线机 等`，实际明细 5 行（`划线机/冷弯机/冲锋舟/养护器/全地形消防车111` 各 1 件），漏算 4 个产品；
     - 订单 `ID = 143`（`2026-03-23`，闲鱼）：订单头 `全地形消防车111 等`，实际明细 2 行（`全地形消防车111` + `冲剪机`），漏算 `冲剪机`；
     - 订单 `ID = 242`（`2026-08-06`，返单）：订单头 `全地形消防车111 等`，实际明细 2 行（`全地形消防车111` + `划线机`），漏算 `划线机`。
3. **未过滤订单审核状态 `check_status`（本地库实证）**：
   - 在 `Products::getOrderProdData` 命中的全部 13 笔运营渠道订单中，包含 **3 笔未通过审核的订单**：`ID = 182`（`check_status = 1` 待审核）、`ID = 227`（`2026-12-01`，`check_status = 3` 已驳回）、`ID = 247`（`2026-10-03`，`check_status = 3` 已驳回），全部被算作有效销售。
4. **绝大多数非运营端口订单未计入**：本地库 199 笔订单中 186 笔（闲鱼 58、B2B 47、返单 67、空来源 17、测试 1 等）因来源/端口未挂在启用运营名下，在 `Products/main` 中均不显示。

### 4.5 日期筛选“今天 / 本周 / 本月 / 自定义”一致性核查

| 核查点 | 代码位置 | 实际行为与问题 |
|---|---|---|
| 询盘 vs 订单时间字段 | `Common::getClientimeWhere` vs `buildTimeWhere` | 询盘用 `(at_time BETWEEN ... OR to_kh_time BETWEEN ...)`，订单用 `order_time BETWEEN ...`；但 `Operator::getProdAll()`（L1368）询盘仅用 `at_time` 未用 `to_kh_time`，口径不统一 |
| `at_time OR to_kh_time` 跨月重复 | `Common.php:475-482` | 本地库 7 条 `status=1` 询盘（ID `11,32,36,74,76,86,94`）跨月回捞，同时计入录入月和回捞月（例如 `id=11` `at_time=2025-12-18`、`to_kh_time=2026-08-20`，跨年重复计入） |
| 单日自定义边界 `+1 day` 缺陷 | `Common.php:459` | 当传入不含 `' - '` 的单个自定义日期时，结束时间写成了 `date('Y-m-d 23:59:59', strtotime($lower . '+1 day'))`，实际查了 **2 天**（不过前端 `laydate` 开启 `range: true` 正常传 `YYYY-MM-DD - YYYY-MM-DD`，走 L453–L456） |
| `timebucket` 与 `at_time` 优先级差异 | `Operator.php:1103-1122` vs `Products.php:592` | `perPanel` 若同时传两参数会**同时 AND 叠加**；`Products/main` 则 `timebucket` 非空时忽略 `at_time` |
| `week` 本周边界 | `Common.php:429` | PHP 7.4 实测 `strtotime('monday this week')` ~ `strtotime('sunday this week')` 在周一至周日（含周日 `2026-12-20`/`2026-12-27`）均正确落在本周一 `00:00:00` 至本周日 `23:59:59` |

---

## 五、现有 `admin` 截图专项解释：“我的数据”为空 vs “产品分析”合计 24

### 5.1 已由代码 100% 证实的原因（为何同一账号两页必然一空一有）

1. **为什么 `admin` 登录“运营管理 → 我的数据（`Operator/perPanel`）”时，“询盘产品汇总”必然显示“暂无数据”（为空）**：
   - `Operator.php:1064–1065` 仅判断：
     - `$is_yw = in_array($current_admin_info['group_id'] ?? 0, [10, 11]);`
     - `$is_yy = ($current_admin_info['group_id'] ?? 0) == 12;`
   - `admin` 账号的 `admin_id = 1`、`group_id = 1`、`inquiry_id = NULL`、`port_id = ''`，导致 `$is_yw === false` 且 `$is_yy === false`。
   - 在 `Operator.php:1138–1177` 计算 `$oper_prod` 时，代码只有 `if ($is_yw) { ... } elseif ($is_yy && !empty(inquiry_id) && !empty(port_id)) { ... }` 两个分支，**没有任何面向 `admin` / 超级管理员的 `else` 分支**，因此 `$oper_prod` 恒为空数组 `[]`，模板 `per_content.html:84` 必然渲染“暂无数据”。
   - 与此同时，同一方法 L1073–L1100 组装 `$l_where_sub` 时也跳过这两个分支，却直接带着无个人过滤的 `$l_where_sub` 去查询左侧“业务询盘汇总”，造成 `admin` 在“我的数据”页面左侧能看到全组织业务员数据、右侧“询盘产品汇总”却永远为空的割裂现象。
2. **为什么同一 `admin` 账号登录“运营管理 → 产品分析（`Products/main`）”时，今天询盘产品合计会显示非零数值（截图中为 24）**：
   - `Products::getOperProdData()`（`Products.php:612–674`）完全不看当前登录者是否是运营，也不要求当前登录者自己配置 `inquiry_id`/`port_id`。
   - 它仅取当前登录者的 `org`（`admin` 的 `org = ',豫工,'`），查询该组织下**所有 `is_open = 1` 且配置了 `inquiry_id` 和 `port_id` 的账号**，将其渠道端口条件用 `OR` 拼接，统计**整个组织所有启用运营端口当天符合 `status=1` 且 `p.is_deleted=0` 且 `(at_time 在今天 OR to_kh_time 在今天)` 的询盘产品总数**。

### 5.2 截图中“24 条”的真实性核验结果（未能核验原因与生产库核验 SQL）

- **本地库核验结论**：**无法在当前本地数据库 `crmneimao` 中复现截图的 24 条**。
  - 当前本地系统日期 `2026-12-22` 的 `Products::getOperProdData` 合计为 **0 条**；
  - 本地库 `crm_leads` 全部 112 条历史数据中，任意单日最高值仅为 **7 条**（`2026-01-23`），甚至最高单月（`2026-03`）也仅 **21 条**；
  - 因此可以确认：**现有截图并非采自当前本地测试库 `crmneimao` 的当天数据，而是采自线上生产库（或另一份日期/环境的数据）**，这 24 条明细的真实性必须到截图对应的真实数据库中按固定日期逐条核对。
- **在真实（生产）数据库核验该 24 条的只读 SQL**（将 `@target_date` 替换为截图当日，如 `'2026-xx-xx'`）：

```sql
-- 1) 核验截图当日的产品分析 getOperProdData 精确明细（仅 SELECT）
SET @target_date = '2026-12-22'; -- 替换为截图真实日期
SET @s = CONCAT(@target_date, ' 00:00:00');
SET @e = CONCAT(@target_date, ' 23:59:59');

SELECT
    l.id, l.status, l.at_time, l.to_kh_time,
    l.inquiry_id, i.inquiry_name, l.port_id, ip.port_name,
    l.pr_user, a_pr.group_id AS pr_group_id, a_pr.is_open AS pr_is_open,
    l.product_name AS raw_product_name, p.id AS joined_p_id, p.product_name AS p_name, p.is_deleted AS p_is_deleted,
    GROUP_CONCAT(DISTINCT CONCAT(op.admin_id, ':', op.username, '(g=', op.group_id, ')') ORDER BY op.admin_id) AS matched_enabled_ops
FROM crm_leads l
LEFT JOIN crm_products p ON l.product_name = p.id
LEFT JOIN crm_inquiry i ON l.inquiry_id = i.id
LEFT JOIN crm_inquiry_port ip ON l.port_id = ip.id
LEFT JOIN admin a_pr ON l.pr_user = a_pr.username
LEFT JOIN admin op
  ON op.is_open = 1
 AND (op.org IN ('豫工') OR op.org LIKE '%,豫工,%')
 AND op.inquiry_id IS NOT NULL AND op.inquiry_id <> ''
 AND op.port_id IS NOT NULL AND op.port_id <> ''
 AND l.inquiry_id = op.inquiry_id
 AND EXISTS (
     SELECT 1 FROM crm_inquiry_port xp
     WHERE FIND_IN_SET(xp.id, op.port_id) > 0 AND FIND_IN_SET(xp.id, l.port_id) > 0
 )
WHERE ((l.at_time BETWEEN @s AND @e) OR (l.to_kh_time BETWEEN @s AND @e))
GROUP BY l.id
ORDER BY l.id;

-- 2) 对比截图当日各口径总数（唯一总询盘 vs status=1 vs 命中启用运营 vs 排除已删产品 vs 含公海回捞）
SELECT
    COUNT(DISTINCT l.id) AS total_all_status,
    COUNT(DISTINCT CASE WHEN l.status = 1 THEN l.id END) AS total_st1,
    COUNT(DISTINCT CASE WHEN l.status = 1 AND l.at_time BETWEEN @s AND @e THEN l.id END) AS st1_by_at_time_only,
    COUNT(DISTINCT CASE WHEN l.status = 1 AND (l.at_time NOT BETWEEN @s AND @e OR l.at_time IS NULL) AND l.to_kh_time BETWEEN @s AND @e THEN l.id END) AS st1_picked_from_gh_only,
    COUNT(DISTINCT CASE WHEN l.status = 1 AND p.is_deleted = 1 THEN l.id END) AS st1_deleted_product
FROM crm_leads l
LEFT JOIN crm_products p ON l.product_name = p.id
WHERE (l.at_time BETWEEN @s AND @e) OR (l.to_kh_time BETWEEN @s AND @e);
```

---

## 六、已证实的问题与待验证问题分开列出

### 6.1 已证实的问题（代码证据 + 本地 `crmneimao` 实证）

| 编号 | 级别 | 问题描述 | 证据来源 |
|---|---|---|---|
| **P0-1** | 严重 | **`Operator/perPanel` 对 `admin`、C 端管理特例（`刘彪 317`）及其他 `port_id` 为空的运营账号存在逻辑撕裂**：`yw_data` 失去过滤条件泄露全组织数据（88 条，其中对刘彪多算 85 条非 C 端），`oper_prod` 却直接返回空 `[]`（对刘彪漏算 4 条 C 端）；同时 `perSearch` 与 `OperatorInquiryExportService` 对任意空 `port_id` 账号自动放开整渠道，未限定仅刘彪特例 | `Operator.php:158-184, 1064-1100, 1138-1177`、`OperatorInquiryExportService.php:309-333`；本地库 `admin(1)`、`刘彪(317)` 重算实证 |
| **P0-2** | 严重 | **`Operator/perPanel`（及 `Operator/main`）左侧业务汇总与团队汇总硬编码 `group_id IN (10,11) AND is_open=1`**，导致分配给产品经理(`14`)、产经加检委(`18`)、主管加产经(`19`)、副主管加产经(`22`)及离职/禁用跟进人的询盘全部漏计，与右侧 `oper_prod` 同页不一致 | `Operator.php:1125-1135`；本地库丁振明漏 7 条(`4,34,41,46,51,56,107`)、李鹏辉漏 3 条(`35,43,49`)、张渊明漏 1 条(`5`) |
| **P0-3** | 严重 | **`Products/main` 当组织下无可用运营配置时，去掉 `whereRaw` 意外扩大为全库统计** | `Products.php:641-666, 699-744, 916-919, 947-949, 1113-1116` |
| **P1-1** | 高 | **`Products::getOperProdData` 用 `WHERE p.is_deleted = 0` 破坏 `LEFT JOIN`**，导致已软删产品及历史文本产品的询盘全部被静默剔除，与 `Operator/perPanel` 产品总数冲突 | `Products.php:634-638`；本地库丁振明少 9 条(`4,8,11,13..18`)、李鹏辉少 1 条(`12`)、张渊明少 1 条(`5`) |
| **P1-2** | 高 | **`Products::productCategoryCount` 按 `product_name` 文本 JOIN `crm_products`，同组织同名产品导致销售厂家汇总翻倍多算** | `Products.php:936, 958`；本地库 20 组同名产品，2026 全年 `order_prod=11` 但 `order_prod_category=12`（订单 `ID=202` 养护器被计 2 次） |
| **P1-3** | 高 | **`Products::getOrderProdData` 在订单头与 `crm_order_item` 并存时完全跳过明细表，且 `COUNT(o.id)` 混淆订单数与明细行数、未按 `qty` 求和、未过滤 `check_status=2`** | `Products.php:748-780`；本地库 182 笔带明细订单头全非空，订单 `117/143/242` 漏算多行明细；订单 `182/227/247` 未审/驳回被计入 |
| **P1-4** | 高 | **运营渠道匹配全靠当前 `admin` 表 `is_open=1` 回溯，未记录历史归属**：禁用账号（如 `胡旭 316` 的 `id=27,33`）与未绑定运营的渠道端口（微信搜索/B2B/返单/闲鱼等共 34 条）在 `Products/main` 与 `Operator/main` 中彻底消失 | `Products.php:621-629`、`Operator.php:1299-1308`；本地库 102 条 `status=1` 询盘仅命中 66 条，缺失 36 条 |
| **P1-5** | 中 | **`Products/main` 查运营账号未限定 `group_id = 12`、`getOperProdData` 未过滤 `p.org`、且 `auth_rule.href='/admin/products/main'` 导致 `Common::initialize` 权限规则未命中** | `Products.php:621-629, 632-638`、`Common.php:55`、`auth_rule.id=324` |
| **P2-1** | 中 | **`at_time OR to_kh_time` 口径导致公海回捞询盘跨日/跨月/跨年重复计入**；`Operator::getProdAll()` 又只查 `at_time`；`Common::buildTimeWhere` 单自定义日期多加 `+1 day` | `Common.php:459, 475-482`、`Operator.php:1368`；本地库 7 条跨月回捞(`11,32,36,74,76,86,94`) |
| **P2-2** | 中 | **`crm_leads.product_name`(varchar) = `crm_products.id`(int) 隐式类型转换风险**，以及 `perPanel` 对 `timebucket` + `at_time` 叠加 AND 与 `Products/main` 优先级不一致 | `Operator.php:1103-1122, 1143, 1166`、`Products.php:592, 634` |
| **P2-3** | 低 | **`Operator/perPanel` 与 `Operator/main` `LEFT JOIN` 输出大量 0 值行**（42 名业务员）；`Products/main_content.html` 注释掉 3 个地区表格但后端 `productCountryCount` 仍全量查询 | `Operator.php:1126, 1236`、`Products.php:603`、`products/main_content.html:195-378` |

### 6.2 待验证问题（须在真实生产库与业务方确认）

1. **截图当日 24 条明细的真实性**：需使用第五节只读 SQL 在生产库按截图真实日期核验：这 24 条是否包含公海回捞（`to_kh_time`）、是否遗漏已软删产品或未绑定运营的端口（微信搜索/B2B/返单/闲鱼/已离职运营）、是否存在非 `group_id=12` 账号被配置了 `inquiry_id+port_id`。
2. **生产库是否存在多运营共享同一 `(inquiry_id, port_id)`**：本地库重叠为 0，生产库需执行以下只读 SQL 确认：
   ```sql
   -- 检查生产库是否存在多个启用账号共享同一 (inquiry_id, port_id)
   SELECT a.admin_id, a.username, a.group_id, a.team_name, a.is_open, a.inquiry_id, a.port_id
   FROM admin a
   WHERE (a.inquiry_id IS NOT NULL AND TRIM(CAST(a.inquiry_id AS CHAR)) <> '')
      OR (a.port_id IS NOT NULL AND TRIM(a.port_id) <> '')
   ORDER BY a.inquiry_id, a.admin_id;
   ```
3. **生产库 `crm_leads.port_id` 是否存在多值（逗号分隔）及 `product_name` 是否存在历史文本/数字前缀**：本地库均为 0 条，需在生产库以 `SELECT COUNT(*) FROM crm_leads WHERE port_id LIKE '%,%'` 与 `SELECT COUNT(*) FROM crm_leads WHERE product_name <> '' AND product_name NOT REGEXP '^[0-9]+$'` 核验。
4. **需业务拍板确认的 6 项核心统计口径**：
   - **口径 A（`admin` 看“我的数据”）**：`admin`（或未配置端口的管理者）进入“我的数据”时，询盘产品汇总应展示“全组织全部有效询盘产品”，还是展示“启用运营端口汇总”，或明确提示“仅运营/业务账号展示个人数据”？
   - **口径 B（非 10/11 组跟进人）**：业务询盘汇总与团队汇总是否应纳入产品经理(`14`)、产经加检委(`18`)、主管加产经(`19`)、副主管(`21/22`)以及已禁用历史跟进人名下的询盘，保证与询盘产品汇总总数一致？
   - **口径 C（已软删产品与历史停用/离职运营端口）**：产品分析历史统计是否应保留已软删产品（如标记“（已删除）”）以及已离职运营/未分配端口（微信搜索、B2B、闲鱼、返单）的询盘？
   - **口径 D（渠道端口变更后的历史归属）**：运营交接端口后，历史询盘是继续按“当前端口归属”回溯，还是应在 `crm_leads` 落库 `oper_user`/`oper_admin_id` 快照按当时归属统计？
   - **口径 E（公海回捞 `to_kh_time` 口径）**：当月/当日询盘统计是否继续保留 `at_time OR to_kh_time`（允许跨月重复计数），还是改为仅按 `at_time`（或拆分为“新增询盘”与“公海回捞”）？
   - **口径 F（“销售数量”定义）**：产品分析中的“销售数量”应统一为**审核通过（`check_status=2`）订单的 `crm_order_item.qty` 产品件数合计**（与控制面板订单产品汇总对齐），还是按订单数统计？

---

## 七、按优先级排序的最小修改建议及改后各账号验收方案

> 本阶段仅提供方案建议，不实施任何代码/数据库改动。

### 7.1 最小修改建议（按优先级排序）

1. **P0（立即修复，阻塞级口径正确性）**
   - **修复 `Operator::getPerPanelData()` 角色与空配置兜底逻辑（含刘彪 C 端管理特例）**：
     - **刘彪（`admin_id=317`，`group_id=12`，`inquiry_id=12`[C端]）作为明确管理特例**：业务员汇总、团队汇总、询盘产品汇总三个模块统一以 `inquiry_id = 12`（整个 C 端渠道，不加 `port_id` 端口交集过滤，包含已分配端口、未分配给具体运营人员的 C 端端口及未配置端口的 C 端询盘）为共同范围，不得因 `port_id` 为空而取消 `inquiry_id` 筛选；
     - **其他 `port_id` 为空的运营账号（`group_id=12` 且非刘彪特例）**：不得自动获得整渠道查看范围，`perPanel`（`yw_data` 与 `oper_prod`）、`perSearch` 及 `OperatorInquiryExportService` 统一返回空集（`1=0`），杜绝越权扩散；已配置 `port_id` 的运营人员严格保持现有按 `(inquiry_id, port_id)` 统计行为；
     - 超级管理员（`admin` / `group_id=1`）进入 `perPanel` 时，按业务确认的口径 A 使 `yw_data` 与 `oper_prod` 保持**同一范围**（例如均按本组织全部 `status=1` 询盘统计），消除“左有右空”；
     - 将 `ywData` / `ywData_total` 的跟进人范围与实际承担跟进的业务/产经角色对齐（或以 `crm_leads` 为驱动左连 `admin`，保留历史离职/其他角色跟进人的计数，不再硬编码丢弃 `group_id NOT IN (10,11)`），确保同页 `SUM(yw_data)` 严格等于 `SUM(oper_prod)`（排除空产品名后）。
   - **修复 `Products/main` 空运营配置退化为全库的安全隐患**：当本组织 `$yy_admins` 或 `$yy_conditions` 为空时，直接返回空数组 `[]`，禁止跳过 `whereRaw` 查全库。
2. **P1（高优先级，两页口径统一与数据准确性）**
   - **统一询盘产品软删与 JOIN 逻辑**：将 `Products::getOperProdData` 中 `WHERE p.is_deleted = 0` 移出或按业务确认的口径 C 统一到两页（若保留历史已删产品则两页均不过滤 `p.is_deleted`，若剔除则两页一致并将条件规范处理，同时避免 `LEFT JOIN` 被 `WHERE` 静默转成 `INNER JOIN`）；JOIN 条件改为精确数字匹配（如 `CAST(p.id AS CHAR) = l.product_name` 或在 `ON` 增加 `l.product_name REGEXP '^[0-9]+$'`），彻底消除隐式转换风险。
   - **统一运营账号筛选口径**：`Products::getOperProdData`、`getOrderProdData`、`productCategoryCount`、`productCountryCount` 查运营账号时补充 `group_id = 12`（或下沉公共 Service 方法复用，避免 4 处复制粘贴），并为 `crm_leads` / `crm_client_order` 补齐一致的组织隔离条件。
   - **修复 `Products::getOrderProdData` 与 `productCategoryCount` 销售统计**：
     - 统一过滤 `o.check_status = 2`（与订单列表/业绩口径一致）；
     - 有 `crm_order_item` 明细的订单一律以 `crm_order_item` 为准（而非仅当 `o.product_name` 为空时才查明细），按业务确认的口径 F 汇总 `SUM(oi.qty)` 或明确标注“订单数/明细行数”；
     - `order_prod_category` 优先通过 `oi.product_id -> crm_products.id -> category_id` 或 `oi.supplier_id / oi.supplier_name` 关联厂家，**彻底移除按 `product_name` 文本 JOIN `crm_products` 导致的 2x~4x 笛卡尔积翻倍**。
3. **P2（中低优先级，边界与性能治理）**
   - 统一 `Operator/perPanel`、`Products/main`、`Operator/getProdAll` 的时间参数优先级（`timebucket` vs `at_time`）与边界解析，修复 `Common::buildTimeWhere` 单自定义日期多加 `+1 day` 的 bug。
   - 规范 `auth_rule.id=324` 的 `href` 格式（与 `Common::initialize` 校验规则对齐）；清理 `Products::productCountryCount` 中已被模板注释但仍执行的 3 组冗余查询；按需过滤 `perPanel` 的 0 值业务员行提升可读性。
   - **长期口径演进（视口径 D 拍板）**：若业务需要端口变更后历史归属不变，建议在 `crm_leads` 录入/变更时固化 `oper_admin_id` 快照字段，历史报表按快照归属。

### 7.2 修改后各账号验收方案

修改完成后，需使用以下账号在**同一固定时间范围**（至少覆盖“今天”、“本月”、以及包含跨月回捞/已删产品/非 10-11 组跟进人的固定历史区间）进行真登录态验收：

| 验收账号 | 角色/特征 | 必验页面与核心断言 |
|---|---|---|
| `admin` (`admin_id=1`) | 超级管理员，无渠道端口 | 1) 打开“我的数据”：`yw_data` 业务员合计 = 团队合计 = `oper_prod` 合计（不再出现左有右空）；<br>2) 打开“产品分析”：询盘产品合计与约定组织口径一致；销售产品厂家合计 **等于** 销售产品合计（无同名产品翻倍），且不含 `check_status != 2` 的未审/驳回订单 |
| `丁振明` (`312`) | 亮剑队，竞价多端口，含非 10/11 组跟进人 & 已删产品 | 1) 打开“我的数据”：业务员汇总合计 = 团队汇总合计 = 询盘产品汇总合计（不再少计安晓娜/何文可/李营/闫雪/拜云梦/樊培培等 7 条）；<br>2) 同时间段其询盘产品明细与“产品分析”中对应端口拆解一致 |
| `李鹏辉` (`311`) | 亮剑队，竞价多端口，含产品经理跟进人 & 已删产品 | 业务员汇总合计 = 团队汇总合计 = 询盘产品汇总合计（原 9 vs 12 缺口消除）；与丁振明之和等于亮剑队唯一询盘数 |
| `张渊明` (`320`) | 猛虎队，C 端 11 端口，含已删产品 & 产品经理跟进人 | 业务员汇总合计 = 团队汇总合计 = 询盘产品汇总合计（原 3 vs 4 缺口消除） |
| `刘彪` (`317`) | 猛虎队，C 端运营管理人员（管理特例，`inquiry_id=12`，`port_id` 为空） | 1) 打开“我的数据”：业务员汇总、团队汇总、询盘产品汇总三个模块均严格以 `inquiry_id=12`（C 端）为共同范围，不再出现“左侧全组织（88条）、右侧为空”；<br>2) C 端下已分配运营端口、未分配运营端口及未配置端口的有效询盘均按约定计入，非 C 端询盘不进入统计；<br>3) 打开“我的询盘”列表及导出，与“我的数据”的 C 端范围一致（差异仅限列表是否含 `status=2` 公海及筛选条件） |
| 其他 `port_id` 为空的运营账号（反例测试账号） | `group_id=12`，`inquiry_id` 非空但 `port_id=''` 且非 `admin_id=317` | 打开“我的数据”、“我的询盘”列表及导出：业务员汇总、团队汇总、询盘产品汇总与询盘列表**全部返回 0 / 空集**，不得自动获得整渠道查看范围 |
| `关浩` (`319`)、`王腾` (`323`)、`晋明亮` (`321`)、`常卢鑫` (`313`)、`翟巧巧` (`314`) | 重点运营（含多端口/单端口） | 各自打开“我的数据”仅统计本人配置 `(inquiry_id, port_id)` 的询盘；若生产库存在端口共享场景，核验团队/全组织汇总不重复计数；在各自名下多产品订单验收“产品分析”明细拆分与 `qty` 计数准确 |
| `胡旭` (`316`) / 禁用账号场景 | `is_open=0` 历史运营 | 验证不可登录；并按业务确认的口径 C 验证其历史询盘（如 `ID=27, 33`）在“产品分析”及全组织汇总中是否按约定保留或剔除 |

---

## 附录：本次审计核心可复核只读 SQL 清单

以下全部为纯 `SELECT` 只读语句，可直接在本地 `crmneimao` 或生产库复核：

```sql
-- A1. 普查目标人员及全部运营/配置了渠道端口的账号
SELECT a.admin_id, a.username, a.group_id, g.title AS group_title, a.org, a.is_open,
       a.inquiry_id, a.port_id, a.team_name, a.channel
FROM admin a
LEFT JOIN auth_group g ON a.group_id = g.group_id
WHERE a.username IN ('丁振明','李鹏辉','关浩','王腾','靳明亮','晋明亮','常卢鑫','翟巧巧','admin')
   OR a.admin_id = 1
   OR a.group_id = 12
   OR (a.inquiry_id IS NOT NULL AND TRIM(CAST(a.inquiry_id AS CHAR)) <> '' AND CAST(a.inquiry_id AS CHAR) <> '0')
   OR (a.port_id IS NOT NULL AND TRIM(a.port_id) <> '' AND a.port_id <> '0')
ORDER BY a.admin_id;

-- A2. 核对被 Operator/perPanel yw_data 漏计的非 (group_id IN (10,11) AND is_open=1) 跟进人询盘
SELECT l.id, l.inquiry_id, l.port_id, l.at_time, l.to_kh_time,
       l.pr_user, a.group_id, g.title AS group_title, a.is_open, a.team_name,
       l.product_name AS raw_prod_id, p.product_name, p.is_deleted
FROM crm_leads l
LEFT JOIN admin a ON l.pr_user = a.username
LEFT JOIN auth_group g ON a.group_id = g.group_id
LEFT JOIN crm_products p ON l.product_name = p.id
WHERE l.status = 1
  AND (a.admin_id IS NULL OR a.is_open <> 1 OR a.group_id NOT IN (10, 11))
ORDER BY l.id;

-- A3. 核对被 Products/main WHERE p.is_deleted=0 剔除的已软删产品历史询盘
SELECT l.id, l.status, l.inquiry_id, l.port_id, l.at_time, l.to_kh_time,
       l.product_name AS raw_prod_id, p.product_name, p.is_deleted
FROM crm_leads l
LEFT JOIN crm_products p ON l.product_name = p.id
WHERE l.status = 1
  AND (p.id IS NULL OR p.is_deleted = 1)
ORDER BY l.id;

-- A4. 核对同组织同名产品（导致 Products::productCategoryCount 销售厂家汇总翻倍）
SELECT org, product_name, COUNT(*) AS cnt,
       GROUP_CONCAT(id ORDER BY id) AS product_ids,
       GROUP_CONCAT(category_id ORDER BY id) AS category_ids
FROM crm_products
WHERE is_deleted = 0
GROUP BY org, product_name
HAVING COUNT(*) > 1
ORDER BY cnt DESC, product_name;

-- A5. 核对订单头与 crm_order_item 并存导致多产品漏算的订单
SELECT o.id, o.order_time, o.source, o.check_status, o.product_name AS head_product_name,
       COUNT(oi.id) AS item_rows, SUM(oi.qty) AS sum_qty,
       GROUP_CONCAT(CONCAT(oi.product_name, '(x', oi.qty, ')') SEPARATOR '; ') AS item_detail
FROM crm_client_order o
INNER JOIN crm_order_item oi ON o.id = oi.order_id
WHERE o.product_name IS NOT NULL AND TRIM(o.product_name) <> ''
GROUP BY o.id
HAVING COUNT(oi.id) > 1 OR SUM(oi.qty) > 1
ORDER BY o.id DESC;

-- A6. 核对 at_time 与 to_kh_time 跨月导致按月统计重复计入的 status=1 询盘
SELECT id, inquiry_id, port_id, at_time, to_kh_time, pr_user, product_name
FROM crm_leads
WHERE status = 1
  AND to_kh_time IS NOT NULL
  AND DATE_FORMAT(at_time, '%Y-%m') <> DATE_FORMAT(to_kh_time, '%Y-%m')
ORDER BY id;
