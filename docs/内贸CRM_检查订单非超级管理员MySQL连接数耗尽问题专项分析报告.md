# 内贸CRM——检查订单非超级管理员 MySQL 连接数耗尽问题专项分析报告（第一阶段：只读分析）

> 分析日期：2026-12-14  
> 分析性质：**只读**（未修改任何业务代码、数据库记录/结构、服务器配置；未部署、未提交）  
> 证据标记：`PASS`=实测通过；`FAIL`=实测发现问题；`STATIC`=静态源码分析；`NOT TESTED`=未实测

---

## 1. 本次故障背景

2026-12-14 上午，正式服务器内贸 CRM「客户管理 → 检查订单」出现：

| 员工 | admin_id | 检查客户 | 检查订单 |
|---|---|---|---|
| admin | 1 | 正常 | 正常 |
| 李营 | 395 | 正常 | 报错 |
| 乔亚锋 | 407 | 正常 | 报错 |

浏览器提示「数据接口请求异常：error」，接口响应含：

```text
[1040] PDOException in Connection.php line 528
SQLSTATE[HY000] [1040] Too many connections
```

对应框架位置：`thinkphp/library/think/db/Connection.php` 第 528 行 `new PDO(...)`。

正式服务器 MySQL：`max_connections=500`，历史 `Max_used_connections=501`，`Connection_errors_max_connections=67`；排查当时 `Threads_connected` 已回落。内贸与外贸共用同一 MySQL 实例。

---

## 2. 实际工作区路径及项目版本

| 项 | 值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 分支 | `master`（跟踪 `github3/master`） |
| HEAD | `6af07f8eaefb366d53f41ed5c4c852f722914ae8`（菜单节点 ID 动态获取） |
| 框架 | ThinkPHP 5.1（`topthink/framework: 5.1.*`） |
| 本地库名 | `crmneimao`（内贸库；报告不输出账号密码） |
| 项目判定 | **确认为内贸版 CRM**（库名、报告命名、权限名单与内贸业务一致） |

---

## 3. 浏览器实际报错信息

- 失败请求名：`checkorder.html`（Layui table POST）
- 后端入口：`Client::checkOrder()` 在 `isPost()` 时转发 `Client::checkOrderSearch()` → `CheckOrderService::search()`  
  证据：`application/admin/controller/Client.php` 993–1039 行；视图 `check_order.html` 约 1723–1726 行 `url: '{:url("checkOrder")}'` + `method: 'post'`。

---

## 4. 正式服务器 MySQL 状态及初步判断

用户提供的只读采样（约 09:45 / 09:51）：

- 曾达到连接上限（`Max_used_connections=501`，拒绝计数 67）。
- 采样时连接已回落，未见数百 Sleep 堆积。
- 内贸+外贸共用实例；**不能把 Connections 累计增量直接归因于检查订单**。

初步判断（待代码与实测交叉）：

1. 故障窗口内确有连接耗尽；
2. 需区分「单请求创建大量 PDO」与「慢请求拉长占用 + 并发叠加」；
3. 必须解释为何 **admin 正常、跨团队白名单员工失败**。

---

## 5. 2026-12-11 前后 Git 历史四版本

| 版本 | 含义 | 实际 commit |
|---|---|---|
| **A** | 撤销 3 人特殊权限之前 | `729f518819c6bc7d42dc94d871430ec401a83ea3` |
| **B** | 撤销 3 人后（`96eec74`） | `96eec74b8ed6f3f8e81695f132972b572b29bed5` |
| **C** | 吴银霞员工级本团队权限后 | `6eb743208cb0ddd925990a4a45e8a885641d413a` |
| **D** | 动态权限节点 ID 修复后（当前 HEAD） | `6af07f8eaefb366d53f41ed5c4c852f722914ae8` |

---

## 6. 最近三项权限修改的实际代码差异

### 6.1 A → B（撤销 3 人）

**结论：仅白名单与注释**（`STATIC` + `git diff`）。

| 文件 | 变化 |
|---|---|
| `Client.php` | 检查客户全员名单去掉 350/375/387 |
| `CheckOrderService.php` | `getAllowedUsernames` 名单去掉 350/375/387 |
| `ClientFollowService.php` | 全员查看/可见用户名名单同步去掉 350/375/387 |

未改变查询流程、分页、统计、跟进补充算法。

### 6.2 B → C（员工级本团队权限）

新增：`CheckUserPermissionService.php`、`CheckUserPermission.php`、`check_permission_config.html`；并改 `Client.php`、`CheckOrderService.php`、`check_order.html`、`client_follow_dialogs.js`。

对检查订单列表的关键增量：

- `getCheckOrderVisibleUsernames()`：跨团队白名单 **提前 return**，不读新表（730–740 行）。
- `appendLatestFollowFields()` 增加 `mapTeamAuthorizedOrderLeads()`（团队扩展跟进只读）。
- 跟进弹窗增加 `order_id` 上下文。

### 6.3 C → D（动态节点 ID）

仅改 `CheckUserPermissionService.php`：`getCheckOrderRuleId()` 按 `Client/checkOrder` 动态查 `auth_rule`，带请求内缓存。  
**不改变**跨团队白名单员工的主列表可见范围计算（他们在 `getCheckOrderVisibleUsernames` 已提前返回）。

---

## 7. 检查订单完整调用链

```text
浏览器 Layui table POST /admin/client/checkorder.html
  → Client::checkOrder()                    [Client.php:993]
      └─ isPost → checkOrderSearch()        [Client.php:1004,1022]
           ├─ getCheckOrderAllowedUsernames()
           │    → CheckOrderService::getCheckOrderVisibleUsernames()  [729+]
           │         └─ 白名单 [1,395,391,405,407] 提前返回 getAllowedUsernames()
           └─ CheckOrderService::search()   [63+]
                ├─ ClientOrder::aggregateStatsByWhere   (成交额/利润/count)
                ├─ ClientOrder::paginatePersonSearch    (分页列表)
                ├─ OrderItem 批量产品名 + OrderImageService
                ├─ appendLatestFollowFields()           [521+]  ★差异核心
                │    ├─ OrderService::batchResolveUniqueLeadsIdByContacts
                │    ├─ Db::table('crm_leads') 批量取客户
                │    ├─ 每 unique leads_id:
                │    │    ClientFollowService::canReadClientFollow()  [281+] ★
                │    ├─ mapTeamAuthorizedOrderLeads()   [1024+]
                │    └─ batchGetLatestValidComments()
                └─ Lead::countWithAlias                 (询盘数/成单率)
```

页面 GET 初始化：`checkOrder()` → `getPageAssignData()`（渠道/端口/业务员下拉/团队），再 `fetch` 视图；**列表数据由 table 自动 POST 拉取**。

---

## 8. admin / 李营 / 乔亚锋 权限执行路径对比

### 8.1 本地账号只读核实（`PASS`）

| admin_id | username | group_id | team_name | is_open |
|---|---|---|---|---|
| 1 | admin | 1 | (空) | 1 |
| 395 | 李营 | 19 | 超越队 | 1 |
| 407 | 乔亚锋 | 23 | 综合支持团队 | 1 |

### 8.2 `canReadClientFollow` 路径差异（核心）

| 步骤 | admin(1) | 李营(395) / 乔亚锋(407) |
|---|---|---|
| `canOperateClient` → `resolveFollowRole` | **admin_id===1 直接 `admin` 角色，return true**（ClientFollowService 249–250、289–290） | 通常非负责人/协同人 → false |
| `cachedCanManageAllOrders` | true（aid=1 / username=admin） | **false**（group 不在 [13,15]） |
| `buildClientSearchAllBaseQuery` + value | **不执行** | **每个 leads 执行**；内部 `new ControllerClient()` |
| `buildCheckClientQuery` | 不执行 | 全员查看者会走（`is_super_admin=1`） |
| `canReadByVisibleCheckOrder` | 不执行 | 前述失败时才走（更重） |

**结论：**

1. admin **有**提前放行（写跟进身份 admin / 全量订单管理）。  
2. 李营/乔亚锋 **没有**与 admin 相同的提前放行；虽在检查订单跨团队白名单，但跟进只读仍走「全部客户 / 检查客户」重查询。  
3. 不得因白名单假定其与超级管理员执行路径一致——**列表可见范围相近，跟进权限校验路径完全不同**。

---

## 9. SQL 执行次数分析（本地实测 `PASS`/`FAIL`）

测量方法：ThinkPHP `Db::listen` 统计 SQL；`microtime` 计耗时；Reflection 统计 `Connection::$instance` 内 PDO；`SELECT CONNECTION_ID()` 作探针（计入总 SQL，业务 SQL 已扣除探针）。

环境：本地 `crmneimao`，`timebucket=all`，串行；订单审核通过 152 条（远小于正式环境预期）。

| 账号 | limit | 返回行数 | 业务 SQL≈ | 总耗时 | PDO 对象数 | 结果 |
|---|---|---|---|---|---|---|
| admin | 20 | 20 | **15** | **53 ms** | 1 | PASS |
| admin | 50 | 50 | **10** | **61 ms** | 1 | PASS |
| admin | 100 | 100 | **10** | **112 ms** | 1 | PASS |
| 李营 | 20 | 20 | **276** | **6708 ms** | 1 | PASS（极慢） |
| 李营 | 50 | 50 | **615** | **16248 ms** | 1 | PASS（极慢） |
| 李营 | 100 | — | — | — | — | **FAIL：1040** |
| 乔亚锋 | 20 | — | — | — | — | **FAIL：1040**（前序已顶满） |

李营 limit=20 重复 SQL 特征（top）：

- `auth_rule` WHERE href=`client/checkorder`：**24 次**
- admin⋈auth_group 取 rules：**24 次**
- `field` 表按 moduleid 全量：**各 24 次**

与「每 unique 客户约 2 次 `new ControllerClient()` → `Common::initialize()`」高度吻合。

`canReadClientFollow` 微基准（10 个客户）：

| 账号 | SQL | 耗时 |
|---|---|---|
| admin | **0** | 0.11 ms |
| 李营/乔亚锋 | 未完成（连接耗尽） | FAIL |

---

## 10. PDO 实际连接创建与复用机制

### 10.1 配置（本地 `PASS`；正式 `NOT TESTED`）

`config/database.php`：

- `params` 为空 → **未启用** `PDO::ATTR_PERSISTENT`
- `break_reconnect` = false
- `deploy` = 0，无读写分离

正式服务器同名配置 **未能在本阶段取得**，不得把本地配置等同正式。

### 10.2 框架复用（`STATIC` + 源码）

- `Db::connect()` → `Connection::instance($options, $name)`，默认 `name=md5(serialize($config))` 复用（`Connection.php` 180–202）。
- `new PDO` 仅在 `links[$linkNum]` 不存在时（528 行）。
- `new Model()` / `Db::name()` / `Db::table()` **通常不**新建物理连接。
- 请求结束 PHP 销毁 PDO，非持久连接即释放。

### 10.3 实测结论

- 单次成功的 search：**PDO 对象数始终为 1**（`PASS`）。
- **不能**把「276/615 次 SQL」等同于「276/615 个连接」。
- 李营请求中曾观察到 `CONNECTION_ID` 采样变化（异常点，原因未完全钉死）；全局 `Max_used_connections` 本地曾到 **1001**，随后出现与线上一致的 **1040**（`FAIL`）。
- 主动 `Db::connect([], true)` 主要见于 `conflict_worker.php`（查重 Worker），非检查订单主路径。

---

## 11. N+1 查询及循环调用分析

### 11.1 已证实的 N+1（`STATIC` + `PASS`）

`appendLatestFollowFields` 对每个 **unique leads_id** 调用一次 `canReadClientFollow`（已有 `$canReadCache`，避免同客户重复，但仍是 O(客户数)）。

对非 admin，每次 `canReadClientFollow` 至少：

1. `model('Client')->buildClientSearchAllBaseQuery([])`  
   - `Admin::getMyInfo()`  
   - 可能查 team 用户名  
   - **`new ControllerClient()` → `Common::initialize()`**（非 admin：auth_rule + auth_group；且 `cache('Field')` 永假导致反复 `savecache('Field')`）  
2. 再 `buildCheckClientQuery` → **再次** `buildClientSearchAllBaseQuery` → **再次** `new ControllerClient()`

复杂度：约 **Θ(页内唯一客户数)**，且常数极大（每次 initialize 附带多条缓存重建 SQL）。

| 页大小 | 李营本地 SQL≈ | 说明 |
|---|---|---|
| 20 | 276 | 近似线性 |
| 50 | 615 | 近似线性 |
| 100 | 未测完（1040） | 预期继续升高 |

### 11.2 递归

未发现权限方法互相无限递归；`getCheckOrderVisibleUsernames` 对白名单提前返回，**不**与 `getEffectiveTeamUsernames` 形成递归。  
存在的是 **循环内重复 initialize**，不是递归爆栈。

---

## 12. 客户跟进读取权限性能分析

| 项 | 结论 |
|---|---|
| 调用位置 | `CheckOrderService::appendLatestFollowFields` 576–577 行 |
| 每页触发 | ≈ unique(关联成功的 leads_id) 次 |
| admin | 0 SQL / 客户（提前 true） |
| 李营 | 数百 SQL / 页；6–16s（本地小数据） |
| 额外 PDO | 单请求成功路径未见「每 SQL 一连接」；问题是 **占用时间与 SQL 风暴** |
| 推荐最小优化 | 见第 25 节（不删除权限校验） |

`buildClientSearchAllBaseQuery`：`application/admin/model/Client.php` 1212–1291 行。  
`Common::initialize`：`application/admin/controller/Common.php` 34–73 行。  
`savecache('Field')` 只写 `{$id}_Field`，**从不写 `Field` 键** → `if (!cache('Field'))` 恒成立（`application/common.php` 3–17 行）——历史缺陷，被 `new ControllerClient()` 放大。

---

## 13. 吴银霞新增权限功能性能影响

对 admin / 李营 / 乔亚锋（均在 `CROSS_TEAM` / 特殊名单）：

| 问题 | 结论 |
|---|---|
| 可见范围是否走新表 | **否**，`getCheckOrderVisibleUsernames` 738–740 行提前返回 |
| `mapTeamAuthorizedOrderLeads` 是否仍调 `getEffectiveTeamUsernames` | **是**（一次/请求，有静态缓存） |
| 是否每行反复查授权表 | **否**（批量 orderIds + 缓存） |
| 动态 auth_rule | 仅扩展权限解析路径；白名单主路径不依赖 |
| 是否本次 1040 主因 | **高度不像**；相对 `canReadClientFollow` 风暴可忽略 |

---

## 14. 动态权限节点 ID 查询性能影响

- `getCheckOrderRuleId()`：实例属性 `$checkOrderRuleIdCache` 请求内缓存（496–513 行）。  
- 白名单检查订单列表主路径 **不调用**。  
- 影响面：权限配置页、扩展授权运行时校验。  
- **不是**李营/乔亚锋列表 1040 的主因（`STATIC`）。

---

## 15. 前端重复请求分析

`check_order.html` + `client_follow_dialogs.js`（`STATIC`；并经专项只读复核）：

| 项 | 结论 |
|---|---|
| 列表接口 | **同一动作** `Client/checkOrder`（POST）；前端不直接调 `checkOrderSearch`（由控制器 POST 分支内转） |
| table.render 自动请求 | **是**（约 1723+），冷启动 **1 次**列表 POST |
| 初始化后又自动 reload | **否**；先同步恢复列配置再 `table.render`，无紧跟着的 `table.reload` |
| 查询按钮 | `reloadTableWithDbCols` → **每次提交 1 次**列表 reload |
| 列宽/列序/显隐恢复 | 冷启动约 **3×** 同步 `Order/getColOrder|getColConfig|getColWidths`；**不**触发列表二次拉取 |
| 列拖拽后 `attachTableReloadHook` | 可能 **嵌套包装** reload，导致后续翻页/筛选时 **Order/\*** 配置请求翻倍；列表 POST 仍通常一次 |
| 网络失败自动重试 | **无** table / 跟进接口自动重试 |
| 本页轮询 | **无** `setInterval` 拉列表 |
| `client_follow_dialogs.js` order_id | 仅「全部跟进」/悬停历史等用户操作触发；**列表加载不**因此多打接口 |
| 与 12-11 关系 | 列表双请求并非 12-11 引入；`order_id` 不造成冷启动列表重复请求 |

**冷启动典型流量**：3× `Order/*`（同步）+ **1×** `Client/checkOrder`（列表）。

前端可能造成「多连接」的方式：多 iframe/多标签同时打开检查订单 + 父页审核失败提醒轮询；属并发叠加，不是单页自造 500 连接。列表重复 POST **不是**本次 1040 主因。

---

## 16. Redis 队列及后台轮询潜在影响

经专项只读复核（路径与行号见源码；相对 2026-12-11 **均为既有功能**，未被三项权限提交改动）：

| 组件 | 证据 | 与 1040 关系 |
|---|---|---|
| `conflict_worker.php` | `while(true)` + `blPop`；任务间 **不关闭** PDO；仅 2006/2013 时 `close` + `Db::connect([], true)` | **高（连接占用）**：每个 Supervisor 进程≈常驻 1 连接；多脚本副本误挂会倍增 |
| `queue:work --daemon`（若线上有） | think-queue 守护循环 + Job 内 `Db` | **中（条件）**：每进程≈1 常驻连接；仓库内无 Supervisor 配置可证 |
| `failed_order_reminder.js` | 父页 60s；同页 `isPolling` 防重叠；锁只挡弹窗不挡轮询 | **低–中**：多标签仍各自打接口；主查询无 limit，失败单多时单请求更久 |
| `notifyHeartbeat`（`main.html`） | 约 7–9s；同页 `isPolling` | **低–中**：与父页轮询可并行；短连接 |
| `failed_ship_badge.js` | 60s，同页防重叠 | **低** |
| 冲突查询页 1s 轮询 | 搜索进行中 | **低–中（瞬时）** |
| MySQL `PDO::ATTR_PERSISTENT` | `database.php` `params=[]`；框架默认亦未开 | **低**（本地确认；正式配置未直接核对） |

**总体**：长驻 Worker 抬高连接基线；浏览器轮询抬高短连接并发。二者可加剧正式 `max_connections=500` 压力，但 **无法单独解释「仅非 admin 检查订单失败、admin 同页正常」**——该差异仍由检查订单跟进只读 N+1 路径主导。正式取证应核对 `supervisorctl` 中 conflict / queue worker 实际进程数。

---

## 17. 慢查询及索引分析（本地 EXPLAIN）

| SQL 场景 | 计划要点 |
|---|---|
| 订单聚合 check_status=2 | type=ALL，rows≈195（本地）；有相关索引但未选中 |
| 订单分页 + order_time 排序 | ALL + filesort |
| 最新跟进 | `idx_leads_create_date`，较好 |
| auth_rule href | `idx_href`，较好 |

正式库订单量更大时，主查询可能变慢；但 **admin 与李营共用同一主查询**，主查询不能解释账号差异。账号差异来自跟进权限 N+1。

本阶段 **不建议**先改索引；若第二阶段仍慢，再针对正式 EXPLAIN 评估 `(check_status, order_time)` 等。

---

## 18. 本地性能实测结果汇总

见第 9 节表。补充：

- 本地 `max_connections=1000`，分析过程中 `Max_used_connections=1001`，`Connection_errors_max_connections` 升至 9。  
- 李营 limit=100 / 乔亚锋 全部：**本地复现 1040**（`FAIL`）。  
- admin 全程稳定（`PASS`）。

---

## 19. 本地与正式服务器数据量差异

| 表 | 本地行数 |
|---|---|
| crm_client_order | 196（check_status=2：152） |
| crm_leads | 109 |
| crm_comment | 5868 |
| crm_contacts | 223 |
| admin | 98 |
| crm_check_user_permission | 2 |

正式订单/客户量通常远大于本地。  
**本地已能在李营路径打出百倍 SQL 与数秒～十几秒耗时，并在连接池压力下复现 1040；正式只会更重。**  
本地 admin 正常 ≠ 正式无连接竞争问题。

---

## 20. 已确认问题（A 类）

1. **admin 与跨团队员工在「最新跟进」权限校验上执行路径截然不同**（源码 + 实测 SQL 0 vs 数百）。  
2. **非 admin 检查订单列表存在严重 N+1**：`canReadClientFollow` → `buildClientSearchAllBaseQuery` → **`new ControllerClient()` → `Common::initialize()` 重复鉴权与 Field 缓存重建**。  
3. **SQL / 耗时随分页近似线性恶化**（20→50：276→615 SQL，6.7s→16.2s）。  
4. **单请求成功路径并非「一 SQL 一 PDO」**，而是 **单连接被长时间占用**。  
5. A→B 仅白名单；主性能缺陷在跟进只读链路，**早于** 12-11 吴银霞功能（A 版已有 per-leads `canReadClientFollow`）。

---

## 21. 高度怀疑的问题（B 类）

1. **正式 1040 的直接触发机制**：多个慢检查订单请求（及外贸/Worker/轮询）在 `max_connections=500` 下叠加，使新连接（含 admin 以外用户、甚至含建连瞬间）失败；李营/乔亚锋因请求更慢、更易撞窗。  
2. **`cache('Field')` 永假** 导致每次 `Controller` 初始化全量刷 Field（历史缺陷，被 N+1 放大）。  
3. 正式 `wait_timeout=28800` 使异常残留连接更久（用户采样未见到大量 Sleep，但高峰后可能已释放）。

---

## 22. 潜在风险（C 类）

- 主查询全表扫描 + filesort（数据量大时）。  
- `conflict_worker` 强制重连。  
- 审核失败提醒多标签轮询。  
- 前端列配置同步请求阻塞。  
- 吴银霞扩展权限路径在非白名单员工上的额外查询（非本故障主角）。

---

## 23. 已排除或暂未发现的问题（D 类）

| 问题 | 依据 | 局限 |
|---|---|---|
| A→B 白名单改动导致 1040 | 仅改 ID 列表 | — |
| 动态节点 ID 查询拖垮白名单列表 | 白名单提前返回 | — |
| 吴银霞新表对 395/407 可见范围重复计算 | 提前返回 | mapTeam 仍 1 次 getEffective* |
| 单请求创建数百 PDO | 实测 PDO=1 | 正式未挂探针 |
| 前端列表加载触发大量跟进弹窗请求 | 静态分析 | 未抓正式 HAR |
| 检查客户接口本身对三账号失败 | 用户反馈正常 | — |

---

## 24. 根本原因判断及证据充分程度

### 总判

**尚未在正式服务器上用同一时刻的 PROCESSLIST + 慢查询日志完成「谁占满 500」的最终归因**；但本地与源码已给出高置信解释：

> **最可能原因（优先级 1）**：非超级管理员在检查订单「最新跟进」阶段走 `canReadClientFollow` 重路径，通过 `new ControllerClient()` 触发 O(客户数) 的鉴权/缓存 SQL 风暴，请求占用 MySQL 连接时间较 admin 高两个数量级；在正式 `max_connections=500` 且与外贸等共享实例时，并发叠加即可出现 1040。admin 因 `admin_id===1` 在跟进权限处 0 SQL 放行，故仍可显示。

证据充分程度：**高（路径与性能差异已实测）；对「正式高峰时连接占用来源占比」为中，需第 21 节取证补强。**

### 机制问答

| 问 | 答 |
|---|---|
| 是否直接创建大量 PDO？ | 成功路径上 **不像**；本地成功请求 PDO=1。 |
| 是否因慢查询延长占用？ | **是**（高度怀疑且本地证实极慢）。 |
| 是否重复请求堆连接？ | 可能叠加，非主因。 |
| 是否与其他 CRM 竞争？ | **可能**，正式共用实例。 |
| 是否需正式日志？ | **需要**，确认占比与并发。 |

禁止把「发现 N+1」直接写成「已 100% 证明正式 1040 唯一原因」——正式还需取证；但 **修复该 N+1 是正确且必要的最小方向**。

---

## 25. 推荐第二阶段最小修复方案（本阶段不实施）

### 方案 P1（优先）：切断 Model 内 `new ControllerClient()`

- **问题**：`Client::buildClientSearchAllBaseQuery` 1250–1251 行等处 `new ControllerClient()` 触发完整 `Common::initialize()`。  
- **改法**：把 `getOrgWhere` 抽到无 HTTP 副作用的工具/Service（或静态闭包），Model 不再 new 控制器。  
- **影响**：性能显著；权限口径保持；无 DB 结构变更。  
- **风险**：需回归所有调用 `buildClientSearchAllBaseQuery` / `getorgWhere` 的列表。  
- **回滚**：还原该处调用即可。

### 方案 P2（优先）：检查订单跟进只读短路/批量校验

- **问题**：白名单员工仍走「全部客户」重查询。  
- **改法**（保权限）：对检查订单场景，优先用「订单 pr_user ∈ 本次已算可见用户名」+ 客户关联成功 → 只读跟进；或对 `isCheckClientFullViewer` 先做轻量存在性判断，**避免先打 buildClientSearchAllBaseQuery**。批量预计算 allowed leads，替代逐条重查询。  
- **禁止**：删除跟进权限校验、缩减可见订单范围、改统计口径。

### 方案 P3（可选）：修复 `cache('Field')` 永假

- savecache 成功后 `cache('Field', true/time)` 或 initialize 改为检查模块级键。  
- 降低所有 `new Controller` 的附带 SQL（治本历史缺陷）。

### 方案 P4（非必须）

- 前端防抖/避免重叠 table 请求。  
- 正式侧连接监控；**不**优先调高 `max_connections`。

### 预计修改文件（P1+P2）

1. `application/admin/model/Client.php`  
2. `application/admin/service/ClientFollowService.php`  
3. `application/admin/service/CheckOrderService.php`（若批量桥接）  
4. 可能：`application/common.php`（Field 缓存，P3）  
5. 一般 **不需**改库表；**不需**改 MySQL/PHP-FPM 作为第一手段  

---

## 26. 预计修改文件及方法清单

| 文件 | 方法/位置 |
|---|---|
| `model/Client.php` | `buildClientSearchAllBaseQuery`（及同类 new ControllerClient 处） |
| `service/ClientFollowService.php` | `canReadClientFollow` 顺序优化 / 检查订单场景批量入口 |
| `service/CheckOrderService.php` | `appendLatestFollowFields` 批量授权 |
| `common.php`（可选） | `savecache` Field 键 |

---

## 27. 原有权限保护方案

第二阶段回归必须锁定：

1. 检查客户全员 6 人：1,395,391,405,392,407  
2. 检查订单跨团队 5 人：1,395,391,405,407（**不含** 392）  
3. 不恢复 350/375/387  
4. group 17/18、普通本人范围不变  
5. 吴银霞 `crm_check_user_permission` / 开关 / 动态节点 / CSRF / 仅超管配置  
6. 跟进读写权限、订单审核/导出等不变  
7. 统计口径（金额/利润/询盘/成单率/check_status=2）不变  

---

## 28. 第二阶段完整回归测试方案

1. admin / 李营 / 乔亚锋 / 叶诗龙 / 吴银霞(关/开) / group17/18 / 普通员工：检查订单列表+统计+最新跟进状态。  
2. 跟进弹窗只读、无权限客户、关联失败文案。  
3. 检查客户范围与转移权限。  
4. 权限配置 CRUD。  
5. 对比修复前后：SQL 次数、耗时、PDO=1。  
6. 不跑正式压测打满连接。

---

## 29. 正式服务器后续取证及验收方案

故障时（只读）：

1. `SHOW GLOBAL STATUS LIKE 'Connection_errors_max_connections'` 前后对比  
2. `SHOW FULL PROCESSLIST` / `information_schema.PROCESSLIST` 按 user/db 聚合  
3. 确认内贸/外贸库用户是否同一实例  
4. Nginx access：`checkorder` / `Client/checkOrder` 耗时与状态码  
5. 宝塔 PHP 错误日志中 1040 时间线  
6. MySQL 慢查询日志是否对应该时段  
7. 部署目录 `git rev-parse HEAD` 与本地 `6af07f8` 对比  
8. 如需临时诊断日志：仅记录 admin_id 哈希、耗时、SQL 计数——**须用户确认后再上**

---

## 30. 回滚方案

- 应用层：按文件 revert P1/P2 提交。  
- 不依赖 DB 迁移回滚。  
- 勿用「恢复 350/375/387」或「关掉最新跟进」作为回滚手段。

---

## 31. 未测试事项及分析局限性

- 正式服务器 PHP/Nginx/数据库配置文件未直接读取。  
- 乔亚锋完整 search 因本地连接耗尽未跑完（路径与李营静态等价）。  
- 未对正式做故障复现。  
- 未验证正式 Redis/缓存命中情况。  
- 本地 `Connections` 在分析期间大幅上升，部分 1040 与本地池耗尽相关，但 **admin vs 李营数量级差异独立成立**。  
- 临时诊断脚本仅位于 `runtime/`（gitignore），分析结束后清理。

---

## 32. 第一阶段文件修改范围及最终 Git 状态

| 项 | 状态 |
|---|---|
| 业务 PHP/HTML/JS | **未修改** |
| 数据库 | **未修改** |
| 服务器配置 | **未修改** |
| 新增保留文件 | 本报告 `内贸CRM_检查订单非超级管理员MySQL连接数耗尽问题专项分析报告.md` |
| Git | 仍在 `master` @ `6af07f8`；未提交、未推送 |

---

## 附录：关键源码锚点

| 主题 | 位置 |
|---|---|
| POST 入口 | `Client.php` 993–1039 |
| search / 跟进补充 | `CheckOrderService.php` 63–309, 521–643 |
| 白名单可见 | `CheckOrderService.php` 713–773 |
| 跟进只读 | `ClientFollowService.php` 281–340 |
| admin 写身份短路 | `ClientFollowService.php` 249–250 |
| 全量订单管理 | `OrderService.php` 27–39 |
| new Controller | `model/Client.php` 1250–1251 |
| initialize 鉴权 | `Common.php` 34–59 |
| Field 缓存缺陷 | `common.php` 3–17 |
| new PDO | `think/db/Connection.php` 528 |
| 连接复用 | `think/db/Connection.php` 180–202, 493–497 |

---

**第一阶段结束。等待确认后再进入第二阶段实施。**
