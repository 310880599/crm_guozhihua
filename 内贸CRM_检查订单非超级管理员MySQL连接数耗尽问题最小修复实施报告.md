# 内贸CRM——检查订单非超级管理员 MySQL 连接数耗尽问题最小修复实施报告（第二阶段）

> 实施日期：2026-12-14  
> 性质：最小范围性能修复 + 本地回归验证（未提交、未推送、未部署正式服务器）  
> 证据标记：`PASS`=实测通过；`FAIL`=实测异常；`STATIC`=静态核实；`NOT TESTED`=未实测

---

## 1. 本次故障背景

2026-12-14，正式服务器内贸 CRM「客户管理 → 检查订单」：

| 员工 | admin_id | 检查客户 | 检查订单 |
|---|---|---|---|
| admin | 1 | 正常 | 正常 |
| 李营 | 395 | 正常 | `SQLSTATE[HY000] [1040] Too many connections` |
| 乔亚锋 | 407 | 正常 | 同上 |

正式 MySQL：`max_connections=500`，历史 `Max_used_connections=501`，`Connection_errors_max_connections=67`；内贸与外贸共用实例。不得通过盲目提高连接上限解决。

---

## 2. 第一阶段已经确认的问题

依据：`内贸CRM_检查订单非超级管理员MySQL连接数耗尽问题专项分析报告.md`

1. 非超管在 `appendLatestFollowFields` → `canReadClientFollow` 路径存在严重 N+1。  
2. 每次权限判断经 `buildClientSearchAllBaseQuery` / `buildCheckClientQuery` 执行 `new ControllerClient()`，触发 `Common::initialize()`（auth_rule / auth_group / Field 缓存重建）。  
3. 本地实测：李营 limit20≈276 SQL / 6708ms；limit50≈615 SQL / 16248ms；limit100 与乔亚锋复现 1040。  
4. admin 因写身份/全量订单管理提前放行，SQL≈10–15、耗时约 0.05–0.1s。  
5. 主性能缺陷早于 12-11 权限调整；不得回滚白名单或吴银霞功能。

---

## 3. 当前版本及 Git 基线

| 项 | 值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 分支 | `master`（跟踪 `github3/master`） |
| 实施前 HEAD | `6af07f8eaefb366d53f41ed5c4c852f722914ae8` |
| 实施后 HEAD | 仍为 `6af07f8...`（**未提交**） |
| 本地库 | `crmneimao` |

实施前已确认仅有第一阶段分析报告为未跟踪文件；业务代码干净。实施后业务改动见第 5 节。

---

## 4. 实际采用的最小修复方案

按第一阶段建议仅实施 **P1 + P2**，不实施 P3（Field 缓存）、P4（前端防抖）。

### P1：切断 Model 内 Controller 实例化

- 新增无 HTTP 副作用工具类 `OrgWhereHelper`，语义对齐 `Common::getOrg` / `getOrgWhere`。  
- `Common` 委托该工具，保证组织条件**单一实现**。  
- `Client` Model 两处 `new ControllerClient()->getorgWhere(...)` 改为 `OrgWhereHelper::getOrgWhere(...)`。

### P2：跟进只读权限批量化 + 请求内缓存

- `ClientFollowService::canReadClientFollow` 增加请求内结果缓存（`array_key_exists`，正确区分 false）。  
- 新增 `batchResolveReadableClientIds`：负责人/协同人 → 全量订单管理 → 批量客户列表可见 → 批量检查客户可见 → 检查订单桥接。  
- `CheckOrderService::appendLatestFollowFields` 改为调用批量方法，保留吴银霞 `mapTeamAuthorizedOrderLeads` 扩展。

---

## 5. 实际修改和新增文件清单

| 类型 | 路径 |
|---|---|
| **新增** | `application/admin/service/OrgWhereHelper.php` |
| **修改** | `application/admin/model/Client.php` |
| **修改** | `application/admin/service/ClientFollowService.php` |
| **修改** | `application/admin/service/CheckOrderService.php` |
| **修改** | `application/admin/controller/Common.php`（委托 OrgWhereHelper，保持单一口径） |
| **新增报告** | 本文件 |
| **保留** | 第一阶段专项分析报告.md |

**新增业务文件数：1**（`OrgWhereHelper.php`）  
**修改业务文件数：4**（含为避免规则双份而必要改动的 `Common.php`）

### 为何改动 Common.php

原则清单“原则上不修改 Common”，但要求“不重复复制两份组织权限计算规则”。若仅在 Model 侧复制闭包，将形成双份规则。因此将计算下沉到 `OrgWhereHelper`，`Common::getOrg/getOrgWhere` 改为委托——**不改变 HTTP 入口鉴权流程**，仅去重实现。

---

## 6. 每个文件的具体修改方法及行号

### 6.1 `OrgWhereHelper.php`（新增）

- `ORG_SEPARATOR = ','`（对齐 `Common::$org_fgx`）  
- `getOrg()` 约第 23–26 行  
- `getOrgWhere()` 约第 36–46 行：`org in (...)` + `like %,org%,`

### 6.2 `Common.php`

- use 引入：第 8 行  
- `getOrg()` 第 404–408 行：委托 `OrgWhereHelper::getOrg`  
- `getOrgWhere()` 第 410–414 行：委托 `OrgWhereHelper::getOrgWhere`

### 6.3 `model/Client.php`

- use：第 9 行  
- `getClientSearchList` 内组织条件：第 429 行  
- `buildClientSearchAllBaseQuery` 内组织条件：第 1254 行  
- **已消除** `new ControllerClient()` 用于 getOrgWhere（`CONTACT_MAP` 常量引用仍保留，不触发构造）

### 6.4 `ClientFollowService.php`

| 方法 | 约行号 |
|---|---|
| `canReadClientFollow`（缓存包装） | 281–301 |
| `batchResolveReadableClientIds` | 310–407 |
| `evaluateCanReadClientFollow` | 413–455 |
| `batchFindClientListVisibleIds` | 463–512 |
| `batchFindCheckClientVisibleIds` | 520–580 |
| `normalizeFollowAdminContext` | 588–598 |
| `buildCanReadFollowCacheKey` | 605–614 |

白名单方法未改语义：`isCheckClientFullViewer`（含 392）、`resolveCheckClientVisibleUsernames`（订单侧特殊名单仍不含 392）。

### 6.5 `CheckOrderService.php`

- `appendLatestFollowFields` 第 521 行起  
- 批量调用约 569–605 行：`batchResolveReadableClientIds` → `$canReadCache` / `$allowedLeadsIds`  
- `mapTeamAuthorizedOrderLeads` 逻辑保留

---

## 7. Model 与 Controller 解耦方案

```text
旧：Model → new ControllerClient() → Common::initialize() → 鉴权 SQL + Field 重建
新：Model → OrgWhereHelper::getOrgWhere()（纯闭包，无 initialize）
    Controller HTTP 路径：Common::getOrgWhere() → 同一 Helper（单一口径）
```

禁止事项遵守：未用 Reflection 绕过构造；未在 Model 继续 new Controller；未改登录鉴权主流程。

---

## 8. 组织查询条件等价验证（`PASS`）

测量：同一 org 字符串分别用 Helper 闭包与手写旧语义闭包查询 `admin.admin_id` 集合。

| 样本 | 结果 |
|---|---|
| admin / 李营 / 乔亚锋 / 吴银霞 / 李燕慧 实际 org | ID 集合一致 |
| 空 org | count=0，一致 |
| 多组织 `,豫工,3s,` | 一致 |

**结论：组织条件语义保持等价；空组织未解释为全公司可见。**

---

## 9. 客户跟进读取权限优化方案

保留原有 OR 规则链：

1. 负责人 / 协同人 / admin_id=1（写身份）  
2. 全量订单管理  
3. 客户列表可见（`buildClientSearchAllBaseQuery`）  
4. 检查客户可见（`buildCheckClientQuery`）  
5. 检查订单只读桥接（`canReadByVisibleCheckOrder`）  
6. 检查订单页另保留团队扩展 `mapTeamAuthorizedOrderLeads`（吴银霞）

优化点：3/4 改为 `whereIn` 批量；1–5 结果写入请求内缓存；未把「订单 pr_user ∈ 可见名单」单独当作全量跟进放行条件。

---

## 10. 批量权限判断及请求内缓存实现

- 缓存容器：实例属性 `$requestPermissionCache`（单次 PHP 请求）  
- 键：`can_read_follow|{admin_id}|{username}|{group_id}|{team_name}|{clientId}`  
- false 使用 `array_key_exists`，避免 `isset` 误判  
- 未使用 Redis / Session 持久化权限  
- `batchResolveReadableClientIds` 与逐条 `canReadClientFollow` 对比（样本约 18 个客户）：

| 账号 | 结果 |
|---|---|
| admin | batch=single=18，`PASS` |
| 李营 | batch=single=18，`PASS` |
| 乔亚锋 | batch=single=18，`PASS` |

---

## 11. 优化前后的检查订单完整调用链

### 优化前

```text
CheckOrderService::search
  → appendLatestFollowFields
      → 每 unique leads_id: canReadClientFollow
          → buildClientSearchAllBaseQuery → new ControllerClient → initialize
          → buildCheckClientQuery → 再次 new ControllerClient → initialize
```

### 优化后

```text
CheckOrderService::search
  → appendLatestFollowFields
      → batchResolveReadableClientIds（一次批量）
          → canOperate / canManageAllOrders（轻量）
          → batchFindClientListVisibleIds（1 次 whereIn，OrgWhereHelper）
          → batchFindCheckClientVisibleIds（1 次 whereIn）
          → 剩余少量 canReadByVisibleCheckOrder
      → mapTeamAuthorizedOrderLeads（保留）
      → batchGetLatestValidComments
```

---

## 12–14. SQL / 耗时 / limit 对比

测量方法：

- SQL：`Db::listen` 计数；业务 SQL = 总计数 − 2 次 `CONNECTION_ID` 探针  
- 耗时：`microtime(true)`  
- 分页：`timebucket=all`（实现为不过滤时间，等价全部范围）  
- Controller 额外初始化线索：监听含 `auth_rule`+`client/checkorder` 与 `field` 表的 SQL（hints）  
- PDO：Reflection `Connection::$instance` → `links` 中 PDO 对象数（**时刻快照**）  
- 连接：`SHOW GLOBAL STATUS`；`SELECT CONNECTION_ID()`

### 修复前（第一阶段本地实测）

| 账号 | limit | SQL≈ | 耗时 |
|---|---:|---:|---:|
| admin | 20 | 15 | 53ms |
| admin | 50 | 10 | 61ms |
| admin | 100 | 10 | 112ms |
| 李营 | 20 | 276 | 6708ms |
| 李营 | 50 | 615 | 16248ms |
| 李营 | 100 | — | 1040 FAIL |
| 乔亚锋 | 20 | — | 1040 FAIL（池已耗尽） |

### 修复后（本阶段实测 `PASS`）

| 账号 | limit | 返回行 | SQL业务 | 耗时 | ctrl_hints | PDO快照 |
|---|---:|---:|---:|---:|---:|---:|
| admin | 20 | 20 | 17 | 85.55ms | 0 | 1 |
| admin | 50 | 50 | 11 | 63.59ms | 0 | 1 |
| admin | 100 | 100 | 11 | 120.54ms | 0 | 1 |
| 李营 | 20 | 20 | **16** | **43.54ms** | 0 | 1 |
| 李营 | 50 | 50 | **15** | **72.17ms** | 0 | 1 |
| 李营 | 100 | 100 | **15** | **119.75ms** | 0 | 1 |
| 乔亚锋 | 20 | 20 | **16** | **40.04ms** | 0 | 1 |
| 乔亚锋 | 50 | 50 | **15** | **289.12ms** | 0 | 1 |
| 乔亚锋 | 100 | 100 | **15** | **120.80ms** | 0 | 1 |

### 改善比例（李营）

| limit | SQL 改善 | 耗时改善 |
|---|---|---|
| 20 | 276→16（约 **94.2%↓**） | 6708→44ms（约 **99.3%↓**） |
| 50 | 615→15（约 **97.6%↓**） | 16248→72ms（约 **99.6%↓**） |
| 100 | 原 1040 → 现 15 SQL / 120ms | 恢复可用 |

目标「SQL 下降 80%+」「limit20/50/100 约 1s 内」：**达成**。admin 无明显退化（同量级）。

全部用例 `code=0`，统计字段：`totalMoney=86,183,000.00`，`totalProfit=48,666,826.00`，`count=152`（跨团队账号一致）。

---

## 15. PDO 连接生命周期复测

| 指标 | 结果 | 标记 |
|---|---|---|
| 请求结束时 PDO 对象数 | 始终 1 | `PASS`（时刻快照） |
| 同请求内 CONNECTION_ID | 前后一致（如 2242） | `PASS` |
| Threads_connected | 测试前后均为 1 | `PASS` |
| Connection_errors_max_connections | 保持 9，未增加 | `PASS` |
| 整个请求生命周期「物理 PDO 创建总次数」 | 无法在不改框架的前提下完整挂钩子统计 | **`NOT TESTED`**（不得用时刻 PDO=1 代替） |

说明：成功路径证据支持「单连接复用 + 短占用」；未再观察到为建连而 CONNECTION_ID 跳动。

---

## 16. 本地 1001 连接峰值疑点的进一步分析

| 观察 | 结论 |
|---|---|
| `Max_used_connections=1001` | 历史峰值，不重启 MySQL 不会清零；本阶段测试期间未升高 |
| 本阶段 `Connections` | 基线与结束均为 2243（全局累计，含探针与其它进程，不可直接归因单请求） |
| 第一阶段曾见 CONNECTION_ID 变化后 1040 | 高度怀疑为连接池耗尽后框架/探测重连或失败重试窗口；**非**「每 SQL 一 PDO」主路径证据 |
| 本阶段低负载串行 | 未复现 1040；未主动打满连接 |

**结论：** 1001 峰值与「单请求成功路径 PDO=1」并不矛盾——峰值更像是历史压力窗口（含第一阶段诊断）的全局结果。完整物理连接创建账本仍证据不足（`NOT TESTED`），但 N+1 导致的长占用机制已由性能对比强力佐证。

---

## 17. 订单 ID 集合及统计数据一致性（`PASS`）

跨团队账号（admin / 李营 / 范文清 / 李鹏 / 乔亚锋）limit=100：

- `order_ids`：**SAME**  
- `count/money/profit`：**SAME**  
- 同页 `follow_status` 映射：**SAME**

---

## 18. 客户权限及跟进权限一致性（`PASS` / 部分 `STATIC`）

| 项 | 结果 |
|---|---|
| 批量 vs 逐条跟进只读 | 三账号集合一致 `PASS` |
| Model 不再 new Controller 取组织条件 | `STATIC` + 运行 hints=0 `PASS` |
| 检查客户 / 客户列表全量浏览器回归 | **需人工**（见第 26 节） |

写跟进 / 编辑 / 删除权限代码路径未改。

---

## 19. 检查客户 6 人白名单保护（`STATIC` + 行为抽检）

`ClientFollowService::isCheckClientFullViewer` 仍含：`395,391,405,392,407`（+ admin/group）。  
叶诗龙（392）仍具备检查客户全员逻辑；**无**检查订单跨团队全量（本机可见订单 count=0 / visible=1，符合预期）。

---

## 20. 检查订单 5 人白名单保护（`STATIC` + `PASS`）

`CheckOrderService::getAllowedUsernames` 仍为 `[1, 395, 391, 405, 407]`（不含 392）。  
五人可见订单集合与统计与 admin 一致。

---

## 21. 此前撤销 3 名员工权限保护（`PASS`）

| 员工 | admin_id | 与 admin 订单集合 | visible |
|---|---|---|---|
| 李燕慧 | 350 | 不同（本人范围 count=1） | 1 |
| 拜云梦 | 375 | 不同（count=1） | 1 |
| 张二凤 | 387 | 不同（count=0） | 1 |

未恢复跨团队权限。

---

## 22. 吴银霞动态授权功能回归（只读 `PASS`）

- 本地 `crm_check_user_permission` 存在 admin_id=374 记录且 enabled=1（**未改数据**）  
- `getCheckOrderVisibleUsernames(374)` visible_count=8，订单 count=4  
- 未执行开关写库/事务翻转（避免污染；完整开关往返建议浏览器验收）

---

## 23. 动态菜单节点兼容性（`PASS`）

`CheckUserPermissionService::getCheckOrderRuleId()` 本地返回 **344**（`Client/checkOrder` 动态查询）。未恢复硬编码节点。

---

## 24. PHP 语法检查（`PASS`）

```text
php -l OrgWhereHelper.php / Client.php / ClientFollowService.php
     / CheckOrderService.php / Common.php
→ No syntax errors
git diff --check → 无错误空白
```

---

## 25. 数据库是否发生变更

| 项 | 结果 |
|---|---|
| 表结构 / 索引 | **未修改** |
| 业务数据（客户/订单/跟进） | **未修改** |
| 员工账号角色 | **未修改** |
| 权限表写操作 | **未执行**（仅 SELECT） |
| MySQL 配置 | **未修改** |

---

## 26. 尚未测试事项

1. 正式服务器实机验收（本阶段禁止部署）。  
2. 浏览器登录后的页面级交互（全部跟进弹窗、悬浮跟进、列配置）。  
3. 吴银霞授权开关「关→开→关」写库往返（本地有开启记录，未翻转）。  
4. group_id=17/18 主管账号的完整浏览器回归（静态规则未改；CLI 未覆盖到具体该组员工）。  
5. 「我的客户 / 协同人 / 成交客户」全页面 ID 集合修复前后 diff（组织条件已做集合等价；页面级建议人工抽检）。  
6. 完整物理 PDO 创建次数挂钩子统计（`NOT TESTED`）。  
7. 正式环境 `cache('Field')` 历史缺陷仍在（本次刻意不修）。

### 请您亲自完成的本地浏览器验收清单

1. admin / 李营 / 乔亚锋：检查订单 limit20/50/100，确认无报错、最新跟进正常。  
2. 范文清、李鹏：跨团队订单与统计。  
3. 叶诗龙：检查客户正常；检查订单仍无跨团队放大。  
4. 李燕慧/拜云梦/张二凤：仍非跨团队。  
5. 吴银霞：后台开关关/开后订单可见范围。  
6. 检查客户列表、客户列表、我的客户抽检。  
7. 全部跟进 / 悬浮跟进 / 金额利润成单率。

---

## 27. 剩余性能风险

1. 正式订单量远大于本地 152 条；主查询全表扫描仍可能变慢（与账号差异无关）。  
2. Field 缓存永假仍会在**其它** `new Controller` 路径放大 SQL（检查订单主路径已避开）。  
3. 外贸 CRM、conflict_worker、多标签轮询仍会占用共享连接基线。  
4. 不能宣称「正式 1040 已永久消失」——需正式低风险验收观察 `Connection_errors_max_connections`。

---

## 28. 正式服务器部署文件清单

按依赖顺序上传：

1. `application/admin/service/OrgWhereHelper.php`（新增）  
2. `application/admin/controller/Common.php`  
3. `application/admin/model/Client.php`  
4. `application/admin/service/ClientFollowService.php`  
5. `application/admin/service/CheckOrderService.php`

可选本地哈希（SHA256，便于非 Git 目录校验）：

| 文件 | SHA256 |
|---|---|
| OrgWhereHelper.php | `4F10152008D674A2DEFA8C2E73D479A67F424B9C6A779F011CBC9CBCC42E6C99` |
| Client.php | `D4DD86BCF96A1234050A0FA1D5B96700A9D05700DDD8A7B31A3DFB7B1F5B4FA4` |
| ClientFollowService.php | `E0452B6373268E0423FFF55AB882A2F7EB1D127AEB86B0467580D31900BE6F9D` |
| CheckOrderService.php | `D019074D195D67FB434AD3FFBF39D2FE6579487660D390CB97AAEDDC8D603C91` |
| Common.php | `87C25E23BF828EB545D340DD4CAB66CF9EBFED15D17C68BF2DA76945341AF1F7` |

**不需要 SQL；不需要改 MySQL/PHP-FPM/Nginx；不建议无故重启 MySQL；不清空 Redis。**  
建议：上传后重载宝塔 PHP 7.4（刷新 OPcache）。

---

## 29. 正式服务器低风险验收步骤

1. 备份上述 5 个文件。  
2. 上传并重载 PHP 7.4。  
3. 串行验证：admin → 李营 → 乔亚锋检查订单（各翻页一次即可）。  
4. 抽检范文清/李鹏/叶诗龙/撤销三人/吴银霞开关。  
5. 记录验收前后：`Threads_connected`、`Connection_errors_max_connections`。  
6. **禁止**并发压测打满连接。

若仍出现 1040：结合当时 PROCESSLIST、内外贸库用户、Nginx 耗时、PHP 错误日志继续排查，不能仅凭本地通过断言线上永久解决。

---

## 30. 回滚方案

- 基准：当前业务基线 `6af07f8` + 仅回滚本阶段 5 个文件。  
- 非 Git 目录：用部署前备份覆盖；校验哈希。  
- **禁止**回滚到撤销 3 人之前；**禁止**回滚吴银霞功能；**禁止**恢复硬编码节点 344。

---

## 31. 最终 Git 状态

```text
HEAD: 6af07f8eaefb366d53f41ed5c4c852f722914ae8
分支: master...github3/master
已修改: Common.php, Client.php, CheckOrderService.php, ClientFollowService.php
未跟踪: OrgWhereHelper.php
        内贸CRM_检查订单非超级管理员MySQL连接数耗尽问题专项分析报告.md
        内贸CRM_检查订单非超级管理员MySQL连接数耗尽问题最小修复实施报告.md
未提交、未推送
```

---

## 附录：本地连接安全基线（实施前）

```text
Threads_connected=1
Max_used_connections=1001（历史）
Connection_errors_max_connections=9
max_connections=1000
wait_timeout=120
```

测试采用低负载串行；错误计数未增加；未修改 max_connections；未 KILL；未重启数据库。

---

**第二阶段完成。等待人工浏览器验收后，再决定是否正式部署。**
