# 内贸CRM——检查订单合同附件跨团队预览权限分析报告（第一阶段）

> 阶段：只读分析与最小修复方案设计  
> 分析日期：2026-12-14  
> 基线提交：`4693aed1502213c01f2bd92559012954fb552e12`（检查订单 MySQL 连接数优化）  
> 本阶段结论标签说明：`PASS` / `FAIL` / `STATIC` / `NOT TESTED`

---

## 1. 项目背景及本次业务需求

河南豫工机械设备有限公司**内贸版 CRM**（ThinkPHP 5.1 / PHP 7.4 / MySQL / Layui）。

正式环境现象：检查订单跨团队查看人（如李营 admin_id=395）可打开其他团队审核通过订单详情，但合同附件预览返回：

```json
{"code":0,"msg":"无权限访问该合同附件"}
```

业务目标：对检查订单合法可见范围内的审核通过订单，合同附件预览/下载权限与检查订单数据权限保持一致；复用现有检查订单可见范围，不新增硬编码附件白名单；不扩大上传/编辑/审核等写操作；不破坏近期 MySQL 性能优化。

---

## 2. 当前工作区路径及 Git 状态

| 项 | 值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 分支 | `master`（跟踪 `github3/master`） |
| HEAD | `4693aed1502213c01f2bd92559012954fb552e12` |
| HEAD 说明 | 检查订单，解决李营和乔亚峰检查订单报错，连接数过多的问题 |
| 本地库 | `config/database.php` → `crmneimao`（内贸库） |
| 业务代码改动（本阶段） | **无** |
| 本阶段新增文件 | 本报告 Markdown |

**内贸版确认（STATIC + PASS）**：路径含 `final-version-of-crm`；数据库名为 `crmneimao`；近期提交均为检查订单内贸权限/性能相关。

---

## 3. 正式服务器实际错误信息

浏览器合同附件预览弹窗/请求返回：

```json
{
    "code": 0,
    "msg": "无权限访问该合同附件"
}
```

该文案来自本地同源码（正式与本地业务代码一致时即可命中）：

- 文件：`application/admin/service/OrderContractAttachmentService.php`
- 方法：`resolveAccessibleFile()`
- 行号：**1032–1033**

正式服务器端到端复现：`NOT TESTED`（本阶段禁止连正式机）。现象描述按业务方 2026-12-14 反馈采信。

---

## 4. 合同附件完整调用链

```text
检查订单页 Client/checkOrder
  view: application/admin/view/client/check_order.html
  列表权限: Client::getCheckOrderAllowedUsernames()
           → CheckOrderService::getCheckOrderVisibleUsernames()
  列表数据: CheckOrderService::search()  (check_status=2 + pr_user IN 可见用户名)
        │
        ▼  lay-event=details
  layer iframe → Order/details?id={order_id}
  controller: Order::details()  (~L3386)
  ※ 详情页 GET 未调用 canAccessOrder；仅按 id 加载订单
        │
        ▼ enrichForView
  OrderContractAttachmentService::enrichForView()
    → buildServeUrl(file_id, order_id, inline|attachment)
    → URL: Order/serveContractAttachment?file_id=&order_id=&disposition=
        │
        ▼ 前端 details.html 点击卡片
  iframe/img src = preview_url  （PDF 用 iframe；图片用 img）
        │
        ▼
  Order::serveContractAttachment()  (~L6633)
    → 校验 Session aid
    → Db 重查 crm_client_order
    → OrderContractAttachmentService::resolveAccessibleFile()
         → canAccessOrder($orderRow)   ★ 当前失败点（跨团队）
         → parseList(contract_attachments) 按 file_id 匹配
         → getAbsolutePath(storage_key) 读 runtime 私有目录
    → outputFile() 输出 PDF/图片/强制下载 Office
```

### 调用链关键结论

| 问题 | 结论 | 证据 |
|---|---|---|
| 检查订单与订单详情权限是否不同 | **是**。列表有检查订单专用可见范围；`Order::details()` 基本不按该范围拦截 | `check_order.html` L1876–1885；`Order.php` details L3386+ |
| 订单详情与合同附件权限是否不同 | **是**。详情可打开，附件受 `canAccessOrder` 独立拦截 | 同上 + `canAccessOrder` L1138–1152 |
| 是否独立受控接口 | **是**。`Order/serveContractAttachment` | `Order.php` L6633–6655 |
| 前端是否传 order_id | **是**。URL query `order_id` | `buildServeUrl` L997–1007 |
| 后端是否重查订单 | **是**。`Db::name('crm_client_order')->where('id',$orderId)->find()` | `Order.php` L6643–6645 |
| 是否静态 URL 绕过 | **否**。文件在 `runtime/storage/contract_attachments`，非 public | `getStorageRoot` L254–258 |
| PDF/图片是否同鉴权 | **是**。同一 `resolveAccessibleFile` / `canAccessOrder` | L1010–1058 / L1138 |

---

## 5. 返回「无权限访问该合同附件」的真实代码位置

| 项 | 内容 |
|---|---|
| 文件 | `application/admin/service/OrderContractAttachmentService.php` |
| 方法 | `resolveAccessibleFile($fileId, $orderId, $orderRow, $viewerId)` |
| 行号 | **1032–1033** |
| 触发条件 | `$orderId > 0` 且订单行存在，但 `canAccessOrder($orderRow)` 为 false |
| 控制器入口 | `application/admin/controller/Order.php` → `serveContractAttachment()` **L6633–6655** |
| JSON 包装 | 控制器将 `resolved['message']` 放入 `msg`（L6647–6648） |

```1032:1033:application/admin/service/OrderContractAttachmentService.php
            if (!self::canAccessOrder($orderRow)) {
                return ['ok' => false, 'message' => '无权限访问该合同附件'];
```

---

## 6. 合同附件现有权限体系

核心方法：`OrderContractAttachmentService::canAccessOrder()`（**L1138–1152**）  
以及编辑子集：`canEditOrder()`（**L1095–1127**）

| 规则 | 是否存在 | 实现位置 | 说明 |
|---|---|---|---|
| 超级管理员 / 全量订单管理 | **有** | `canEditOrder` → `OrderService::canManageAllOrders` L27–39 | `aid=1` 或 `username=admin` 或 `group_id∈{13,15}` |
| 财务或其他特殊角色 | **部分** | 同上 `group_id 13/15` | 非独立“财务”分支 |
| 订单负责人 | **有** | `canEditOrder`：`pr_user === session(username)` | |
| 订单创建人 | **有** | `canEditOrder`：`at_user === session(username)` | |
| 协同人 | **有** | `canEditOrder`：`joint_person` 含当前 `aid` | |
| 同团队只读 | **有** | `canAccessOrder`：`order.team_name === 当前员工 team_name` | **不校验 check_status** |
| 检查订单跨团队 | **无** | — | **本次缺口** |
| 员工级 check_order_team | **无**（附件侧） | 仅检查订单列表侧有 | |
| 原有 17/18 主管专属附件分支 | **无独立分支** | 依赖「同团队」字符串相等 | |

**当前 `canAccessOrder` 逻辑（STATIC）**：

1. `canEditOrder` 为真 → 允许  
2. 否则订单 `team_name` 非空且等于当前员工 `team_name` → 允许  
3. 否则 → 拒绝  

**没有**调用 `CheckOrderService::getCheckOrderVisibleUsernames()`。

---

## 7. admin 与李营的权限执行路径差异

### admin（admin_id=1）

1. `serveContractAttachment` 登录校验通过  
2. `canAccessOrder` → `canEditOrder` → `OrderService::canManageAllOrders`：`aid === 1` 为真（`OrderService.php` L37–39）  
3. **直接放行**，不依赖团队、不依赖检查订单白名单  

结果：可预览全部绑定订单的合同附件（在文件存在前提下）。

### 李营（admin_id=395）

1. 登录校验通过  
2. `canManageAllOrders`：`aid≠1`，username≠admin，`group_id=19`∉{13,15} → 假  
3. 非负责人/创建人/协同人时，`canEditOrder` 假  
4. 进入同团队分支：比较 `order.team_name` 与李营 `team_name=超越队`  

| 订单负责人 | 负责人团队（本地库） | 同团队分支 | 结果 |
|---|---|---|---|
| 杨青青 | 超越队 | 相等 | **允许** |
| 张杰 | 步步高 | 不等 | **拒绝** → 返回「无权限访问该合同附件」 |

李营虽在检查订单跨团队名单 `[1,395,391,405,407]` 中，**附件接口完全未读取该名单**。

---

## 8. 同团队允许、跨团队拒绝的实际原因

**允许同团队（杨青青）的分支**：`canAccessOrder` L1143–1150 团队名字符串相等。  
**拒绝跨团队（张杰）的分支**：上述条件失败后 L1152 `return false`，再由 `resolveAccessibleFile` L1032–1033 返回错误文案。

**根本原因（STATIC，证据充分）**：合同附件读取权限**未复用**检查订单数据权限；仅「全量管理/负责人等编辑权 + 同团队」。

本地库杨青青/张杰订单**无可用合同附件样本**（见 §18），正式机该现象采信业务反馈（`NOT TESTED` 正式复现）。

---

## 9. 范文清、李鹏、乔亚锋的现有权限分析

本地只读员工画像（`PASS` 查询）：

| admin_id | 姓名 | group_id | team_name | 检查订单跨团队 |
|---|---|---|---|---|
| 391 | 范文清 | 22 | 自营工厂 | 是 |
| 405 | 李鹏 | 21 | 自营工厂 | 是 |
| 407 | 乔亚锋 | 23 | 综合支持团队 | 是 |

附件侧推演（`STATIC`）：

- 本人订单：若为 `pr_user/at_user/协同人` → `canEditOrder` 允许  
- 同 `team_name` 订单 → 同团队分支允许  
- **其他团队**（如步步高张杰）→ 与李营相同，**拒绝**  
- 三人都不满足 `canManageAllOrders`

因此三人与李营属于**同一类缺陷**，应用同一修复接入点。

---

## 10. 检查订单现有跨团队及团队权限分析

### 10.1 跨团队 5 人（不得改）

`CheckOrderService::getAllowedUsernames()` L735–741：

```php
[1, 395, 391, 405, 407]  // 不含叶诗龙 392
```

`CheckUserPermissionService::CROSS_TEAM_ADMIN_IDS` L22 同步同一份。

### 10.2 检查订单可见用户名（专用）

`getCheckOrderVisibleUsernames()` L751–795：

1. 先 `getAllowedUsernames()`（跨团队 / 17·18 本团队 / 普通本人）  
2. 若已是跨团队 5 人 → 直接返回  
3. 若 `group_id∈{17,18}` 且有团队 → 返回原结果（不读扩展表）  
4. 否则尝试 `CheckUserPermissionService::getEffectiveTeamUsernames()`（`check_order_team`）

### 10.3 列表真实查询口径

`CheckOrderService::search()` L76 + L194–196：

- 固定 `o.check_status = 2`  
- `pr_user IN $scopedUsers`（由可见用户名 + 可选团队/组织筛选收窄）

**单订单等价核心（去掉 UI 筛选后）**：

- 订单存在且 `check_status=2`  
- `trim(pr_user)` ∈ `getCheckOrderVisibleUsernames(adminContext)`

已有近似实现：`resolveOrderClientForFollow()` L882–895（跟进只读），证明项目已采用该口径做单订单校验。

### 10.4 检查客户 6 人（不得改）

`Client::canViewAllCheckClients()` 含 392 叶诗龙；与检查订单 5 人名单分离。附件修复**不得**改客户名单。

### 10.5 动态菜单节点

`CheckUserPermissionService::CHECK_ORDER_RULE_HREF = 'Client/checkOrder'`，本地 `auth_rule.id=344`（`PASS`）。正式 341 由动态解析，禁止写死。

---

## 11. 吴银霞动态团队授权兼容性分析

| 项 | 本地实况 |
|---|---|
| admin_id | 374 |
| group_id | 11（本人可见角色） |
| team | 疯狂蚂蚁 |
| `crm_check_user_permission` | `permission_key=check_order_team`, `is_enabled=1`（`PASS`） |

- **扩展开启**：`getCheckOrderVisibleUsernames` 返回本团队（含组织交集）用户名 → 新附件分支可覆盖「检查订单可见的本团队审核通过订单」  
- **扩展关闭**：回退 `getAllowedUsernames` → 仅本人；**新分支收回**  
- **同团队旧规则**：`canAccessOrder` 团队名相等仍可能允许同名团队订单（历史行为）；关闭扩展**不应**拆掉该旧分支（需求明确）  
- **禁止**在附件代码写死 374  

组织隔离：扩展用 org token 交集；旧同团队分支仅比 `team_name`（既有差异，本次不借机重构）。

---

## 12. 原有 17、18 角色兼容性分析

`resolveAllowedUsernamesBySpecialAdminIds`：`group_id∈{17,18}` 且有 `team_name` → 可见同团队用户名。

本地存在多名 17/18 员工（如职利杰/超越队、赵静/步步高）（`PASS`）。

若新增分支复用 `getCheckOrderVisibleUsernames`：

- 17/18 对本团队 `check_status=2` 订单：新分支与列表一致 → **兼容**  
- 其他团队：不在可见用户名中 → **不扩大**  
- 同团队非审核通过订单：仍可能走旧「同团队」分支（历史行为，保持）

---

## 13. 检查订单专用权限方法复用方案

| 方法 | 用途 | 附件是否直接够用 |
|---|---|---|
| `getAllowedUsernames()` | 跨团队/角色/本人基础范围 |  alone 不够：漏 `check_order_team` |
| `getCheckOrderVisibleUsernames()` | **检查订单专用完整可见用户名** | 应用作可见负责人集合 |
| `getEffectiveTeamUsernames()` | 仅动态本团队扩展 | 不可单独替代 |
| `groupHasCheckOrderRule()` | 扩展授权运行时菜单资格 | 已并入扩展生效链；特殊 5 人名单路径未再验菜单（与列表一致） |
| `resolveOrderClientForFollow()` | 单订单+跟进客户解析 | 副作用偏跟进，不宜直接当附件 API |
| `search()` | 完整列表 | **禁止**用于单附件（性能） |

**推荐**：在 `CheckOrderService` 新增轻量无列表方法（方案 C），内部调用 `getCheckOrderVisibleUsernames`，校验 `check_status=2` 与 `pr_user` 归属。

---

## 14. 方案 A / B / C 对比及最终推荐

### 方案 A：附件接口硬编码 `[1,395,391,405,407]`

- 优点：改动面极小  
- 缺点：与检查订单白名单双维护；**无法**覆盖吴银霞 `check_order_team`；无法覆盖 17/18 通过「检查订单可见」的一致性表述  
- **不推荐**

### 方案 B：在 `canAccessOrder` 内直接调用 `getCheckOrderVisibleUsernames` 判断

- 优点：与列表用户名口径一致；能兼容扩展与 17/18  
- 注意：必须同时要求 `check_status=2`；不能只判断用户名数组而忽略审核状态  
- 缺点：权限语义散落在附件 Service，缺少可单测的「单订单是否可检查」API；易与跟进侧口径漂移  

### 方案 C：新增 `canViewApprovedCheckOrder`（名称可按项目惯例微调）+ `canAccessOrder` 次级补充

- 优点：与 `resolveOrderClientForFollow` 同思想；单一真相；最小 SQL；便于回归  
- 缺点：约 2 个 PHP 文件  

### 最终推荐：**方案 C（首选），语义上等价落实方案 B 的口径**

伪代码：

```php
// CheckOrderService::canViewApprovedCheckOrder(array $adminContext, array $order): bool
// 1) check_status === 2
// 2) pr_user ∈ getCheckOrderVisibleUsernames($adminContext)

// OrderContractAttachmentService::canAccessOrder
// 1) 原有 canEditOrder / 同团队 → true（不动）
// 2) else if CheckOrderService::canViewApprovedCheckOrder(...) → true
// 3) else false
```

权限绑定：**真实订单检查资格**（服务端重算），**不**绑定 `source=check_order` 等前端参数。

---

## 15. 合同附件与订单归属验证机制

1. 请求带 `file_id` + `order_id`（可伪造）  
2. 服务端按 `order_id` 重载订单行  
3. `canAccessOrder` 鉴权  
4. `parseList(order.contract_attachments)` 遍历，**仅当 item.id === file_id** 才取该条 `storage_key`  
5. 路径由 `sanitizeStorageKey` + 私有根目录拼接；禁止客户端传物理路径  
6. 文件不存在 → 「附件文件不存在」；匹配失败 → 「附件不属于该订单」  
7. 未绑定订单的临时附件：仅上传者会话可访问（`resolveOwnPendingUpload`）

**结论**：归属校验健全；本次只需补「检查订单可见」读取分支，不必改归属算法。

---

## 16. 附件预览、下载及 PDF Range 请求分析

| 项 | 结论 | 证据 |
|---|---|---|
| 支持类型 | jpg/jpeg/png/pdf/doc/docx | `ALLOWED_EXT` L22 |
| 预览/下载入口 | **同一** `serveContractAttachment`；`disposition=inline\|attachment` | `buildServeUrl` / `Order.php` L6633 |
| PDF 预览方式 | 浏览器/内嵌 iframe 原生 PDF | `details.html` L1078–1080 |
| 原生下载/打印 | **有**（浏览器 PDF 阅读器能力）；服务端无法声称「绝对禁止下载」 | 产品说明 |
| 图片鉴权 | 与 PDF 相同 | `resolveAccessibleFile` |
| 独立下载接口 | **无**；`download_url` 亦指向同一方法 | L980–982 |
| HTTP Range | **未实现**（无 Range 分支；整文件 `readfile`） | `outputFile` L1163–1198 |
| 分段请求与鉴权 | 每次请求都会重新走登录 + `canAccessOrder` | `serveContractAttachment` |
| Content-Type / Disposition | PDF/图片按类型设置；doc/docx 强制 attachment | L1170–1195 |
| 缓存 | `Cache-Control: private, no-store` | L1196 |
| 关闭扩展后 | 下一次请求重算 `getEffectiveTeamUsernames`（请求内 static 缓存，**非跨请求 Redis**） | `CheckUserPermissionService` L27–28, L141–155 |

**独立下载接口**：无需另改；修 `canAccessOrder` 即同步预览与下载。

---

## 17. 新增权限与其他订单操作权限隔离方案

新增逻辑**仅**挂在 `canAccessOrder`（查看/预览/下载）。

**不得**改动：

- `canEditOrder`（上传/替换门槛）  
- 订单编辑/审核/删除/提交/撤回/导出/打印  
- 客户转移/删除/成交/跟进写删  

利润 ≥3000 合同必填：`PROFIT_THRESHOLD = 3000`（L16）保持不变。

---

## 18. 本地只读权限验证结果

| 场景 | 结果 | 说明 |
|---|---|---|
| DB=crmneimao、员工画像 | **PASS** | 见 §7/§9 |
| 杨青青=超越队、张杰=步步高 | **PASS** | 解释同队/跨队差异 |
| 李营同队/跨队附件推演 | **STATIC** | 逻辑必然；本地两人订单无附件样本 |
| 正式机李营预览张杰 | **NOT TESTED** | 禁连正式机；采信业务反馈 |
| 本地存在带附件审核订单 | **PASS** | 如 order 248/226，负责人非杨/张 |
| 吴银霞扩展开启记录 | **PASS** | is_enabled=1 |
| 实际 HTTP 附件输出 | **NOT TESTED** | 本阶段不发起登录会话请求 |
| 叶诗龙 gid=13 | **PASS** | 已具备 `canManageAllOrders`，原有附件权已很宽 |

---

## 19. 原有检查客户 6 人及检查订单 5 人权限保护方案

- **不修改** `Client::canViewAllCheckClients` 及检查客户相关名单  
- **不修改** `getAllowedUsernames` 中 `[1,395,391,405,407]`  
- 附件侧**只读调用** `getCheckOrderVisibleUsernames`，不改名单内容  
- 叶诗龙（392）：不在检查订单 5 人中；**不得**因检查客户全员权进入新附件分支的跨团队集合  

补充：叶诗龙 `group_id=13`，`canManageAllOrders` 已为真，其原有合同附件权已覆盖全量管理场景；本次新分支即使对其仅返回「本人」可见用户名，也不会削弱原有 `canEditOrder` 路径。

---

## 20. 此前撤销 3 人权限的保护方案

李燕慧(350)、拜云梦(375)、张二凤(387)：

- **不在**跨团队数组（本地核实 `PASS`）  
- 新分支依赖 `getCheckOrderVisibleUsernames` → 对其为「本人」或（若将来误开扩展）本团队，**不会**恢复跨团队  
- 禁止把 350/375/387 写回任何附件白名单  

---

## 21. 最近 MySQL 性能优化保护方案

基线 HEAD 已含连接数优化。附件修复约束：

| 禁止 | 原因 |
|---|---|
| Model 内 `new ControllerClient()` | 会拖入 Common 初始化 |
| 调用 `CheckOrderService::search()` 整表列表 | 重 SQL / 跟进批量 |
| 跨请求 Redis 缓存动态授权 | 关闭扩展后可能脏读 |
| 修改 `OrgWhereHelper` / `ClientFollowService` / `Common.php`（除非证明必须） | 与本次无关 |

允许：单次附件请求内调用 `getCheckOrderVisibleUsernames`（通常极少 SQL）；复用 `CheckUserPermissionService` 请求内缓存。

---

## 22. 预计修改文件及方法清单

| 序号 | 文件 | 方法 | 必要性 |
|---|---|---|---|
| 1 | `application/admin/service/CheckOrderService.php` | **新增** `canViewApprovedCheckOrder(array $adminContext, array $order): bool`（名称可微调） | 轻量单订单可见性，复用 `getCheckOrderVisibleUsernames` |
| 2 | `application/admin/service/OrderContractAttachmentService.php` | **修改** `canAccessOrder()` | 在原有逻辑失败后补充检查订单读取分支 |

**预计 2 个业务 PHP 文件**。优先不改 Controller / View / JS / DB / Common / OrgWhereHelper。

若追求极致单文件，可把判断内联进 `canAccessOrder`（仍建议抽 CheckOrderService，避免口径分叉）。

---

## 23. 第二阶段具体实施步骤（待确认后执行）

1. 在 `CheckOrderService` 新增无副作用单订单方法：校验 `check_status===2` 且 `pr_user` ∈ `getCheckOrderVisibleUsernames`  
2. 在 `canAccessOrder` 末尾 `return false` 前插入补充判断；构造 `adminContext` 用 session/`Admin::getMyInfo()`（与现有一致）  
3. **不改** `canEditOrder`、上传、删除、前端、数据库  
4. 本地用李营身份（或等价 mock context）对「超越队 / 步步高」审核通过订单推演/请求验证  
5. 回归：admin 全量、普通负责人、17/18 本团队、吴银霞开关、叶诗龙、撤销 3 人、未审核订单  
6. 确认未改动性能优化相关文件 diff  

---

## 24. 安全测试及权限回归测试方案

1. 未登录 → 未登录  
2. 普通员工伪造跨团队 `order_id`+`file_id` → 拒绝  
3. `file_id` 属于订单 A、`order_id` 为订单 B → 「附件不属于该订单」  
4. 未审核通过（`check_status≠2`）且非同队/非负责人 → 新分支拒绝  
5. 李营：同队杨青青允许；跨队张杰（审核通过且列表可见）修复后允许  
6. 吴银霞：关扩展后，新分支不再覆盖「仅因扩展可见」的范围；旧同队/本人权保留  
7. 350/375/387：跨团队仍拒  
8. 叶诗龙：不因本修复新增「检查客户式」跨团队附件逻辑；保留 `canManageAllOrders`  
9. 上传/删除/审核接口行为不变  
10. 关闭扩展后立即再请求附件应重鉴权（`no-store`）

---

## 25. 是否需要修改数据库

**不需要**。不改表结构、不改授权行、不改菜单节点数据。

---

## 26. 正式服务器部署建议

1. 仅发布上述 2 个 Service PHP  
2. 无需清 Redis、无需改 Nginx/PHP-FPM/MySQL  
3. 部署后用李营账号：检查订单 → 步步高张杰类订单 → 合同附件预览  
4. 同步验证同队杨青青、admin、普通员工负向用例  

---

## 27. 回滚方案

1. 还原 `CheckOrderService.php` / `OrderContractAttachmentService.php` 至发布前版本  
2. 无需数据回滚  
3. 回滚后权限回到「仅全量管理 + 编辑权 + 同团队」  

---

## 28. 潜在风险及未验证事项

| 风险/事项 | 级别 | 说明 |
|---|---|---|
| 本地无杨/张附件样本 | 中 | 正式机验证依赖第二阶段或补只读样本（禁止改生产附件） |
| 旧同团队分支跨组织同名团队偏宽 | 低 | 历史行为；新分支用可见用户名更严 |
| `Order::details` 本身缺少列表级鉴权 | 低 | 既有问题；本次不扩 scope 去改详情页 |
| 无 Range 时大 PDF 整包输出 | 低 | 既有；与权限无关 |
| 浏览器 PDF 可另存/打印 | 信息 | 不可宣称「只预览不可下载」 |
| 直接刷附件 URL | 可控 | 仍服务端重算可见范围，不信任 source 参数 |

---

## 29. 第一阶段文件修改范围及最终 Git 状态

| 项 | 状态 |
|---|---|
| 业务 PHP/HTML/JS/CSS | **未修改** |
| 数据库 | **未修改** |
| 正式服务器 | **未连接** |
| 新增 | `内贸CRM_检查订单合同附件跨团队预览权限分析报告.md` |
| HEAD | 仍为 `4693aed…` |
| 临时只读脚本 | 分析后删除，不纳入交付 |

---

## 附录 A：关键源码锚点速查

| 主题 | 路径 | 行号 |
|---|---|---|
| 错误文案 | `OrderContractAttachmentService.php` | 1032–1033 |
| canAccessOrder | 同上 | 1138–1152 |
| canEditOrder | 同上 | 1095–1127 |
| serve 入口 | `Order.php` | 6633–6655 |
| buildServeUrl | `OrderContractAttachmentService.php` | 997–1007 |
| 检查订单可见用户名 | `CheckOrderService.php` | 751–795 |
| 跨团队名单 | `CheckOrderService.php` | 735–741 |
| 列表 check_status/pr_user | `CheckOrderService.php` | 76, 194–196 |
| 单订单跟进先例 | `CheckOrderService.php` | 870–895 |
| canManageAllOrders | `OrderService.php` | 27–39 |
| 检查订单打开详情 | `check_order.html` | 1876–1885 |
| PDF iframe | `details.html` | 1078–1080 |
| CROSS_TEAM 常量 | `CheckUserPermissionService.php` | 22 |

---

## 附录 B：第二阶段就绪结论

**具备进入第二阶段实施条件**：根因已用源码定位；推荐最小改动 2 个 Service 文件；与检查订单权限及性能优化约束兼容。

等待确认后实施，本阶段停止。
