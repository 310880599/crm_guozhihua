# 内贸CRM——检查订单合同附件跨团队预览权限最小修复实施报告（第二阶段）

> 阶段：方案 C 最小范围代码修复及本地权限回归验证  
> 实施日期：2026-12-14  
> 基线提交：`4693aed1502213c01f2bd92559012954fb552e12`  
> 结论标签：`PASS` / `FAIL` / `STATIC` / `NOT TESTED`

---

## 1. 本次故障背景

正式服务器内贸 CRM：客户管理 → 检查订单 → 订单详情 → 合同附件预览。

- 超级管理员 admin 可预览全部合同附件。
- 李营可查看各团队合法检查订单，并可预览同属「超越队」的杨青青订单合同。
- 李营无法预览「步步高」张杰的订单合同附件，返回：

```json
{"code":0,"msg":"无权限访问该合同附件"}
```

根因接口：`Order/serveContractAttachment` → `OrderContractAttachmentService::resolveAccessibleFile()` → `canAccessOrder()`。

---

## 2. 当前实际工作区及 Git 基线

| 项 | 值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 分支 | `master`（跟踪 `github3/master`） |
| HEAD | `4693aed1502213c01f2bd92559012954fb552e12` |
| HEAD 说明 | 检查订单，解决李营和乔亚峰检查订单报错，连接数过多的问题 |
| 本地库 | `crmneimao` |
| 实施前业务改动 | 无（仅有第一阶段分析报告未跟踪） |

实施前已重新核实工作区与 Git 状态，未覆盖用户已有修改，未恢复旧版业务代码。

---

## 3. 第一阶段确认的根本原因

`canAccessOrder()` 原先仅判断：

1. `canEditOrder()`（全量管理 / 负责人 / 创建人 / 协同人）
2. 同 `team_name` 只读

**未复用**检查订单数据查看权限 `CheckOrderService::getCheckOrderVisibleUsernames()`。

因此李营等跨团队特殊员工虽有检查订单列表权限，附件接口仍按团队字符串拒绝跨团队附件。

证据（第一阶段）：`OrderContractAttachmentService.php` 原 L1138–1152；错误文案原 L1032–1033。

---

## 4. 实际采用的方案 C

**保留原有合同附件合法访问权限，再增加检查订单合法查看权限作为补充读取分支。**

- 复用 `getCheckOrderVisibleUsernames()`
- 不新增合同附件硬编码白名单
- 不把特殊员工设为超级管理员
- 不删除原有权限判断
- 只增加读取能力，不增加任何合同/订单写入权限

---

## 5. 修改文件及具体代码行号

| 序号 | 文件 | 变更 | 行号（实施后） |
|---|---|---|---|
| 1 | `application/admin/service/CheckOrderService.php` | **新增** `canViewApprovedCheckOrder()` | **L735–806** |
| 2 | `application/admin/service/OrderContractAttachmentService.php` | **修改** `canAccessOrder()` 补充读取分支 | **L1138–1173** |
| 3 | `application/admin/service/CheckUserPermissionService.php` | **新增**公共包装 `groupHasCheckOrderMenuAccess()` | **L571–574** |

### 为何超出原预计 2 个文件

`groupHasCheckOrderRule()` / `getCheckOrderRuleId()` 均为 **private**，且无其他公共入口可安全判断 `Client/checkOrder` 动态菜单资格。

若在 `CheckOrderService` 内复制 `auth_rule` 动态解析逻辑，会形成双份权限规则，降低安全性。

按提示词要求：**不得为坚持只改 2 个文件而复制权限规则**。因此新增极小公共方法包装已有私有实现，不写死 344/341，不改变原私有算法。

`git diff --stat`：3 files, +111 / -2。

---

## 6. 新增单订单检查权限方法

**方法名**：`CheckOrderService::canViewApprovedCheckOrder(array $adminContext, array $order): bool`  
**位置**：`application/admin/service/CheckOrderService.php` **L735–806**  
**调用方式**：实例方法（与同文件 `getCheckOrderVisibleUsernames` 一致）

判断顺序：

1. 以 Session `aid` 与上下文 `admin_id` 一致性为准，拒绝伪造身份
2. 数据库实时读取员工：`admin_id/username/group_id/team_name/org/is_open`
3. 账号必须存在且 `is_open=1`
4. `groupHasCheckOrderMenuAccess(group_id)` 校验检查订单菜单资格
5. `check_status` 仅接受整型 `2` 或字符串 `'2'`（`in_array(..., true)`）
6. `trim(pr_user)` ∈ `getCheckOrderVisibleUsernames(可信上下文)`
7. 可见用户名为空 → **false**（绝不解释为全员）
8. 任意异常 → **false**（安全降级）

**不负责**：附件输出、订单修改、跟进查询、列表统计；**不调用** `search()`。

---

## 7. 原有与新增合同附件权限判断对比

| 步骤 | 修复前 | 修复后 |
|---|---|---|
| 1 | `canEditOrder` | 不变 |
| 2 | 同团队 `team_name` 相等 | 不变 |
| 3 | `return false` | **新增** `canViewApprovedCheckOrder` |
| 4 | — | 仍失败则 `return false` |

`canAccessOrder` 无「团队为空提前 return false」的硬阻断；同团队不匹配后落入新增分支，位置正确（**L1152–1172**）。

---

## 8. 员工身份及有效菜单资格校验

| 校验项 | 实现 | 结果 |
|---|---|---|
| 可信 Session `aid` | 与上下文 admin_id 必须一致 | **PASS**（伪造 admin_id 被拒） |
| Session username 一致性 | 非空且须匹配库中 username | **PASS** |
| 员工存在 / 启用 | DB 实时查 `is_open` | **STATIC + PASS** |
| 检查订单菜单资格 | `groupHasCheckOrderMenuAccess` | **PASS**（李营等角色具备） |

客户端提交的 `source=check_order` / 姓名 / 团队等参数**不参与**鉴权。

---

## 9. 动态菜单节点兼容方案

- 路由常量：`CheckUserPermissionService::CHECK_ORDER_RULE_HREF = 'Client/checkOrder'`
- 节点 ID：`getCheckOrderRuleId()` 按 `href` 动态解析
- 本地实测节点：**344**（**PASS**）
- 正式环境 **341** 及其他合法 ID：由同一动态逻辑兼容（**STATIC**）
- **禁止**写死 344/341；新增代码中无固定节点兜底值（**PASS** 静态检查）

模拟正式 341 / 菜单缺失 / 重复路由：沿用既有 `resolveUniqueCheckOrderRuleId` 行为——无效或重复返回 0 → 菜单资格 false → 新增读取分支拒绝（**STATIC**；未改 auth_rule 业务数据）。

---

## 10. 原有 5 人跨团队权限保护结果

名单仍为：`[1, 395, 391, 405, 407]`（`getAllowedUsernames` **L819**；`CROSS_TEAM_ADMIN_IDS` 同步）。

- **未**新增附件专用白名单
- **未**增减人员
- 李营/范文清/李鹏/乔亚锋对张杰（步步高，order_id=152，`check_status=2`）：`canView`/`canAccess` 均为 true（**PASS**）

---

## 11. 原有 17、18 角色兼容结果

本地样本：罗亭（追光者，group 17/18）。

- 本团队审核通过订单：`canView`/`canAccess` = true（**PASS**）
- 其他团队且无原有合法权限：`canView`/`canAccess` = false（**PASS**）
- 未通过新增分支扩大至其他团队（**PASS**）

---

## 12. 吴银霞动态授权兼容结果

| 项 | 结果 |
|---|---|
| admin_id | 374 |
| 当前扩展 | `getEffectiveTeamUsernames(374)` 返回本团队用户名（count=8，只读查询，**未写库**） |
| 扩展开启后本团队同事订单 | `canView`/`canAccess` = true（**PASS**） |
| 跨团队张杰 | 新增分支拒绝（**PASS**） |
| 未写死 374 | **PASS**（STATIC） |

关闭扩展的完整开关切换：本次**未改** `crm_check_user_permission` 真实记录；关闭后可见范围回退逻辑沿用既有 `getCheckOrderVisibleUsernames`（**STATIC**，与列表一致）。

---

## 13. 吴银霞关闭授权后原有同团队合同权限保留说明

`canAccessOrder` **保留**同团队只读分支（**L1143–1150**）。

关闭 `check_order_team` 后：

- 仅因扩展获得的检查订单读取能力收回（新分支依赖 `getCheckOrderVisibleUsernames`）
- 若订单 `team_name` 与吴银霞相同，仍可通过**原有**同团队规则读取——这是历史合法行为，**刻意保留**

实测同团队同事订单 `canAccess=true`（即使也命中扩展）（**PASS**）。

---

## 14. 叶诗龙原有合同读取权限保留说明

- 叶诗龙（392）**不在**检查订单 5 人名单（**PASS**）
- `group_id=13` → `OrderService::canManageAllOrders()` = true
- 对张杰订单：`canAccessOrder` 经 **原有** `canEditOrder` 放行（**PASS**）
- **未**因检查客户全员权限赋予检查订单跨团队新名单
- **未**收回其原有全量管理合同读取权

---

## 15. 此前撤销 3 人特殊权限保护结果

李燕慧(350)、拜云梦(375)、张二凤(387)：

- 不在跨团队名单（**PASS**）
- 对跨团队张杰：`canViewApprovedCheckOrder` = false（**PASS**）
- 未通过附件分支间接恢复跨团队特殊权限

---

## 16. 附件归属及私有文件访问安全验证

`resolveAccessibleFile()` 流程**完整保留**：

1. 服务端按 `order_id` 校验订单行  
2. `canAccessOrder`  
3. `parseList(contract_attachments)` 按 `file_id` 精确匹配  
4. `storage_key` → 私有目录绝对路径  
5. 文件存在性校验  

本地交叉测试：订单 248 的 `file_id` + 张杰订单 152 → 返回「附件不属于该订单」（**PASS**）。

临时未绑定附件仍仅上传者可访问（**STATIC**，未改 `resolveOwnPendingUpload`）。

---

## 17. canAccessOrder 全部调用点分析

全项目 PHP 搜索结果：

| 位置 | 用途 |
|---|---|
| `OrderContractAttachmentService.php` L1032 | `resolveAccessibleFile` 读取鉴权 |
| `OrderContractAttachmentService.php` L1138 | 方法定义 |

**仅用于附件预览/下载读取路径。**

上传入口 `Order::uploadContractAttachment` 使用 **`canEditOrder`**，不经过 `canAccessOrder`（**PASS**）。

因此新增只读分支**不会**授予上传/删除/替换权限。

---

## 18. canEditOrder 及合同写操作权限保护

- `canEditOrder()` **未修改**（`git diff` 仅触及 `canAccessOrder` 注释与补充分支）（**PASS**）
- 未将李营等加入 `canManageAllOrders`
- 未增加订单编辑/审核/删除等权限
- 利润 ≥3000 合同必填阈值不变（`PROFIT_THRESHOLD = 3000`）

李营对张杰订单：`canEditOrder=false` 且 `canAccess=true`（**PASS**）——只读与写权限已隔离。

---

## 19. PDF 预览、下载及浏览器打印能力说明

- 预览/下载仍同一入口：`Order/serveContractAttachment`（`disposition=inline|attachment`）
- Content-Type / Disposition / Cache-Control: private, no-store 未改（**STATIC**）
- 未新增 Range、批量下载、public 静态地址
- 浏览器原生 PDF 阅读器仍可能另存/打印；关闭扩展只能阻止**后续**非法请求，不能收回已显示内容

本地真实浏览器 PDF 打开：受限于本地杨青青无审核订单、张杰订单无附件文件样本 → **NOT TESTED**（权限方法与归属已 PASS；正式机需业务验收预览）。

---

## 20. 本地功能测试结果

| 场景 | 结果 | 说明 |
|---|---|---|
| DB=crmneimao | **PASS** | |
| 带附件审核订单样本 | **PASS** | order_id=248（郭志华） |
| 张杰审核通过订单 | **PASS** | order_id=152，team=步步高（无合同附件文件，权限用订单行验证） |
| 杨青青审核通过订单 | **NOT TESTED** | 本地无 `pr_user=杨青青` 且 `check_status=2` 订单 |
| 李营等同团队附件 | **PASS** | 用各自 team 下审核通过订单代替杨青青样本 |
| 真实 HTTP 会话浏览器预览 | **NOT TESTED** | 本次以 PHP 服务层 Session Mock 验证鉴权 |

---

## 21. 权限回归测试矩阵

### A. 超级管理员 — **PASS**

- admin 可访问样本合同订单 248
- admin 可访问未审核订单（原有 manage-all）
- 写权限路径未改（STATIC）

### B. 跨团队特殊员工 — **PASS**

李营/范文清/李鹏/乔亚锋：

1. 跨团队张杰：canView/canAccess true  
2. 同团队审核通过：true  
3. 未审核：canView false  
4. 对张杰无 edit 权  
5. 错误归属 file_id：拒绝  

菜单资格取消的模拟：依赖 `groupHasCheckOrderMenuAccess` 返回 false 路径（**STATIC**，未改 auth_group）。

### C. 17/18 角色 — **PASS**（见 §11）

### D. 吴银霞动态授权 — 部分 **PASS** / 部分 **STATIC**

| 子项 | 结果 |
|---|---|
| 扩展当前开启可读本团队 | **PASS** |
| 开启后跨团队拒绝 | **PASS** |
| 同团队历史规则保留 | **PASS** |
| 真实关闭/再开启写库切换 | **NOT TESTED**（禁止改授权记录；逻辑 STATIC） |
| 不同组织同名团队扩展隔离 | **STATIC**（扩展侧 org token 交集，未改） |
| 账号停用 | **STATIC**（`is_open!=1` → false） |
| 无需重新登录 | **STATIC**（每请求重算，无 Redis 长期缓存授权） |

### E. 其他员工 — **PASS**

- 叶诗龙：保留 manage-all；不在检查订单 5 人名单  
- 撤销 3 人：无跨团队 canView  
- 普通员工：跨团队 canView/canAccess false  

### F. 附件访问安全 — **PASS** / **STATIC**

| 子项 | 结果 |
|---|---|
| 无 Session | **PASS** |
| 伪造 admin_id | **PASS** |
| check_status≠2 | **PASS** |
| 空 pr_user | **PASS** |
| 订单/附件交叉 | **PASS** |
| 未登录 HTTP | **NOT TESTED**（控制器仍校验 aid，STATIC） |
| 非法路径 | **STATIC**（sanitize 未改） |

### G. 节点兼容 — **PASS** / **STATIC**

- 本地 344：**PASS**  
- 正式 341 及其他：动态解析 **STATIC**  
- 无固定兜底 ID：**PASS**

---

## 22. 检查订单性能回归结果

| 账号 | limit | 结果 |
|---|---|---|
| admin(1) | 20/50/100 | **PASS**：count=152；金额/利润/询盘/成单率一致；耗时约 65–118ms |
| 李营(395) | — | CLI 跟进批量 `model('Client')` 解析到 `app\model\Client` 失败（**既有 CLI 引导问题**，非本次引入） |
| 乔亚锋(407) | — | 同上未在 CLI 完整跑通 |

保护证据（**PASS**）：

- `git diff` 对 `CheckOrderService.php` **仅新增** `canViewApprovedCheckOrder`（+80 行），**未改** `search()` / 聚合 / 分页
- 未在 Model 内 new Controller
- 单附件权限不调用 `search()`
- 李营 `canViewApprovedCheckOrder` 热路径约 **3.5ms**（**PASS**；不含文件传输）

建议正式/本地 Web 环境再点一次检查订单列表做冒烟（HTTP 下 module=admin，跟进路径正常）。

---

## 23. PHP 语法检查结果

```text
php -l application/admin/service/CheckOrderService.php          → No syntax errors
php -l application/admin/service/OrderContractAttachmentService.php → No syntax errors
php -l application/admin/service/CheckUserPermissionService.php → No syntax errors
git diff --check → 通过
```

**PASS**

---

## 24. 是否修改数据库

**否。** 未改表结构、auth_rule、auth_group、admin、授权记录、合同附件数据。

---

## 25. 是否修改前端代码

**否。** 未改检查订单页、订单详情页、公共 JS/CSS。

---

## 26. 是否影响此前 MySQL 性能优化

**否（STATIC + 部分 PASS）。**

- 未回滚连接数优化相关逻辑
- 未恢复 Model 内 Controller 实例化
- 列表 `search()` 未改
- 单订单权限为轻量查询 + 复用请求内权限缓存

---

## 27. 已知历史问题及尚未验证事项

### 历史问题（本次明确未修）

1. `Order::details()` 缺少完整列表级对象访问控制  
2. 原有合同同团队只读主要比较 `team_name`，可能存在不同组织同名团队偏宽  

二者**不得**描述为已修复。合同附件鉴权通过 ≠ 订单详情权限体系已完善。

### 尚未验证

| 事项 | 标签 |
|---|---|
| 正式服务器李营预览张杰真实 PDF | **NOT TESTED** |
| 本地杨青青同团队真实附件预览 | **NOT TESTED**（无样本） |
| 吴银霞真实开关写库往返 | **NOT TESTED** |
| 浏览器端 PDF iframe 端到端 | **NOT TESTED** |
| 李营/乔亚锋 CLI 列表完整性能 | **NOT TESTED**（CLI model 路径）；Web 冒烟建议用户验收 |

---

## 28. 正式服务器部署文件清单

按实际上传顺序：

1. `application/admin/service/CheckUserPermissionService.php`（先：公共菜单资格方法）
2. `application/admin/service/CheckOrderService.php`（新增单订单方法）
3. `application/admin/service/OrderContractAttachmentService.php`（依赖上两者）

部署前备份旧文件。无需 SQL、无需清 Redis、无需重启 MySQL。若有 OPcache，按宝塔 PHP 7.4 惯例重载/清理。

建议低峰部署，避免新旧混用窗口。

---

## 29. 正式服务器验收步骤

1. admin 预览原有合同附件  
2. 李营预览杨青青同团队合同  
3. 李营预览张杰跨团队合法订单合同（核心）  
4. 范文清 / 李鹏 / 乔亚锋 各验证一笔跨团队合法订单合同  
5. 普通员工抽查：无额外附件权  
6. 抽查上传/编辑/审核无变化  
7. 吴银霞：扩展开/关与本团队附件读取联动（可选）  
8. 检查订单列表打开正常、无 1040  
9. 确认 350/375/387 未恢复跨团队特殊权  

只做必要业务验证，不做并发压测。

---

## 30. 回滚方案

- 基线：`4693aed1502213c01f2bd92559012954fb552e12`
- 仅恢复上述 **3** 个 Service 文件至发布前版本
- 无需数据回滚
- **不得**回滚员工级权限、动态菜单修复、MySQL 性能优化等既有成果

---

## 31. 最终 Git 工作区状态

| 项 | 状态 |
|---|---|
| HEAD | 仍为 `4693aed…`（**未提交、未推送**） |
| 已修改 | 上述 3 个业务 PHP |
| 未跟踪 | 第一阶段分析报告 + 本实施报告 |
| 临时测试脚本 | 已删除 |
| 数据库 / 前端 / 正式机 | 未改 / 未连 |

---

## 附录：本地权限脚本摘要

隔离 Session Mock + 只读 DB 查询，共 **65 PASS / 0 FAIL**（服务层鉴权）。

关键热数据：

- 李营 → 张杰 order 152：canView=1, canAccess=1  
- 范文清/李鹏/乔亚锋：同上  
- 交叉 file_id：附件不属于该订单  
- 单次 canView 热路径 ≈ 3.5ms  

---

**第二阶段结论**：方案 C 已落地；跨团队检查订单合法附件读取已接通；原有读写权限隔离与性能优化约束得到遵守。具备在备份后向正式服务器上传 3 个 Service 文件并由业务方验收的条件。建议正式部署前置条件：完成文件备份；优先验证李营→张杰合同预览。
