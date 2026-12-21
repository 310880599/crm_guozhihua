# 内贸CRM 电话号码脱敏第二阶段三个遗留问题最小修复与回归测试报告

- **实施日期**：2026-12-18
- **工作区路径**：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`
- **Git 分支 / HEAD**：`master` / `66ea3181b6d6f0eb210b35a2002524e4c59e3c71`
- **任务性质**：针对只读复核报告确认的 5 项 P2 问题实施最小必要修复与补充回归测试（不改原 19 项业务规则、不改其他 18 个业务文件、不改数据库结构与真实号码、不改 Redis Lua/Worker/900s TTL、不提交/推送/部署）
- **敏感信息声明**：本报告不含任何真实客户电话号码、账号密码、Redis 密码或 Session Token；测试示例与临时夹具均采用虚构号码（如 `19900001111` / `19900002222` / `19900003333`）并在事务内完全回滚。

---

## 1. 执行摘要

本次严格依据第 4 份报告（《内贸CRM_电话号码脱敏第二阶段三个遗留问题只读复核报告.md》），仅对允许修改的 **2 个业务文件**（`application/admin/controller/HistoryOrder.php` 与 `application/admin/view/history_order/add.html`）实施最小必要修复，并新建独立回归测试脚本 `runtime/phone_privacy_phase2_v2_test.php` 完成 **T01–T14 共 14 项**真实控制器行为及真实 Redis / `conflict_worker.php` 集成验证：

- **业务文件改动范围**：新增业务文件 `0` 个，修改业务文件 `2` 个（位于原第二阶段 20 个业务文件集合内，其余 18 个业务文件零改动）。
- **5 项 P2 风险处理**：`P2-1`、`P2-2`、`P2-3`、`P2-4`、`P2-5` 全部完成最小修复或独立集成验证补齐。
- **T01–T14 回归结果**：**14 PASS / 0 FAIL / 0 BLOCKED / 0 NOT VERIFIED / 0 N/A**。
- **原测试保留情况**：原 62 项测试脚本及结果（61 PASS / 1 FAIL）、原 41 项增量测试脚本及结果（41 PASS / 0 FAIL）以及原 4 份报告均原样保留、零修改。
- **数据库完整性**：5 张核心表修复与测试前后 PHP 流式无截断 SHA-256 **100% 一致**，含 `*` 数为 `0`。
- **代码质量检查**：PHP 7.4 语法检查（`php -l`）全部通过，`git diff --check` 退出码为 `0`。
- **结论**：**具备本地真实账号人工验收条件**；**尚不具备正式上线条件**（原 56 项真实登录态 HTTP/浏览器端到端验收仍待真实账号人工执行）。

---

## 2. 项目身份与 Git 状态

| 核查项 | 实际结果 | 核实依据 |
|---|---|---|
| 工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | 工作区路径核验 |
| Git 分支 | `master` | `git branch --show-current` |
| Git HEAD | `66ea3181b6d6f0eb210b35a2002524e4c59e3c71` | `git rev-parse HEAD` |
| 项目身份 | **豫工机械内贸版 CRM**（非外贸版） | `config/database.php` 本地库 `crmneimao`、`config/cache.php` 前缀 `crm_in_` |
| 实施前工作区差异 | 与上次复核完全一致（1 新增 + 19 修改业务文件 + 4 份未跟踪报告） | `git status --short` |
| Git 写操作 | 未执行 `reset`/`checkout`/`restore`/`clean`/`add`/`commit`/`push` | 严格遵守纪律 |

---

## 3. 原 4 份报告读取情况

以下 4 份前置报告均已**完整读取**且**未做任何修改**：

1. `内贸CRM_客户及订单电话号码脱敏与查看权限专项分析报告.md`
2. `内贸CRM_客户及订单电话号码脱敏与查看权限实施报告.md`
3. `内贸CRM_客户及订单电话号码脱敏第二阶段补充安全审计与修复报告.md`
4. `内贸CRM_电话号码脱敏第二阶段三个遗留问题只读复核报告.md`（本次最小修复核心依据，重点逐章落实第 4–10 章要求）

---

## 4. 5 项 P2 问题的实际处理结果

| 编号 | 原问题描述 | 本次实际处理方式 | 验证结果 | 当前状态 |
|---|---|---|---|---|
| **P2-1** | `HistoryOrder::add()` POST 仅在 `client_phone` 为空或含 `*` 时校验来源订单权限，且存在先判空号后判权限的存在性文案差异 | 在 `HistoryOrder.php` 中改为只要 `$fromOrderId > 0`，无论提交号码形态为何，均在 InnoDB 事务锁（`SELECT ... FOR UPDATE`）内无条件校验 `loadOrderOwnerRow()` 与 `canAccessSourceOrder()`，统一返回 `'来源订单不存在或无权限关联'`；无完整号码权限时强制以来源订单真实 `contact` 为准并锁定原负责人（同时拦截 `pr_user_id`/`pr_user` 隐藏域篡改） | `T01`–`T05` 全部 **PASS** | **已修复** |
| **P2-2** | `HistoryOrder::add()` GET 仅读 `order_id`、POST 优先 `from_order_id` 回退 `order_id`，不同值冲突不报错，非法非空参数可能因 `/d` 静默降级为普通新增；原 `B02` 口径偏差 | 新增私有方法 `resolveSourceOrderIdParam()` 与 `parseSingleSourceOrderId()` 统一供 GET/POST 调用：兼容 `from_order_id` 与 `order_id`、兼容空/`0`/未生草稿、冲突拒绝、负数/数组/非数字/小数拒绝不降级；并在本报告第 16 章修正 `B02` 口径 | `T07`–`T09` 全部 **PASS** | **已修复** |
| **P2-3** | 受保护来源订单原负责人已停用（`is_open=0`）时，`history_order/add.html` 禁用下拉框无匹配项且带 `lay-verify="required"` | GET 补查 `resolveValidResponsibleAdmin($lockedPrUserId, false)` 赋值 `lockedPrUserIsOpen`；`add.html` 在锁定分支动态通过 `.text()` 安全补插一条带 `（已停用）` 标注的仅展示 `<option>`、回填隐藏域并仅对禁用态移除 `lay-verify`；不改动 `getResponsibleUsers()` 与普通新增必填校验 | `T06` **PASS**（注：真实浏览器 Layui DOM 交互仍列人工验收确认） | **已修复（待浏览器人工复核）** |
| **P2-4** | 原 62 项测试 `C01-conflict-owner` 硬编码 `$ttl <= 360` 导致 61 PASS / 1 FAIL，且缺乏真实 Worker 跨阶段 TTL 实测 | 保持 `CONFLICT_OWNER_TTL = 900` 与 `conflict_worker.php` 及原 62 项脚本原样不变；在独立脚本 `runtime/phone_privacy_phase2_v2_test.php` 中新增 `C01-v2`（`T10`）及真实 Worker 端到端生命周期测试（`T12`、`T13`）与 `owner` 过期边界测试（`T14`） | `T10`–`T14` 全部 **PASS** | **已补齐独立验证** |
| **P2-5** | 原 41 项增量测试中控制器安全路径过度依赖 `strpos` 源码匹配与单点反射 | 新建 `runtime/phone_privacy_phase2_v2_test.php`，直接实例化并调用真实控制器方法 `HistoryOrder::add()`（GET/POST）、`HistoryOrder::getResponsibleUsers()`、`Client::conflict()`、`Client::getConflictResult()` 及真实 `conflict_worker.php` 子进程，不以 `strpos` 替代控制器行为断言 | `T01`–`T14` 全部 **PASS** | **已补齐集成覆盖** |

---

## 5. 实际修改文件及代码行号

本次严格遵守最小改动原则，仅修改允许的 **2 个业务文件**：

1. **`application/admin/controller/HistoryOrder.php`**
   - **第 130–250 行**：`add()` POST 统一调用 `resolveSourceOrderIdParam()`；`$fromOrderId > 0` 时开启事务并对 `crm_client_order` 加 `lock(true)` 行锁；无条件执行 `loadOrderOwnerRow()` 与 `canAccessSourceOrder()` 并返回统一模糊拒绝文案；按 `canViewFullOrderPhone()` 严格分流有权限/无权限来源订单号码还原与负责人锁定（新增对隐藏域 `pr_user` 篡改的拦截）；保证所有异常及错误返回均执行 `Db::rollback()`。
   - **第 255–293 行**：`add()` GET 统一调用 `resolveSourceOrderIdParam()`；参数非法/冲突或来源订单不存在/无权限时通过 `$this->error(...)` 直接拒绝（不再静默降级为 `$fromOrderId = 0`）；受保护来源订单下调用 `resolveValidResponsibleAdmin($lockedPrUserId, false)` 获取真实用户名与 `lockedPrUserIsOpen` 赋值给模板。
   - **第 940–996 行**：新增私有辅助方法 `resolveSourceOrderIdParam()` 与 `parseSingleSourceOrderId($raw)`。
2. **`application/admin/view/history_order/add.html`**
   - **第 147 行**：接收服务端模板变量 `lockedPrUserIsOpen`。
   - **第 238–260 行**：在 `loadPrUserOptions()` 受保护锁定分支中，使用 `.filter()` 安全匹配选项；当原负责人不在启用名单（已停用）时，使用 `$('<option></option>').val(...).text(...).attr(...)` 安全文本赋值补充一条带 `（已停用）` 标注的展示项；同步写入 `#pr_user_id`/`#pr_user`（保留真实用户名，不含标注文字）；仅对禁用态移除 `lay-verify` 并保持 `disabled`。
   - **第 309–312 行**：在异步加载负责人列表前即预先同步受保护锁定态的禁用状态与隐藏字段，防止弱网快点竞态。

---

## 6. 修改前后关键逻辑对比

| 维度 | 修改前 | 修改后 |
|---|---|---|
| **POST 来源订单校验触发条件** | 仅 `containsMaskedPhone \|\| === ''` 时才校验来源订单；提交 11 位纯数字时完全跳过 | 只要 `$fromOrderId > 0`，无论 `client_phone` 为空、含 `*`、完整号或异常值，一律先加行锁并校验存在性与 `canAccessSourceOrder()` |
| **无权限/空号/不存在订单错误提示** | 先判 `empty \|\| contact===''` 再判权限，存在文案差异（轻微存在性探测） | 统一先判 `empty($fromOrder) \|\| !$this->canAccessSourceOrder(...)`，统一返回 `'来源订单不存在或无权限关联'` |
| **无完整号码权限提交自填完整号** | 跳过 `$usedProtectedFromOrder` 保护分支，可能落入普通新增路径 | 不信任前端 `client_phone`，统一以来源订单真实 `contact` 为准并强制锁定原负责人，拒绝 `pr_user_id`/`pr_user` 篡改 |
| **GET 来源订单参数与无权处理** | 仅读 `order_id/d`，忽略 `from_order_id`；无权或不存在时静默置 `$fromOrderId = 0` | 复用 `resolveSourceOrderIdParam()` 同时兼容 `from_order_id` 与 `order_id`；非法/冲突/无权/不存在直接 `$this->error(...)` 拒绝 |
| **参数冲突与非法值** | GET/POST 优先级相反且冲突不报错；负数/数组/非数字经 `/d` 静默变 `0` 降级普通新增 | 正整数冲突返回 `'来源订单参数冲突'`；负数/数组/非数字/小数返回 `'来源订单参数非法'`，严禁静默降级 |
| **停用原负责人前端展示** | `getResponsibleUsers()` 仅返 `is_open=1`，禁用下拉无匹配项，可能被 `lay-verify="required"` 误拦截 | 锁定态动态安全补插 `（已停用）` 展示项并移除禁用下拉 `lay-verify`，隐藏域回填真实用户名且不污染普通下拉名单 |

---

## 7. 来源订单参数兼容规则

由 `HistoryOrder::resolveSourceOrderIdParam()` 与 `parseSingleSourceOrderId($raw)` 统一保障（GET 与 POST 完全一致）：

1. **均缺失、为空字符串 `''` 或 `'0'`**：返回 `ok=true, order_id=0`，走原有普通新增历史订单逻辑（完全兼容 `history_order/index.html` 无参入口与 `order/add.html` 未生成草稿时的 `?order_id=` 空参数）。
2. **仅提供一个合法正整数**（正则 `/^[1-9]\d*$/` 且无整数溢出）：使用该来源订单 ID。
3. **两个参数均为相同合法正整数**：正常兼容，使用该来源订单 ID。
4. **两个参数均为合法正整数但值不同**：明确拒绝（GET 返回错误页，POST 返回 `code=-200`），文案 `'来源订单参数冲突'`，不静默择一。
5. **任一参数为负数、数组、布尔/对象、小数、含非数字字符（如 `-1`、`abc`、`1.5`、`12abc`、`order_id[]=1`）**：明确拒绝（`'来源订单参数非法'`），绝不因强制类型转换静默进入普通新增路径。

---

## 8. 有权限与无权限来源订单的号码保存规则

| 场景 | 权限条件 | 号码处理规则 | 负责人处理规则 |
|---|---|---|---|
| **无来源订单（普通新增）** | `$fromOrderId === 0` | 完全保留原有普通新增 11 位校验及客户归属/协同人校验 | 完全保留原有默认当前员工及 `resolveValidResponsibleAdmin($id, true)` 启用员工校验 |
| **有完整号码权限的来源订单** | `canAccessSourceOrder() === true` 且 `canViewFullOrderPhone() === true` | 提交合法完整 11 位号码时沿用用户提交号码（**不要求来源订单 `contact` 非空，完整保护本人空号码草稿手工补录场景**）；提交空号或含 `*` 脱敏号时要求来源订单 `contact` 非空并还原真实号码 | 保留原有客户归属/协同人校验及合法启用负责人选择规则 |
| **无完整号码权限的来源订单** | `canAccessSourceOrder() === true` 且 `canViewFullOrderPhone() === false` | 不信任前端提交的 `client_phone`（无论空、星号或自填完整号），统一以来源订单真实 `contact` 为准（为空则拒绝）；落库恒为真实 11 位号，绝不写入 `*`；不向前端回显真号，不提供号码匹配探测 | 强制锁定来源订单原负责人（允许原负责人已停用，通过 `resolveValidResponsibleAdmin($sourceOwnerId, false)` 核验真实身份）；提交篡改 `pr_user_id` 或 `pr_user` 均直接拒绝（`code=-200`） |
| **不存在/已删除/无权访问的来源订单** | `empty($fromOrder) \|\| !canAccessSourceOrder()` | GET 与 POST 均直接拒绝，统一提示 `'来源订单不存在或无权限关联'`，零号码及存在性泄露 | 不进入保存流程 |

---

## 9. 停用负责人前端处理

在 `application/admin/view/history_order/add.html` 中仅针对受保护锁定分支（`!canEditHistoryPhone && fromOrderId > 0 && parseInt(lockedPrUserId, 10) > 0`）生效：

1. 全局 `HistoryOrder::getResponsibleUsers()` 保持 `where('is_open', 1)` 原样不变，停用员工绝不进入普通可选名单。
2. 下拉选项加载完成后，若在启用名单中未匹配到 `lockedPrUserId`，动态通过 `$('<option></option>').val(lockedIdStr).text(displayLockedText).attr('data-name', resolvedLockedName)` 安全文本赋值补插一条展示项（标注 `（已停用）`），避免任何 HTML 拼接注入风险。
3. 下拉框选中该项并保持 `disabled`，同时移除该禁用下拉框的 `lay-verify` 属性，避免 Layui `required` 校验对禁用态误拦截；普通新增及有完整号码权限的可编辑场景原样保留 `lay-verify="required"`。
4. 隐藏域 `#pr_user_id` 与 `#pr_user` 准确回填原负责人的真实 ID 与真实 `username`（不含 `（已停用）` 后缀），且服务端 POST 仍强制以数据库真实原负责人身份为准并拒绝任何隐藏域篡改。

---

## 10. 3 个真实前端入口的兼容性检查

以下 3 个真实业务入口文件均**保持零修改**，经源码与控制器集成测试逐一核验兼容：

| 入口 | 模板文件（未修改） | URL/参数形式 | 兼容性核验结论 |
|---|---|---|---|
| **入口一：历史订单列表页新增** | `application/admin/view/history_order/index.html`（第 252 行） | `{:url('HistoryOrder/add')}`（无参数） | **完全兼容**：GET `$fromOrderId=0`，可编辑号码与负责人，POST `from_order_id=0` 走普通新增（`T09` PASS） |
| **入口二：新增正式订单页补录** | `application/admin/view/order/add.html`（第 349 行） | `?order_id=` + `(window.__draftId \|\| __DRAFT_ID__ \|\| '')` | **完全兼容**：未生成草稿传 `?order_id=` 正常进入普通新增；已生成本人草稿（含 `contact` 为空或已填）正常识别为有完整号码权限的来源订单，手工填写完整 11 位号码可正常保存（`T05`/`T09` PASS） |
| **入口三：编辑正式订单页补录** | `application/admin/view/order/edit.html`（第 359 行） | `?order_id=` + `$('input[name="id"]').val()` | **完全兼容**：本人订单正常回填可编辑；有权访问但无全号权限（协同人等）脱敏回填并锁原负责人；原负责人停用时展示 `（已停用）` 并合法保存；无权访问他人订单 GET/POST 统一拒绝（`T01`–`T08` PASS） |

---

## 11. T01–T14 逐项测试结果

测试脚本：`runtime/phone_privacy_phase2_v2_test.php`  
结果文件：`runtime/phone_privacy_phase2_v2_test_result.json`  
执行汇总：**总计 14 项 — PASS: 14 / FAIL: 0 / BLOCKED: 0 / NOT VERIFIED: 0 / N/A: 0**

| 编号 | 分组 | 执行方式 | 证据等级 | 预期结果 | 实际结果 | 状态 |
|---|---|---|---|---|---|---|
| **T01** | HistoryOrder权限 | CLI 真实调用 `HistoryOrder::add()` POST（InnoDB 事务回滚） | `CONTROLLER_INTEGRATION` | `code=-200`, `msg=来源订单不存在或无权限关联`, 写库 0 条 | `code=-200, msg=来源订单不存在或无权限关联, inserted=0` | **PASS** |
| **T02** | HistoryOrder权限 | CLI 真实调用 `HistoryOrder::add()` POST（篡改 `pr_user_id`/`pr_user` 与自填完整号） | `CONTROLLER_INTEGRATION` | 篡改负责人 ID/姓名均拒（-200）；合法锁原负责人时忽略自填号并强制写来源订单真号+原负责人且响应不泄露真号 | `tamperId=-200, tamperName=-200, validSave=0, savedPhoneMatchesSource=true, savedOwnerMatchesSource=true` | **PASS** |
| **T03** | HistoryOrder权限 | CLI 真实调用 `HistoryOrder::add()` POST | `CONTROLLER_INTEGRATION` | 不存在订单 ID + 完整号返回 `-200` 且写库 0 条 | `code=-200, msg=来源订单不存在或无权限关联, inserted=0` | **PASS** |
| **T04** | HistoryOrder权限 | CLI 真实调用 `HistoryOrder::add()` GET 与 POST（有号无权/空号无权/不存在 3 类对比） | `CONTROLLER_INTEGRATION` | GET 与 POST 在 3 类场景均返回完全一致文案且零信息泄露 | POST 3 项与 GET 3 项均为 `来源订单不存在或无权限关联` | **PASS** |
| **T05** | HistoryOrder权限 | CLI 真实调用 `HistoryOrder::add()` GET+POST 完整链路 | `CONTROLLER_INTEGRATION` | 本人来源订单空号还原保存成功；受保护来源订单 GET 脱敏锁人、POST 还原真号并锁原负责人保存成功 | `ownSave=0, protGetOk=true, protSave=0`（库内均无 `*`） | **PASS** |
| **T06** | HistoryOrder停用负责人 | CLI 真实调用 `HistoryOrder::add()` GET/POST 及 `getResponsibleUsers()` | `CONTROLLER_INTEGRATION` | GET 赋值停用原负责人且模板含安全已停用选项与 `removeAttr('lay-verify')`；`getResponsibleUsers` 不含停用人；POST 锁原负责人合法保存且篡改被拒 | `getOk=true, lockedIsOpen=0, notInNormalList=true, saveCode=0, tamperCode=-200` | **PASS** |
| **T07** | GET/POST参数 | CLI 真实调用 `HistoryOrder::add()` GET（本人/受保护/无权 3 组对称验证） | `CONTROLLER_INTEGRATION` | GET 传 `from_order_id` 与 `order_id` 行为与模板变量完全一致 | `ownMatch=true, protMatch=true, unauthMatch=true` | **PASS** |
| **T08** | GET/POST参数 | CLI 真实调用 `HistoryOrder::add()` GET 与 POST | `CONTROLLER_INTEGRATION` | 不同正整数 ID 在 GET/POST 均拒（`来源订单参数冲突`）；相同正整数 ID 均正常兼容 | `getDiff=来源订单参数冲突, postDiff=来源订单参数冲突, getSameOk=true, postSameCode=0` | **PASS** |
| **T09** | GET/POST参数 | CLI 真实调用 `HistoryOrder::add()` GET 与 POST（正常/空参/草稿/7 种非法参数） | `CONTROLLER_INTEGRATION` | 无参/空参/0 正常新增；本人空号草稿手填 11 位号保存成功；负数/数组/非数字/小数在 GET/POST 均拒不降级 | `normal=0, draftFill=0, all7InvalidRejected=true` | **PASS** |
| **T10** | Redis集成(`C01-v2`) | CLI 真实连接本地 Redis 执行归属绑定与权限矩阵验证 | `REDIS_INTEGRATION` | TTL=900s、NX 不覆盖、本人允许、他人/`admin`/李营/无效身份/缺失/过期均拒绝 | `constTTL=900, observedTTL=900, nxNoOverwrite=true`, 权限矩阵 7/7 全部命中 | **PASS** |
| **T11** | Redis集成 | CLI 真实调用 `Client::conflict()` + `bindConflictTaskOwner()` 失败分支验证（不中断服务） | `CONTROLLER_REDIS_INTEGRATION` | 无效身份返回 403 且不入队；`bindConflictTaskOwner` 失败返回 false；有效身份写 `owner(900s)` 后入队 `pending(300s)` | `invalidCode=403, qDeltaInvalid=0, bindFailChecks=4/4, validCode=0, pendingStatus=pending, ownerTTL=900, statusTTL=300` | **PASS** |
| **T12** | Redis集成(Worker) | 真实启动本地 `conflict_worker.php` 子进程消费 `Client::conflict()` 入队任务并调用 `getConflictResult()` | `END_TO_END_REDIS_WORKER` | Worker 完成消费 `status=done`，`done` 阶段 `ownerTTL > statusTTL/resultTTL(<=300)`，本人 `code=0`、他人 `code=404` | `finalStatus=done, pending(owner=900,status=300), processingObserved=yes(owner=900,status=300), done(owner=900,status=300,result=300), selfCode=0, otherCode=404` | **PASS** |
| **T13** | Redis集成(Worker) | 真实 `conflict_worker.php` 消费 `empty_keyword` 失败任务及状态已过期任务 | `END_TO_END_REDIS_WORKER` | `empty_keyword` 写 `failed`/`error`(TTL<=300) 且 `ownerTTL > statusTTL`、接口返 500；状态过期任务不被复活 | `failStatus=failed, error=empty_keyword, ttl(owner=900,status=300,error=300), apiCode=500, ghostNotResurrected=true` | **PASS** |
| **T14** | Redis集成 | CLI 真实调用 `Client::getConflictResult()` 验证 `owner` 缺失与先于 `result` 过期边界 | `CONTROLLER_REDIS_INTEGRATION` | 即使 `status=done` 且 `result` 仍在有效期，`owner` 缺失或过期后严格返回 404 | `missCode=404, expCode=404, resultTTLStill=299` | **PASS** |

---

## 12. 原 62 项及原 41 项测试证据说明

- **原 62 项公共服务测试**（`runtime/phone_privacy_phase2_test.php` 与 `runtime/phone_privacy_phase2_test_result.json`）：**原样完整保留、未修改、未覆盖**，继续如实记录为 **61 PASS / 1 FAIL**（唯一 FAIL 为旧断言 `C01-conflict-owner` 硬编码 `$ttl <= 360`，已被独立新版 `C01-v2`/`T10` 覆盖 900s TTL 校验）。
- **原 41 项增量安全自动化测试**（`runtime/phone_privacy_phase2_audit_test.php` 与 `runtime/phone_privacy_phase2_audit_test_result.json`）：**原样完整保留、未修改、未覆盖**（记录 41 PASS / 0 FAIL）。
- **不重复计算声明**：本次新增 `T01`–`T14` 作为独立补充回归集单独统计（14 PASS / 0 FAIL），不与原 62 项、原 41 项或人工验收 56 项混合叠加虚报总数。

---

## 13. 数据库完整性前后比较

使用既有无截断流式 SHA-256 基准脚本 `runtime/phone_privacy_phase2_audit_baseline.php`，独立落盘前后结果至 `runtime/phone_privacy_phase2_v2_baseline_before.json` 与 `runtime/phone_privacy_phase2_v2_baseline_after.json`：

| 表名 | 记录数 | 含 `*` 数 | 字节数 | 本次修复前 SHA-256 | 本次测试后 SHA-256 | 一致性 |
|---|---|---|---|---|---|---|
| `crm_contacts` | 225 | 0 | 23812 | `f92ba4c25dad91bebf644ad084fe7049037f068192f04c59c8432c5472e0edd3` | `f92ba4c25dad91bebf644ad084fe7049037f068192f04c59c8432c5472e0edd3` | **100% 一致** |
| `crm_client_order` | 198 | 0 | 8436 | `346b71e0e81815694ebd6ade06580f51dca44317ea2b89ebb49fcec5b129be54` | `346b71e0e81815694ebd6ade06580f51dca44317ea2b89ebb49fcec5b129be54` | **100% 一致** |
| `crm_client_history_order` | 16 | 0 | 567 | `0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` | `0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` | **100% 一致** |
| `crm_shipping_apply` | 11 | 0 | 739 | `7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` | `7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` | **100% 一致** |
| `crm_shipping_apply_round_snapshot` | 4 | 0 | 3655 | `61cbf3d7b8935e81e7dfb22bd0383375f407285a9f346b28257914d6052537b` | `61cbf3d7b8935e81e7dfb22bd0383375f407285a9f346b28257914d6052537b` | **100% 一致** |

**历史证据边界重申**：本次仅证明本轮修复与全部测试前后 5 张核心表零改动、零星号写入；**不声称**已补齐原第二阶段实施前缺失的历史哈希证据。

**临时测试数据与 Redis 清理说明**：
- `T01`–`T09` 所建临时停用员工、客户、联系人、正式订单与历史订单均在 InnoDB 外层事务 `Db::startTrans()` / `Db::rollback()` 内自动回滚，零残留。
- `T10`–`T14` 仅创建独立前缀测试键，测试结束精确 `del` 清理完毕；队列初始长度 `0`、结束长度 `0`；临时启动的 `conflict_worker.php` 子进程已精确终止，无残留进程。

---

## 14. Redis TTL 实际验证情况

保持 `PhonePrivacyService::CONFLICT_OWNER_TTL = 900`、Redis Lua 入队脚本及 `conflict_worker.php` **完全不变**，本次在本地隔离 Redis（`127.0.0.1:26739`）与真实 `conflict_worker.php` 下实测记录：

1. **正常生命周期（`T12`）**：
   - `pending` 阶段：`owner` TTL = `900s`，`status` TTL = `300s`；
   - `processing` 阶段（实测观测命中）：`owner` TTL = `900s`（首轮 899s），`status` TTL = `300s`；
   - `done` 阶段：`owner` TTL = `900s`（首轮 899s），`status` TTL = `300s`，`result` TTL = `300s`。
   - 结论：`owner` 键在入队前先绑定、随后状态键入队并经 Worker 分段刷新，全过程 `owner` TTL 始终显著大于 `status`/`result` TTL。
2. **失败与过期门禁（`T13`）**：
   - `empty_keyword` 失败任务写入 `status=failed`（TTL `300s`）、`error=empty_keyword`（TTL `300s`），`owner` TTL = `900s`，`getConflictResult()` 返回 `code=500`。
   - 状态键已缺失（过期）任务入队后，Worker Lua 门禁拒绝领取与写入，未发生状态复活。
3. **`owner` 先于结果过期边界（`T14`）**：
   - 模拟 `owner` 键 `EX=1` 过期后，`status=done` 与 `result` 键仍剩余 `299s` TTL 时，调用真实 `Client::getConflictResult()` 严格返回 `code=404`（`'查重任务不存在或已过期，请重新查询'`），杜绝无归属结果泄露。

---

## 15. 剩余风险及未验证事项

- **尚未解决的 P0 风险**：**0 项**。
- **尚未解决的 P1 风险（2 项，均为既有上线前验收/证据边界，非新代码缺陷）**：
  1. **原 56 项真实登录态 HTTP/浏览器端到端验收仍为 BLOCKED**（因无真实员工账号密码，未在真实浏览器登录后逐页验收，含 Layui 前端停用下拉框实际视觉与表单提交实测）。
  2. **原第二阶段实施前全表无截断哈希缺失**（历史客观限制，无法事后补齐）。
- **尚未解决的 P2 风险（2 项，沿用既定业务边界确认项）**：
  1. 非订单负责人新建发货无法填写不同于原订单联系人的新收货电话（按既定规则保持不放开，待业务方验收确认）。
  2. 历史订单编辑页变更负责人仅限拥有完整号码权限者（当前负责人/`admin`/李营），如存在主管代改归属且不看完整号的特殊业务需人工验收确认。
- **未在 CLI 中模拟的高风险故障项（遵守安全纪律不中断服务）**：真实 MySQL 断线重连（`db_query_exception`）与真实高并发排队慢查询下的 TTL 耗时观测，纳入人工验收 `B06` 加强项。

---

## 16. 下一阶段真实账号人工验收清单（完整保留原 56 项 BLOCKED）

> **保留声明**：严格完整保留原第二阶段 **48 项** + 补充安全审计 **8 项（`B01`–`B08`）** = **共 56 项**真实登录态人工验收清单，**1 项未减**；以下明确标注与本次 CLI 集成测试 `T01`–`T14` 的对应关系（CLI 集成测试不能替代真实浏览器/登录态人工验收，不重复计分），并按要求**修正 `B02` 参数口径、加强 `B06` 真实 Worker 验收内容**。

### 16.1 原第二阶段真实登录态验收清单（48 项，全部保留为 BLOCKED）

- **角色与数据权限展示验证（12 项）**：`admin(1)`、`李营(395)`、普通员工本人客户/订单、同团队他人客户/订单、协同人、主管、财务、产品总监、售后、跨团队检查人员、公海未领取客户、公海领取前后与客户转移前后切换。
- **页面与 F12 接口响应安全验证（12 项）**：客户列表/详情/编辑、跟进弹窗、公海列表/详情/日志、订单列表/详情/编辑/草稿、检查订单、运营询盘、历史订单列表/详情/编辑、发货详情/新建、通知与导入失败日志（确认无真号落入 HTML/JS/hidden/Network）。
- **保存安全与防覆盖验证（10 项）**：无权限编辑客户改非电话字段不删联系人、无权限编辑订单与自动保存草稿不写 `*`、历史订单无权限编辑保持原号、发货草稿与提交保持原收货号、手工 POST 星号/空号/假 11 位号保护验证。
- **原有业务与导出/打印回归验证（14 项）**：新增客户查重提示脱敏、返单接口 `checkReturnOrderRule` 与 `checkHistoryOrderMissing`、下单/审核/公海领取/客户转移完整业务流、检查客户/公海日志/4 个询盘统计 Excel 导出回读、Layui 前端导出与打印、账号退出切换与真实页面 SQL/耗时抽查。

### 16.2 补充安全审计 8 项真实登录态验收清单（`B01`–`B08`，修正 `B02` 并加强 `B06`）

| 编号 | 真实登录态人工验收内容 | 对应 CLI 集成测试（仅作辅助，不替代人工验收） |
|---|---|---|
| **B01** | 真实浏览器登录历史订单创建人（非负责人），验证 `edit.html` 负责人下拉禁用，且手工构造 POST 修改 `pr_user_id=自己` 被服务端拒绝 | `A25`（旧审计） |
| **B02（已修正口径）** | 真实浏览器登录普通员工与协同人，分别通过 **`?order_id=<他人订单ID>`**、**`?from_order_id=<他人订单ID>`** 及冲突参数 **`?from_order_id=A&order_id=B`** 访问 `HistoryOrder/add` GET，并在 POST 阶段验证无权订单+完整号（组合 D）、受保护订单+自填完整号+篡改负责人（组合 F）、不存在订单+完整号（组合 G）、参数冲突（组合 H）及非法参数（负数/数组/非数字）均被服务端严格拒绝；同时覆盖 **3 个真实入口**（`history_order/index.html` 无参新增、`order/add.html` 无草稿/有草稿/空号草稿手填、`order/edit.html` 本人/协同人/停用负责人订单）与停用负责人 `（已停用）` 下拉展示及表单提交 | `T01`–`T09` |
| **B03** | 真实浏览器登录原负责人与超管，验证历史订单合法负责人转移后新旧负责人完整号码权限切换正常 | `A24`/`A25`（旧审计） |
| **B04** | 真实浏览器双会话并发编辑同一客户并同时转移负责人，验证不清空 `crm_contacts` 且无权限侧无法修改号码 | `A27`（旧审计） |
| **B05** | 真实浏览器对 `Order/edit`、`Order/autosaveDraft` 提交脱敏星号号码，验证数据库仍保留原真实号码 | `A29`（旧审计） |
| **B06（已加强 Worker 验收）** | 真实启动常驻 `conflict_worker.php` 与浏览器多账号登录发起查重，验证：1）32 位 hex `task_id` 正常入队/消费/返回结果；2）实测 `pending → processing → done/result` 及失败任务下 `waimao_conflict_owner`（900s）与 `status`/`result`/`error`（300s）的实时 TTL 演变；3）客户转移负责人后旧负责人读取结果即时脱敏；4）换账号（含 `admin`、`李营`）持同一 `task_id` 或 `owner` 过期后读取返回 `404` | `T10`–`T14` |
| **B07** | 真实浏览器以非订单负责人编辑含自定义收货电话的发货草稿并正式提交、重复点击验证幂等重放，确认不覆盖原自定义收货号、不写入 `*`、不破坏快照哈希 | `A36`–`A39`（旧审计） |
| **B08** | 真实浏览器验证 Excel 导出、PDF/图片合同附件预览在全局 `Cache-Control: private, no-store` 响应头下功能完全正常 | 静态审计确认 |

---

## 17. 最终 Git 状态及文件变更清单

- **Git 分支 / HEAD**：`master` / `66ea3181b6d6f0eb210b35a2002524e4c59e3c71`（未执行 `git add`/`commit`/`push` 或正式部署）。
- **本次修改业务文件（仅 2 个，位于原第二阶段 20 个业务文件集合内）**：
  - `application/admin/controller/HistoryOrder.php`
  - `application/admin/view/history_order/add.html`
- **原第二阶段其余 18 个业务文件**：完整保留，本次零修改。
- **本次新增独立报告（1 个）**：
  - `内贸CRM_电话号码脱敏第二阶段三个遗留问题最小修复与回归测试报告.md`
- **原 4 份报告**：完整保留，本次零修改。
- **本次新增独立测试及基准文件（位于被 `.gitignore` 忽略的 `runtime/`，原 9 个 `phone_privacy*` 文件完整保留未改动）**：
  - `runtime/phone_privacy_phase2_v2_test.php`
  - `runtime/phone_privacy_phase2_v2_test_result.json`
  - `runtime/phone_privacy_phase2_v2_baseline_before.json`
  - `runtime/phone_privacy_phase2_v2_baseline_after.json`
- **语法与差异检查**：`php -l` 全部通过，`git diff --check` 退出码 `0`。
