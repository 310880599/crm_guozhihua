# 内贸 CRM 订单软删除：两处补修实施报告

> 实施日期：2026-12-25  
> 实施范围：针对存档基线 `2179fc0` 的两处最小补修与针对性隔离验证；**未执行数据库结构变更、未修改现有本地业务数据、未连接线上、未提交（commit）、未推送（push）、未部署（deploy）**。原只读复核报告已完整保留。

---

## 一、当前完整 Git 基线

| 项目 | 实际核验结果 |
|---|---|
| 工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 当前分支 | `master` |
| 完整 `HEAD` SHA | `2179fc0de8173bd2e3d305b365867526174f7d7c` |
| 基线提交说明 | `2179fc0 订单软删除与订单回收：第二阶段本地实施存档，待补修与页面验收` |
| 补修前工作区状态 | 干净（无未提交变更，无后续提交） |
| PHP CLI 环境 | `F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe`（PHP 7.4.3 NTS） |

---

## 二、两个问题的实际核查结论

### 2.1 问题一：显式指定草稿转正失败后，错误退化为新建订单

- **核查结论**：**确认存在**，且已在修改前通过隔离自动化测试复现出真实失败路径（31 项断言失败，均表现为返回 `{"code":0,"msg":"添加成功！"}` 且 `crm_client_order` 行数意外 +1）。
- **`2179fc0` 中的实际代码路径**：
  1. `application/admin/controller/Order.php` 中 `Order::add()` 第 1606 行直接执行 `$draftId = (int)Request::param('draft_id', 0);`（未经严格参数类型与格式校验，字符串如 `'abc'` 或数组经强转后变为 `0`，`'12abc'` 变为 `12`，`'-5'` 变为 `-5`）。
  2. 当 `$draftId > 0` 时，第 1610~1622 行在事务内带 `where('check_status', 0)->where('is_deleted', 0)->lock(true)` 查询草稿并校验 `CLASS_TRUE_DRAFT` 与归属（`at_user` / `pr_user`）。若目标草稿不存在、已转正、已审核、已软删除、状态冲突或属于他人，`$draftOrder` 保持为 `null`。
  3. 第 1624 行兜底 B 条件为 `if (!$draftOrder && $draftId <= 0)`（对正整数 `$draftId` 跳过），随后第 1657 行 `if ($draftOrder && $draftId > 0)` 也为假。
  4. 控制流直接落入第 1702 行 `$orderId = Db::name('crm_client_order')->insertGetId($data);`，将一次本应失败的草稿转正请求错误退化为新建订单 `INSERT`。
  5. 特别地，当某草稿转正成功、8 秒 Redis 短期提交锁过期后，客户端若重试提交同一旧 `draft_id`，也会触发上述路径而重复生成第二张订单。
- **历史归属判断**：对比 `git diff 21660d1..2179fc0 -- application/admin/controller/Order.php` 确认，**该退化控制流属于 `2179fc0` 之前的更早遗留问题**（在 `21660d1` 中，`draft_id > 0` 校验失败时已将 `$draftOrder` 置为 `null` 并落入 `insertGetId($data)`）；第二阶段 `2179fc0` 在原结构上补齐了事务行锁与从严状态分类/`is_deleted = 0` 复核，但沿用了 `$draftOrder = null` 后继续落入新建的旧控制流。

### 2.2 问题二：第二阶段报告中“清空白名单止血”与代码行为不一致

- **核查结论**：**确认存在文档描述错误**，代码行为与报告第 7.2 节原表述不符：
  1. `OrderRecycleService::getApprovedDeleteWhitelistIds()`（`application/admin/service/OrderRecycleService.php` 第 160~181 行）在 `$configured` 为 `[]` 或无有效正整数时，兜底返回 `[1]`，**并非全局禁用开关**；
  2. 将 `config/order_recycle.php` 中 `approved_delete_whitelist_ids` 设为 `[1]` 只会移除郭海波（`393`）的权限，超级管理员 `admin(1)` 仍可软删审核通过单、物理删审核失败单及恢复回收单；
  3. `OrderRecycleService::canForceDeleteOrder()`（第 226~239 行）独立校验 `super_admin_id`、`admin_id === 1` 与 `username === 'admin'`，完全不依赖 `approved_delete_whitelist_ids`。
- **修复方式**：按最小补修方案，**不新增维护开关、不改变现有白名单与永久删除授权逻辑**，仅修正《内贸CRM_仅审核通过订单软删除_第二阶段实施报告.md》第 7.2 节、`config/order_recycle.php` 注释及 `OrderRecycleService::getApprovedDeleteWhitelistIds()` 方法注释。全局排查确认其余文件无同类误导表述。

---

## 三、实际修改文件、函数与位置

| 文件路径 | 函数 / 位置 | 改动内容摘要 |
|---|---|---|
| `application/admin/service/OrderRecycleService.php` | `getApprovedDeleteWhitelistIds()`（注释，约 155~165 行） | 补充注释说明 `[]` 会兜底为 `[1]`、非禁用开关、永久删除由 `canForceDeleteOrder()` 独立校验；**未改一行授权逻辑** |
| `application/admin/service/OrderRecycleService.php` | 新增 `parseDraftIdParam($raw, bool $hasParam)`（约 376~420 行） | 严格区分：未指定（未传/`null`/`''`/`0`/`'0'`）→ `explicit=false`；显式指定正整数（`int > 0` 或 `/^[1-9]\d*$/` 且无溢出）→ `explicit=true`；非法非空值（数组、对象、布尔、负数、小数、含字母、前导零、加号等）→ `ok=false` 拒绝 |
| `application/admin/controller/Order.php` | `Order::add()`（POST 入口约 1082~1095 行、合同预查约 1353~1358 行、事务内转正分支约 1617~1656 行） | 1）读取原始 `Request::param()` 中 `draft_id`，正式提交遇到非法非空 `draft_id` 时在获取 Redis 锁和事务前直接返回 `code=-200` 拒绝；2）合同附件预查复用已解析的合法正整数 `draft_id`；3）正式提交显式指定正整数 `draft_id` 时，在事务内按 `id` 加 `FOR UPDATE` 行锁，依次校验目标存在、本人归属（`at_user`/`pr_user`）及 `classifyOrderForDelete() === CLASS_TRUE_DRAFT`（含 `is_deleted=0`），任一失败直接抛异常中止，走 `catch` 执行 `Db::rollback()` + `OrderService::releaseSubmitLock($submitLockKey)`，不触碰临时附件/Session，不走按联系方式兜底匹配，绝不落入 `insertGetId($data)`；4）保留未传/`''`/`0` 的正常新建及原有按联系方式匹配本人草稿逻辑 |
| `config/order_recycle.php` | 顶部配置注释（第 12~19 行） | 补充重要行为说明：`[]` 会兜底 `[1]`、`[1]` 仅移除郭海波、永久删除另有独立 `admin(1)` 校验，禁止误作全局止血开关 |
| `内贸CRM_仅审核通过订单软删除_第二阶段实施报告.md` | 第 7.2 节「场景 B」（第 257~267 行） | 删除“设为 `[]` 或 `[1]` 即可阻断全部删除写入”的错误表述，明确白名单兜底与永久删除独立权限逻辑，并将紧急止血方案修正为：在保留全站 `is_deleted=0` 软删除过滤与历史发货追溯读取前提下，作为应急补丁在 `Order::del()`/`Order::restore()`/`Order::forceDelete()` 等变更入口统一拒绝执行，必要时另行暂停 `clear_order_drafts.php`；完整保留“产生软删除数据后不能直接回退旧代码”的要求 |
| `tests/order_add_draft_patch_test.php` | 新增本地隔离测试脚本 | 覆盖补修一全部 8 组必测场景 + Redis 锁释放校验 + 数据库前后零变动快照校验（仅本地验证使用） |
| `内贸CRM_订单软删除_两处补修实施报告.md` | 新增交付报告 | 记录本次两处补修的基线、核查、改动、测试与结论 |

---

## 四、测试结果与未验证项

### 4.1 实际运行的检查与自动化测试

1. **PHP 7.4 语法检查（实测通过）**  
   对 `application/admin/controller/Order.php`、`application/admin/service/OrderRecycleService.php`、`config/order_recycle.php`、`tests/order_add_draft_patch_test.php` 执行 `php -l`，**4 / 4 全部无语法错误**。

2. **修改前问题一复现测试（实测复现）**  
   在修改代码前运行 `F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe tests/order_add_draft_patch_test.php`：
   - 结果：`TOTAL PASS: 21, TOTAL FAIL: 31`；
   - 正常本人草稿转正（Case 1）与未指定草稿新建（Case 6）通过；
   - 显式指定不存在草稿（Case 2）、已转正待审核（Case 3）、已审核/已软删（Case 4a/4b/4c）、他人草稿/状态冲突（Case 5a/5b）、7 类非法非空 `draft_id`（Case 7）以及 Redis 锁过期后重试旧 `draft_id`（Case 8）**全部稳定复现为返回 `code=0` 并意外 `INSERT` 新订单**。

3. **修改后问题一针对性测试（实测全部通过：`52 / 52 PASS, 0 FAIL`）**  
   运行 `F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe tests/order_add_draft_patch_test.php`：
   - **Case 1**：正常本人草稿转正成功，主单 ID 保持不变，`check_status=1`/`status='待审核'`，明细行正确，订单总数不变；
   - **Case 2**：指定不存在 `draft_id` 拒绝且订单总数不增加，同 `contact` 的另一条本人草稿未被误转正，Redis 提交锁在拒绝路径上正确释放；
   - **Case 3**：指定已转正为待审核（`check_status=1`）的 `draft_id` 拒绝且不新增；
   - **Case 4**：指定已审核（`check_status=2`）、已软删审核通过单（`is_deleted=1`）、已软删草稿（`check_status=0, is_deleted=1`）均拒绝且不新增；
   - **Case 5**：指定他人草稿或状态冲突记录（`check_status=0, status='待审核'`）均拒绝且不新增；
   - **Case 6**：未传 `draft_id`、`draft_id=''`、`draft_id='0'` 均正常新建订单；`draft_id=0` 且存在同 `contact` 本人草稿时仍保留原按联系方式匹配本人草稿转正行为；
   - **Case 7**：`'abc'`、`'12abc'`、`'-5'`、`'1.5'`、`['123']`、`'012'`、`'+1'` 共 7 类非法非空 `draft_id` 全部在加锁前被拒且不新增；
   - **Case 8**：首次转正成功后显式释放 Redis 提交锁模拟过期，携带同一旧 `draft_id` 再次提交被拒绝，未生成第二张订单；
   - **隔离与副作用核验**：全部测试用例均在回滚事务内执行，测试记录的所有 `crm:order:submit_lock:*` Redis 键均在用例结束及 `finally` 中显式清理；测试前后 `crm_client_order`（`199, sum_pk=27476`）、`crm_order_item`（`411, sum_pk=135867`）、`crm_leads`（`112, sum_pk=7172`）、`crm_operation_log`（`324, sum_pk=53812`）完全一致，**本地现有业务数据 0 变动**。

4. **原第二阶段订单回收回归测试（实测全部通过：`158 / 158 PASS, 0 FAIL`）**  
   运行 `F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe tests/order_recycle_phase2_test.php`：
   - 全部 9 组 158 项用例通过，9 张业务表前后指纹完全一致（`crm_client_order=199, sum_pk=27476, is_deleted_1=0`），确认无任何回归。

### 4.2 明确未验证项（严格区分）

1. **真实浏览器页面端人工交互验收**：尚未在浏览器中手工操作新增订单、草稿恢复转正、软删除、回收站列表/详情/恢复/永久删除页面；
2. **真实双连接并行 InnoDB 行锁竞争实测**：本地仅存在 `crmneimao` 单库且按规则不提交写库，未执行双进程/双连接并发 `Order::add()` 阻塞实测（仅完成单连接事务内行锁路径、Redis 锁释放与重试逻辑实测）；
3. **带真实磁盘临时合同附件上传的端到端 HTTP 失败回滚实测**：代码路径静态核查确认校验失败发生在 `bindContractAttachmentsAfterInsert()` 与 `cleanupTempSources()` 之前，无磁盘附件与 Session 清理副作用，未额外通过真实 HTTP 文件上传做端到端实测。

---

## 五、相对 `2179fc0` 的变更文件清单

- **修改（4 个）**：
  1. `application/admin/controller/Order.php`
  2. `application/admin/service/OrderRecycleService.php`
  3. `config/order_recycle.php`
  4. `内贸CRM_仅审核通过订单软删除_第二阶段实施报告.md`
- **新增（2 个）**：
  5. `tests/order_add_draft_patch_test.php`（本地隔离测试脚本，发布线上时无需上传）
  6. `内贸CRM_订单软删除_两处补修实施报告.md`（本补修报告）

---

## 六、是否仍有阻断本地页面验收的问题

- **无阻断本地页面验收的已知代码或文档问题**。
- 两处已发现问题均已按最小补修方案完成修复并通过隔离自动化测试与回归测试（52/52 + 158/158 全部通过，PHP 7.4 语法检查 0 错误，本地业务数据 0 变动）。
- 下一步可直接按《内贸CRM_仅审核通过订单软删除_第二阶段实施报告.md》第 4.3 节人工页面验收清单在本地浏览器执行页面验收。
