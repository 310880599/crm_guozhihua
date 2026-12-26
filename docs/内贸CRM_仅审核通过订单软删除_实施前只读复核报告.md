# 内贸版豫工 CRM「仅审核通过订单软删除与订单回收」实施前只读复核报告

> **只读分析声明**  
> 本报告为第一阶段实施前只读复核产出。全过程严格遵守只读边界：未修改任何业务代码、模板、配置或数据库结构；未执行 `INSERT / UPDATE / DELETE / ALTER / DROP / TRUNCATE`；未触发任何有副作用的业务操作或定时脚本；未连接线上数据库；未执行 Git 提交、推送或部署；未修改或覆盖原报告《内贸CRM_订单回收与软删除_第一阶段只读分析报告.md》。报告中不含任何数据库/Redis 密码、访问令牌或真实客户完整手机号。

---

## 1. 当前工作区、Git 基线和本地环境

| 核查项 | 只读核验结果 | 证据来源 |
|---|---|---|
| 当前实际工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | `Get-Location` / `git rev-parse --show-toplevel` |
| 当前 Git 分支 | `master` | `git branch --show-current` |
| 当前 `HEAD` 提交 | `21660d1fc52d35f76946ff5fec9b7d9da4c16af7`（`运营管理的我的数据和产品分析，刘彪数据的单独处理`） | `git rev-parse HEAD` / `git log -n 3` |
| 远程仓库配置 | `github`（`yugong-crm-guonei.git`）、`github2`（`crm_weihaoyu.git`）、`github3`（`crm_guozhihua.git`）、`origin`（`final-version-of-crm.git`） | `git remote -v` |
| 当前未提交修改 | 仅文档目录整理与原报告：`4` 份旧分析/实施 `.md` 从根目录移入 `docs/`（工作区表现为根目录 `D` + `docs/` 下 `??`），另有未跟踪的原报告 `内贸CRM_订单回收与软删除_第一阶段只读分析报告.md`；**无任何 PHP/HTML/SQL/配置未提交改动** | `git status --short` |
| 项目身份确认 | **内贸版豫工 CRM**（非外贸版）：`Common::ORG` 含 `1 => '豫工'`；本地库名 `crmneimao`；主远程 `yugong-crm-guonei.git` | `application/admin/controller/Common.php:13-18`、`config/database.php` |
| 本地 PHP 环境 | PHP `7.4.3 (cli) NTS`（`F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe`） | `php -v` |
| 本地 MySQL 环境 | MySQL `5.7.26`（`127.0.0.1`，库 `crmneimao`，表前缀为空），`sql_mode = STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION` | 本地只读 PDO `SELECT VERSION(), @@sql_mode` |
| 本地 Redis 环境 | Redis `3.0.504`（`127.0.0.1:26739`，`db=1`，`ping=true`，连接正常；密码已隐藏） | 本地只读 PHP `Redis::ping()` |
| 项目开发约定 | 仓库内**不存在 `AGENTS.md`**；实际生效的工程规则为 `.cursor/rules/tp-layered-architecture.mdc`：全部业务代码放在 `application/` 下（勿建 `app/`），严格遵守 `Controller → Service → Model → View` 分层（Controller 仅收参/校验/编排转发，不写复杂业务与 SQL；Service 承载业务规则/事务/权限/日志，不输出 HTML；Model 负责单表/关联查询，不写 HTTP 与跨模块流程；View 不写 PHP 业务与 SQL） | `.cursor/rules/tp-layered-architecture.mdc` |

---

## 2. 最终业务规则与状态 / 权限矩阵

### 2.1 本地关键账号与角色组只读核验

通过只读查询本地 `admin` 与 `auth_group` 表（仅读取非敏感元数据 `admin_id, username, group_id, title, is_open, org`）：

| `admin_id` | `username` | `group_id` | 角色组名称 | `is_open` | `org` | 本地角色说明与权限结论 |
|---|---|---|---|---|---|---|
| `1` | `admin` | `1` | 超级管理员 | `1` | `,豫工,` | 具备审核通过单软删除、审核失败单物理删除、订单回收查看/详情/恢复、**唯一永久删除权限**，以及 `PhonePrivacyService` 完整手机号白名单 |
| `393` | `郭海波` | `15` | 财务专员 | `1` | `,豫工,` | **本地已核验**：确为 `admin_id=393`、`group_id=15`、`is_open=1`（本地 `group_id=15` 目前仅此 1 人）；具备审核通过单软删除、审核失败单物理删除、订单回收查看/详情/恢复；**无永久删除权**；**不在完整手机号白名单中**（查看他人订单严格脱敏） |
| `392` | `叶诗龙` | `13` | 产品总监 | `1` | `,豫工,` | 当前通过 `canManageAllOrders()` 与前端 `gid==13` 拥有删单入口，**二阶段必须彻底收回其删除与回收站权限**，同时保留其既有的查看/编辑/导出等非删除权限 |
| `395` | `李营` | `19` | 主管加产经 | `1` | `,豫工,` | 在 `PhonePrivacyService::FULL_PHONE_ACCESS_ADMIN_IDS` 中，但**不具备**订单删除及订单回收管理权限 |

> **线上账号声明**：本报告仅完成**本地数据库**身份核验；线上环境郭海波的 `admin_id` 未连接线上库，**不得视为已确认**，须由业务/运维在线上库单独核验后填入配置白名单。

### 2.2 历史 `status` 与 `check_status` 冲突核查与从严判定规则

#### 本地库实际分布（`crm_client_order` 共 199 条，全部 `is_deleted = 0`）

| `check_status` | `status` | 订单数 | 最早 `create_time` | 最晚 `create_time` | 现状说明 |
|---|---|---|---|---|---|
| `0` | `草稿` | `18` | `2026-02-04 15:53:05` | `2026-12-18 14:17:36` | 真正未审核草稿（`Order.php:1388,5452,5514,5552,5793` 创建/自动保存均写 `check_status=0, status='草稿'`） |
| `1` | `待审核` | `10` | `2025-12-19 14:36:19` | `2026-11-02 16:16:23` | 待审核订单 |
| `2` | `待审核` | `153` | `2025-12-29 09:24:52` | `2026-12-14 14:41:33` | **审核通过订单**：`Order::doPassOrder()`（`Order.php:3907-3915`）仅更新 `check_status=2`，未改 `status` |
| `3` | `待审核` | `18` | `2026-03-12 14:53:32` | `2026-11-02 16:16:27` | **审核失败订单**：`OrderService::rejectPendingOrder()`（`OrderService.php:2076-2084`）仅更新 `check_status=3`，未改 `status` |

本地库 `SELECT DISTINCT status FROM crm_client_order` 仅返回 `['待审核', '草稿']`，无 `'审核通过'` 或 `'3'`。但代码与表结构注释证实了历史状态来源：
1. **字段注释证据**：`crm_client_order.status` 注释为 `业绩状态 1 待审核 2 审核不通过 3 审核通过`，默认值为 `'1'`；因此历史遗留数据中 `'3'` 代表“审核通过”、`'1'` 代表“待审核”、`'2'` 代表“审核不通过”。
2. **遗留代码证据**：`Order::shenhe()`（`Order.php:4239`）仅执行 `update(['status' => '审核通过'])` 而不改 `check_status`；`Index::main()`（`Index.php:140, 176`）仍按 `status = '审核通过'` 统计；`exportindex.html:438` 仍残留 `<option value="审核通过">`；`Order::personClientSearchOld()`（`Order.php:4617-4619`）曾按 `status` 过滤。
3. **当前权威业务字段**：全站所有活跃列表、导出、发货申请、检查订单、数据统计与战报均以 `check_status` 为主（`0=草稿、1=待审核、2=审核通过、3=审核失败`）。

#### 删除与清理侧的从严状态分类算法（Fail-Closed，绝不猜测）

在 `OrderRecycleService::classifyOrderForDelete(array $order)` 及定时脚本 `clear_order_drafts.php` 中统一采用以下不可绕过判定：

1. **命中已审核特征（`CLASS_APPROVED`）**：满足 `(int)$checkStatus === 2` **或** `trim($status) === '审核通过'` **或** `trim($status) === '3'`。
   - **铁律**：无论 `check_status` 为何值，只要命中上述任一已审核特征，**绝不允许进入任何物理删除分支**（包括 `deleteDraft`、`clear_order_drafts.php`、`Order::del()` 审核失败分支），仅允许 `admin` 与郭海波执行**软删除**进入订单回收。
2. **待审核（`CLASS_PENDING`）**：未命中已审核特征且 `(int)$checkStatus === 1`。
   - **处理**：禁止删除（前后端均不提供删除能力）。
3. **真正未审核草稿（`CLASS_TRUE_DRAFT`）**：未命中已审核特征、`(int)$checkStatus === 0`、`(int)$isDeleted === 0`，且 `trim($status)` 属于可靠草稿集合 `['草稿', '']`。
   - **处理**：仅允许经 `Order::deleteDraft()`（本人）或 `clear_order_drafts.php`（过期）执行物理删除，不进订单回收。
   - 若出现 `check_status = 0` 但 `status` 为 `'待审核'`、`'1'`、`'2'`、`'审核不通过'` 或其他不可解释字符串（非 `'草稿'`/`''`、亦非已审核特征），判定为 **`CLASS_UNKNOWN_CONFLICT`**：无法可靠解释其业务状态，**拒绝删除**（定时清理脚本跳过并记录异常日志，等待人工核查）。
4. **真正审核失败订单（`CLASS_TRUE_FAILED`）**：未命中已审核特征、`(int)$checkStatus === 3`、`(int)$isDeleted === 0`，且 `trim($status)` 属于可靠非通过集合 `['待审核', '审核不通过', '1', '2', '']`。
   - **处理**：仅允许 `admin` 与郭海波经 `Order::del()` 在通过关联阻断检查后执行物理删除，不进订单回收。
   - 若 `check_status = 3` 但 `status` 为 `'草稿'` 或其他未知字符串，判定为 **`CLASS_UNKNOWN_CONFLICT`**，**拒绝物理删除**。
5. **其他未知 `check_status`（不在 `{0,1,2,3}`）或已存在 `is_deleted = 1`**：一律 `CLASS_UNKNOWN_CONFLICT` / 已删除幂等拒绝，**绝不进入物理删除**。

### 2.3 最终业务规则与状态 / 权限矩阵

| 订单状态分类 | 删除方式 | 进入订单回收 | 允许操作人（服务端实时查库 `is_open=1`） | 现行前端按钮 | 拟调整前端 | 现行后端校验缺陷 | 拟调整后端校验 |
|---|---|---|---|---|---|---|---|
| **草稿**（`check_status=0` 且 `status∈{'草稿',''}`） | **物理删除**（保留现有断点恢复定位） | 否 | **仅草稿本人**（`pr_user_id === $aid`）及定时脚本清理过期草稿（**不扩大权限**） | `draftindex.html:556`、`add.html:1529` 调 `Order/deleteDraft` | 保持不变 | `deleteDraft()` 无 `isPost()`、无事务行锁、未防状态冲突；`Order::del()` 未拦截草稿 | `deleteDraft()` 补 `isPost()`、事务内 `lock(true)`、强校验 `CLASS_TRUE_DRAFT && is_deleted=0 && pr_user_id===$aid`；`Order::del()` 明确拒绝 `check_status=0` |
| **待审核**（`check_status=1`） | **禁止删除** | 否 | **无（任何人不可删）** | `pendingindex.html` 无删除按钮 | 保持无按钮 | `Order::del()` 完全未拦截，放行 `canManageAllOrders()` 与 `pr_user/at_user` | `Order::del()` 与 `deleteDraft()` 后端均直接拒绝，返回「待审核订单不允许删除」 |
| **审核失败**（`check_status=3` 且无已审核冲突） | **物理删除**（删除前强制关联阻断检查） | 否 | **仅 `admin(1)` 和 `郭海波(393)`**（不放行 `gid=13`、`gid=15` 整组、负责人、创建人） | `failedindex.html:507`：`aid==1 OR gid==15` | 改为服务端变量 `$canDeleteFailedOrder`（仅 admin + 郭海波），提示物理删除不可恢复 | `Order::del()` 放行 `gid=13/15` 及 `pr_user/at_user`；无发货等关联检查；无审计日志 | 仅接受 `POST`；事务内 `lock(true)`；校验白名单 + `CLASS_TRUE_FAILED` + 关联阻断检查 + 写脱敏操作日志 |
| **审核通过**（`check_status=2` 或 `status∈{'审核通过','3'}`） | **仅软删除**（置 `is_deleted=1`，保留明细/附件/历史） | **是** | **仅 `admin(1)` 和 `郭海波(393)`**（严禁放行财务整组、产品总监、负责人、创建人、协同人） | `index.html:591` & `exportindex.html:644,654`：`aid==1 OR gid==13 OR gid==15`；`personindex.html:608` & `collabindex.html:554`：`aid==1` | 全部改用服务端变量 `$canDeleteApprovedOrder`（仅 admin + 郭海波）；确认弹窗提示“移入订单回收”并可填删除原因 | **最高危**：`Order::del()` 不查状态，任何业务员直调接口即可物理删除本人已审订单；放行 `gid=13/15` | 仅接受 `POST`；事务内 `lock(true)`；校验白名单 + 已删幂等拒绝 + 更新 `is_deleted=1, deleted_by, deleted_at, delete_reason` + 写脱敏日志；**不删明细与附件** |
| **状态冲突 / 未知状态** | **拒绝删除** | 否 | **无** | 无 | 无 | 均会被 `Order::del()` 物理删或被草稿脚本误删 | Fail-Closed 拒绝删除，写异常告警日志待人工排查 |
| **订单回收：列表 / 只读详情 / 恢复** | 恢复清除软删除元数据，不重审不重发通知 | 已在回收站（`is_deleted=1`） | **仅 `admin(1)` 和 `郭海波(393)`** | 无页面（`Order::recycleindex` 缺失） | 新增 `recycleindex.html` 与只读详情横幅；菜单仅对 admin + 郭海波可见 | 子接口无 `auth_rule`，若不做服务层鉴权会被直调越权 | 全部入口强制服务端实时校验白名单 + `is_open=1`；列表/详情强制 `PhonePrivacyService` 脱敏；恢复前在日志留存原删除人/时间/原因 |
| **订单回收：永久删除** | **物理删除**（硬阻断 + 二次输入完整订单号确认） | 从回收站移除 | **仅超级管理员 `admin(1)`**（郭海波不可执行） | 无 | 仅 `$canForceDeleteRecycle`（`admin(1)`）可见按钮，弹窗强制输入完整 `order_no` | 无 | 仅 `POST`；事务内 `lock(true)`；校验 `admin(1)` + `is_deleted=1` + 精确比对 `confirm_order_no` + 发货及必须保留关联硬阻断 + 同事务写脱敏全量摘要日志 |

---

## 3. 已添加数据库字段及索引的实际核验结果

于本地 `127.0.0.1` / `crmneimao`（MySQL `5.7.26`）执行只读 `SHOW FULL COLUMNS`、`SHOW INDEX` 与分组聚合核验：

### 3.1 字段核验结果（完全一致）

| 字段名 | 预期定义 | 本地实际 `Type` | 实际 `Null` | 实际 `Default` | 实际 `Comment` | 核验结论 |
|---|---|---|---|---|---|---|
| `is_deleted` | `TINYINT(1) NOT NULL DEFAULT 0` | `tinyint(1)` | `NO` | `0` | `是否软删除：0正常，1已删除` | **一致** |
| `deleted_by` | `INT(11) DEFAULT NULL` | `int(11)` | `YES` | `NULL` | `删除操作人admin_id` | **一致** |
| `deleted_at` | `DATETIME DEFAULT NULL` | `datetime` | `YES` | `NULL` | `软删除时间` | **一致** |
| `delete_reason` | `VARCHAR(500) DEFAULT NULL` | `varchar(500)`（`utf8mb4_general_ci`） | `YES` | `NULL` | `软删除原因` | **一致** |

### 3.2 索引核验结果（完全一致）

| 索引名 | 预期列顺序 | 本地实际列顺序 | `Non_unique` | 核验结论 |
|---|---|---|---|---|
| `idx_is_deleted_deleted_at` | `(is_deleted, deleted_at)` | `seq=1: is_deleted`, `seq=2: deleted_at` | `1` | **一致** |
| `idx_deleted_check_ordertime` | `(is_deleted, check_status, order_time)` | `seq=1: is_deleted`, `seq=2: check_status`, `seq=3: order_time` | `1` | **一致** |

另核验本地 `crm_client_order` 原有 8 个索引（`PRIMARY(id)`、`idx_pr_user_id`、`idx_at_user_id`、`idx_pruser_ordertime`、`idx_checkstatus_audittime`、`idx_checkstatus_createtime`、`idx_draft_clean`、`idx_check_status_contact`）均完好无损。

### 3.3 当前软删除字段分布核验

```text
is_deleted = 0 : 199 条（占比 100%）
  - deleted_by IS NOT NULL    : 0 条
  - deleted_at IS NOT NULL    : 0 条
  - delete_reason 非空        : 0 条
is_deleted = 1 : 0 条
```

> **线上库提醒**：本阶段严禁连接线上库；请确认线上库除 4 个字段外，两条复合索引 `idx_is_deleted_deleted_at`、`idx_deleted_check_ordertime` 也均已建立且无脏数据。

---

## 4. 删除入口与调用链全量复核（含代码证据）

### 4.1 三个生产删除入口及真实调用链

| 编号 | 文件路径 | 函数 / 位置 | 行号 | 前端 / 调度调用链 | 当前行为与权限现状 | 复核发现的具体漏洞 |
|---|---|---|---|---|---|---|
| **D1** | `application/admin/controller/Order.php` | `Order::del()` | `3707-3763` | 6 处前端按钮：`index.html:593,779`、`exportindex.html:646,656,677`、`personindex.html:609,915`、`collabindex.html:555,688`、`failedindex.html:508,594` 均 `$.post("{:url('del')}", { id })` | 查询 `id,pr_user,at_user`（L3715-3718）；若 `!OrderService::canManageAllOrders($adminInfo)`（L3714）则校验 `pr_user`/`at_user == session('username')`（L3722-3732）；事务内直接物理删 `crm_order_item`（L3747）与 `crm_client_order`（L3749） | ① **零状态校验**：订单负责人/创建人可直调接口物理删本人**已审核通过**或**待审核**订单；② **`gid=13`（叶诗龙）与 `gid=15` 整组过宽放权**；③ **`Common::initialize()`（`Common.php:55-66`）无 `Order/del` 的 `auth_rule` 记录，完全不拦截**；④ 无 `isPost()`、无 `lock(true)`、无发货关联校验、无操作日志 |
| **D2** | `application/admin/controller/Order.php` | `Order::deleteDraft()` | `5845-5875` | 2 处前端触发：`draftindex.html:556,706`、`add.html:1529,1541` 均 `$.post("{:url('deleteDraft')}", { id })` | `getDraftOwnerId()` 取 `$aid`；未传 `id` 时回退 `findUserDraftId($aid)`（L5855）；无锁查询 `$order`（L5861），校验 `check_status === 0 && pr_user_id === $aid`（L5862）；事务内物理删 `crm_order_item`（L5867）与 `crm_client_order`（L5868） | ① 无 `isPost()`；② **TOCTOU 并发越权绕过**：L5861 查完到 L5867 删除之间无行锁且 `DELETE` 语句未带 `WHERE check_status=0 AND is_deleted=0`，若草稿并发转正/提审甚至过审，会被物理删掉；③ 未防遗留 `status='审核通过'/'3'` 或 `is_deleted=1` 冲突记录 |
| **D3** | `public/cron/clear_order_drafts.php` | 定时任务主循环 | `39-63` | 宝塔计划任务 CLI 独立执行（`$keepDays=1`，`$batchSize=500`） | 循环查 `where('check_status', 0)->whereRaw('COALESCE(ut_time, create_time) < ?', [$cutoff])->limit(500)->column('id')`（L40-44）；事务内按 `whereIn('id', $ids)` 直接物理删 `crm_order_item`（L53）与 `crm_client_order`（L54） | ① 未过滤 `is_deleted = 0`；② 未防御遗留 `status='审核通过'`/`'3'` 或非草稿异常状态；③ **无锁先查 ID 后批量硬删**：若某草稿在 L40 与 L53 间隙被销售提交为待审核（`check_status=1`），会被脚本按 `$ids` 直接物理误删 |

### 4.2 全库防遗漏排查：区分“真正删单”、“明细先删后插”与“非运行备份”

经全仓库检索 `->delete(`、`DELETE FROM`、`crm_client_order`、`crm_order_item`、`unlink`、`cleanupTempSources`：

1. **无其他订单主表删除入口**：全库不存在 `Order/delAll`、`Order/batchDel`、Model 级 `ClientOrder::destroy()` / `SoftDelete` 或原生 `DELETE FROM crm_client_order` SQL；`public/cron/` 目录下仅有 `clear_order_drafts.php` 1 个定时脚本；`application/admin/job/` 下队列任务均不删除订单。
2. **编辑 / 转正 / 自动保存时的 `crm_order_item` “先删后插”明细重建（共 3 处，非删除订单）**：
   - `Order::add()` 草稿转正：`application/admin/controller/Order.php:1631`（重建 `$draftId` 明细）
   - `Order::edit()` POST 保存：`application/admin/controller/Order.php:2924`（重建 `$id` 明细）
   - `Order::autosaveDraft()` 草稿自动保存：`application/admin/controller/Order.php:5830`（重建 `$draftId` 明细）
   - **安全要求**：三处均**不得改造成软删除**，但必须在事务行锁内确认主订单 `is_deleted = 0`（草稿转正与自动保存还需锁内确认 `check_status = 0`），严禁对已回收订单执行明细覆盖。
3. **附件清理入口**：
   - `OrderContractAttachmentService::cleanupTempSources()`（`application/admin/service/OrderContractAttachmentService.php:731`）：仅在 DB 提交成功后清理临时目录 `tmp` 源文件，且删除前调用 `isStorageKeyReferencedByOtherOrders()`（L702）做全表引用检测（必须保持不过滤 `is_deleted`）。
   - 现有 `Order::del()` 与 `Order::deleteDraft()` 均**不删除**磁盘上的 `contract_attachments`、`wechat_receipt_image`、`inquiry_assign_image` 文件。
4. **非运行历史备份副本（单独登记，不纳入改造）**：
   - `application/admin/controller/Order - 最重要的一次备份副本.php`（旧版 `del()` 位于 L1734-1765；明细先删后插位于 L1152、L1589）。文件名含中文与空格，不被 ThinkPHP 路由加载，二阶段严禁误改或混淆。

### 4.3 共享权限方法 `OrderService::canManageAllOrders()` 复用范围核查

经全库检索 `canManageAllOrders`，该方法（`application/admin/service/OrderService.php:27-40`，返回 `$aid === 1 || $username === 'admin' || in_array($gid, [13, 15], true)`）被以下 **7 个业务模块 / 15 处调用点** 共享复用：

| 调用文件 | 行号 | 实际业务用途 | 是否可改为删单白名单 |
|---|---|---|---|
| `Order.php` | `1061, 1112, 1851, 1894, 2355, 2384` | 新增/编辑订单时允许产品总监与财务跳过客户归属拦截 | **不可改动**（会破坏产品总监/财务代录与编辑订单） |
| `Order.php` | `4257-4258, 4333` | `clientSearch()` 订单列表全量团队可见范围 | **不可改动**（会破坏叶诗龙/财务看全量订单） |
| `OrderExportService.php` | `450, 724-725, 793, 810` | 导出订单列表、流式 Excel 导出、`getOrderItems` 权限范围 | **不可改动**（会破坏产品总监/财务导出） |
| `OrderService.php` | `453, 2271` | 待审核单写跟进解析（`resolvePendingOrderClientForFollow`）与审核失败原因查看（`canViewFailedOrderAudit`） | **不可改动** |
| `OrderContractAttachmentService.php` | `1097` | 合同附件编辑/查看权限（`canEditOrder`） | **不可改动**（回收态单独在 `resolveAccessibleFile` 拦截） |
| `Client.php` | `53` | `canEditAnyClientForOrder()` 允许编辑客户 | **不可改动** |
| `HistoryOrder.php` / `ClientFollowService.php` | `HistoryOrder.php:1011` / `ClientFollowService.php:712` | 补录历史单来源订单访问 / 客户跟进权限缓存 | **不可改动** |
| `Order.php` | `3714, 3722` | `Order::del()` 删除订单鉴权 | **仅此处脱钩**，改调 `OrderRecycleService` 专用方法 |

**结论**：**严禁修改 `OrderService::canManageAllOrders()`**。删除、回收站访问、恢复、永久删除必须全部收口到新增 `OrderRecycleService` 的操作专用权限方法中，彻底做到“收紧删除零误伤”。

---

## 5. 正常业务过滤与历史追溯保留清单

经全库逐文件复核 `crm_client_order`、`crm_order_item`、`ClientOrder` 全部引用（覆盖原报告第 4 节全部条目，并补充核查了 `Client.php`、`ClientDetailService.php`、`OrderItem.php`、`Order.php:270`、`HistoryOrder.php:266`、`CheckOrderService.php:782`、`ShippingApplyService.php:2758`）：

### 5.1 必须排除 `is_deleted = 1` 的正常读入口

| 业务模块 | 文件路径 | 方法 / 位置 | 实测行号 | 改造要点 |
|---|---|---|---|---|
| 业绩订单列表 & 合计 | `application/admin/controller/Order.php` | `clientSearch()`、`getSum()` | `4368`, `4489` | `$where[] = ['is_deleted', '=', 0]`（同时覆盖列表、合计金额/利润/成单数） |
| 订单筛选历史下拉（可选优化） | `application/admin/controller/Order.php` | `index()` 产品/供应商补集 | `516`, `541` | `JOIN crm_client_order o ON o.id = oi.order_id` 加 `o.is_deleted = 0`（避免已回收单特有名称残留下拉） |
| 导出订单 & 明细批量接口 | `application/admin/service/OrderExportService.php` | `filterVisibleOrderIdsForAdmin()`、`buildBaseQuery()` | `592-595`, `733` | `existingRows` 与 `buildBaseQuery` 均追加 `is_deleted = 0`（同步阻断 `Order/getOrderItems` 查回收单明细） |
| 我的订单 | `application/admin/controller/Order.php` | `personClientSearchOld()`、`personClientSearch()` | `4626`, `4715` | 追加 `is_deleted = 0` |
| 协同人订单 | `application/admin/controller/Order.php` | `collaboratorClientSearch()` | `5925` | 追加 `is_deleted = 0` |
| 待审核订单列表 | `application/admin/controller/Order.php` | `pendingClientSearch()` | `6104` | 追加 `is_deleted = 0`（防御性过滤） |
| 审核失败列表、原因、提醒角标 | `application/admin/controller/Order.php`、`OrderService.php` | `failedClientSearch()`、`auditInfo()`、`getFailedOrderReminderSummary()` | `Order.php:4170,6326,6352`; `OrderService.php:2213` | 追加 `is_deleted = 0`（防异常脏数据污染列表与红点提醒） |
| 草稿列表与断点恢复查询 | `application/admin/controller/Order.php` | `draftClientSearch()`、`findUserDraftId()`、`getLatestDraft()` | `4942`, `5325`, `5347` | 追加 `is_deleted = 0` |
| 返单判定与订单写跟进解析 | `application/admin/controller/Order.php`、`OrderService.php` | `checkReturnOrderRule()`、`resolveOrderClientForFollow()`、`resolvePendingOrderClientForFollow()`、`checkClientHasApprovedOrderByAnyPhone()` | `Order.php:2213`; `OrderService.php:368,455,707` | 追加 `is_deleted = 0`（回收单不再触发强制返单，也不可从正常列表发起写跟进） |
| 正常订单详情页 | `application/admin/controller/Order.php` | `details()` | `3463` | 仅查 `is_deleted = 0`；若订单 `is_deleted = 1` 则拒绝并提示「该订单不存在或已移入订单回收」（回收站走独立 `Order/recycleDetails`） |
| 运营成交单 / 检查订单公共 Model | `application/admin/model/ClientOrder.php` | `paginatePersonSearch()`、`aggregateStatsByWhere()`、`sumMoneyByWhere()`、`sumProfitByWhere()` | `25, 53, 81, 90` | 全部方法追加 `->where('o.is_deleted', 0)`（一次覆盖 `PersonOrderService` 与 `CheckOrderService` 列表/统计） |
| 检查订单权限与跟进校验 | `application/admin/service/CheckOrderService.php`、`ClientFollowService.php` | `search()`、`canViewApprovedCheckOrder()` 及跟进映射查询 | `CheckOrderService.php:76,782,963,1035,1155`; `ClientFollowService.php:684` | 全部追加 `is_deleted = 0`（`canViewApprovedCheckOrder` 内存态强校验 `(int)($order['is_deleted'] ?? 0) === 0`） |
| 客户详情历史单 & 成交客户聚合 | `ClientOrderService.php`、`SuccessClientOrderService.php`、`model/Client.php` | 历史审核通过单、最新客户属性、利润汇总/排序、成交时间筛选 | `ClientOrderService.php:37,158`; `SuccessClientOrderService.php:24,50,237,352,464`; `model/Client.php:1133,1153` | 全部追加 `is_deleted = 0` / `o.is_deleted = 0`（间接覆盖 `ClientDetailService:146` 与 `Client.php` 全部成交客户接口） |
| 补录历史单来源订单关联 | `application/admin/controller/HistoryOrder.php` | `add()` POST 与 GET | `143-148`, `266-270` | 校验 `(int)($fromOrder['is_deleted'] ?? 0) === 0`，禁止从回收单关联补录 |
| 数据统计管理 | `application/admin/controller/DataStatistics.php` | 业绩汇总、排行、导出、产品分析 | `116, 298, 331, 957, 3666, 3894` | 全部追加 `is_deleted = 0` / `o.is_deleted = 0` |
| 运营数据 / 个人业绩 | `application/admin/controller/Operator.php` | 订单汇总、团队业绩、产品分析 | `971, 2011, 2155, 2188, 2288, 2901, 5324` | 全部追加 `is_deleted = 0` / `o.is_deleted = 0` |
| 供应链 & 产品利润分摊 | `SupplyChainService.php`、`OrderProductProfitAllocationService.php` | `fetchRows()`、`fetchDetailRows()`、`buildBaseQuery()` | `SupplyChainService.php:467,702`; `OrderProductProfitAllocationService.php:205` | 全部追加 `o.is_deleted = 0` |
| 业绩大屏 / 战报与缓存指纹 | `OrderProfitAchievementService.php`、`AutumnBattleService.php`、`WangchunAchievementService.php` | 利润聚合 + 指纹摘要（`COUNT/SUM/MAX`） | `OrderProfitAchievementService.php:34`; `AutumnBattleService.php:149,182,283`; `WangchunAchievementService.php:390,427` | 全部追加 `is_deleted = 0` / `o.is_deleted = 0`（软删或恢复后指纹自动变化，即时刷新战报缓存） |
| 产品 / 分类销售统计 | `application/admin/controller/Products.php` | 4 组双路查询（主表 + 明细） | `748, 763, 935, 956, 1159, 1184, 1272, 1294` | 8 处全部追加 `is_deleted = 0` / `o.is_deleted = 0` |
| 首页控制面板 | `application/admin/controller/Index.php` | `main()` 订单数、成交数、月度统计 | `96, 97, 126, 141, 153, 178, 186` | 全部追加 `is_deleted = 0`（不擅自改动原有 `status='审核通过'` 历史统计口径） |
| 发货申请选单 | `application/admin/service/ShippingApplyService.php` | `getSelectableOrders()` | `203` | 追加 `->where('o.is_deleted', 0)` |

### 5.2 应禁止对已软删除订单继续写入的入口

| 写入场景 | 文件路径 | 方法 / 行号 | 拦截要求 |
|---|---|---|---|
| 编辑订单（GET 加载 + POST 提交） | `application/admin/controller/Order.php` | `edit()`（`2332, 2459, 2557, 2889, 2915, 2960`） | GET 拒绝加载 `is_deleted=1`；POST 在预检（L2332）及事务 `lock(true)` 锁内（L2889）均校验 `is_deleted === 0`，更新语句补 `->where('is_deleted', 0)` |
| 合同附件上传 | `application/admin/controller/Order.php` | `uploadContractAttachment()`（`6982`） | `$orderId > 0` 时校验 `(int)($order['is_deleted'] ?? 0) === 0`，禁止向回收单上传新附件 |
| 审核通过 / 审核拒绝 / 遗留审核 | `Order.php`、`OrderService.php` | `doPassOrder()`（`3861, 3907`）、`shenhe()`（`4221, 4239`）、`rejectPendingOrder()`（`2061, 2076`） | 校验并条件更新 `is_deleted = 0`，禁止审核已删除订单 |
| 失败订单重新提交 | `application/admin/controller/Order.php` | `resubmitIndex()`（`4059, 4137`） | 补事务内 `lock(true)` + 校验 `check_status === 3 && is_deleted === 0` + 条件更新 `where('check_status', 3)->where('is_deleted', 0)` |
| 草稿保存 / 转正 / 提审 | `application/admin/controller/Order.php` | `add()`（`1322, 1588, 1605, 1630`）、`submitDraft()`（`5067, 5109, 5127`）、`autosaveDraft()`（`5539, 5580, 5689, 5798, 5819, 5826`） | 全链路预检与锁内均要求 `is_deleted = 0` 且 `check_status = 0` |
| 发货申请新建 / 草稿保存 / 正式提交 / 驳回编辑 / 重新提交 / 替代授权 | `application/admin/service/ShippingApplyService.php` | `validateOrderForApply()`（`1428`）、`lockPmSubstituteDraftContext()`（`2758-2765`） | `validateOrderForApply()` 首行强校验 `(int)($order['is_deleted'] ?? 0) !== 0` 则抛异常（自动覆盖 `assertOrderAccessible`、`saveDraft:693`、`submitApply:5758`、`saveRejectedEdit:8211`、`resubmitRejectedApply:8711`）；`lockPmSubstituteDraftContext()` 锁住原订单后同步拒绝 `is_deleted = 1` |

### 5.3 应保留历史读取或受控读取的入口（严禁机械加 `is_deleted = 0`）

| 业务模块 | 文件路径 | 方法 / 行号 | 保留 / 受控策略与理由 |
|---|---|---|---|
| **历史发货申请列表与详情** | `application/admin/service/ShippingApplyService.php` | `getApplyDetailForView()`（`11990-12080`）及全部发货列表/审批/抄送读取 | **完全保留不加原订单 `is_deleted=0`**：发货主子表、轮次快照、审批日志均为独立快照存储，确保已软删审核通过订单的历史发货全链路可追溯 |
| **发货轮次快照历史回填服务** | `application/admin/service/ShippingApplyRoundBackfillService.php` | `997`, `1203` | **保留不排除 `is_deleted`**：历史对账与快照核验工具须能回溯原订单 |
| **合同附件共享引用检测** | `application/admin/service/OrderContractAttachmentService.php` | `isStorageKeyReferencedByOtherOrders()`（`702`） | **严禁加 `is_deleted = 0`**：防止其他订单提交清理 `tmp` 附件时，误删仍被回收站订单引用的物理文件 |
| **合同附件受控预览 / 下载** | `Order.php:7038`、`OrderContractAttachmentService.php:1028-1052` | `serveContractAttachment()`、`resolveAccessibleFile()` | **分态受控**：`is_deleted = 0` 走既有 `canAccessOrder()`；**`is_deleted = 1` 仅允许 `OrderRecycleService::canAccessRecycleBin()`（admin 与郭海波）预览**，屏蔽普通员工、同团队、检查订单跨团队查看人及 `gid=13` |
| **脱敏归属辅助读取** | `application/admin/service/PhonePrivacyService.php` | `loadOrderOwnerRow()`（`1203`）、`loadOrderOwnerMap()`（`1677`） | **不过滤 `is_deleted`**（保证回收站、历史发货、历史通知等调用方能正常判定归属与脱敏）；仅在 `loadOrderOwnerRow()` 的 `field()` 中补充返回 `is_deleted` 供 `HistoryOrder::add()` 业务层拦截 |
| **历史审核通知** | `application/admin/controller/Index.php` | `main()`（`272, 281`）、`getNotifications()`（`530, 539`） | **保留历史记录可查**：通知表有 `order_no` 快照，软删不抹历史通知；点击跳转原详情时由 `Order::details()` 友好提示“该订单已移入订单回收”；恢复订单不重发通知 |
| **订单回收站查询** | 新增 `OrderRecycleService` | `searchRecycleList()`、`getRecycleOrderDetail()` | **互斥查询 `is_deleted = 1`** |

---

## 6. 订单回收页、恢复、永久删除与 `OrderRecycleService` 设计

### 6.1 菜单 `/admin/order/recycleindex.html` 与服务端权限对齐

1. **现状复核**：
   - 本地 `auth_rule` 已存在 `id=386, pid=307(业绩订单), title='订单回收', href='Order/recycleindex', menustatus=1, authopen=0, status=1, sort=57`，但**未授给任何 `auth_group`**。
   - `Order.php` 无 `recycleindex()` 方法，ThinkPHP 路由命中 `Common::_empty()`（`Common.php:209-212`）触发 3 秒 `history.back(-1)` 回退；同时非 `aid=1` 用户会在 `Common::initialize()`（`Common.php:55-66`）因 `auth_rule.id=386` 未授权被拦。
2. **推荐权限与菜单对齐方案（不污染 `group_id=15` 整组）**：
   - **不建议**通过给 `auth_group.group_id=15` 勾选 `386` 来开放菜单——否则线上 `group_id=15` 已有或新增的其他财务账号都会看到「订单回收」菜单。
   - **菜单层（`Index::index()`，`Index.php:29-57`）**：在 `url($val['href'])` 改写前记录原始 `$rawHref`；当 `strtolower($rawHref) === 'order/recycleindex'` 时，**唯一依据 `OrderRecycleService::canAccessRecycleBin()`**（而非 `in_array($vv['id'], $this->adminRules)`）决定是否加入 `$menus[$k]['children']`。这样既不硬编码 `id=386`（防止线上 ID 不同），又能保证 `admin` 与郭海波可见、其他任何人（哪怕后台误勾选了 `386`）均不可见。
   - **公共拦截层（`Common::initialize()`，`Common.php:50-68`）**：参照 `shouldBypassOrderExportChildAuth()`（L193-207）新增 `shouldBypassOrderRecycleAuth()`，仅当控制器为 `order`、动作属于 `['recycleindex', 'recycledetails', 'restore', 'forcedelete']` 且 `OrderRecycleService::canAccessRecycleBin()` 为 `true` 时放行节点检查。
   - **服务层兜底（Fail-Closed）**：上述 4 个接口的 `OrderRecycleService` 入口均**独立执行**实时查库身份校验（`admin.is_open === 1` + 白名单），即使非授权用户直接请求不在 `auth_rule` 中的子接口（`recycleDetails` / `restore` / `forceDelete`），也会直接返回 HTTP `403` / `code=-200`。

### 6.2 新增 `OrderRecycleService` 最小职责与接口设计

严格遵循分层架构（业务规则/事务/锁/日志全部在 `application/admin/service/OrderRecycleService.php`，Controller 只做参数解析与返回 `view`/`json`）：

| 方法名（建议签名） | 最小职责 |
|---|---|
| `resolveCurrentOperator(): array` | 读取 `session('aid')` / `session('username')`，实时查 `admin` 表核验账号存在、`is_open === 1`、用户名一致（复用 `PhonePrivacyService` 实时身份校验思路） |
| `getApprovedDeleteWhitelistIds(): array` | 返回 `[1, (int)config('...')]`（本地默认为 `[1, 393]`，建议从配置读取郭海波线上确认后的 ID，严禁回退 `group_id=15`） |
| `canDeleteApprovedOrder(?array $op = null): bool` | 仅当 `$op['valid'] && in_array($op['admin_id'], getApprovedDeleteWhitelistIds(), true)` |
| `canDeleteFailedOrder(?array $op = null): bool` | 同上（仅 `admin` 与郭海波） |
| `canAccessRecycleBin(?array $op = null): bool` | 同上（仅 `admin` 与郭海波；控制菜单、列表、只读详情、恢复、回收单附件预览） |
| `canForceDeleteOrder(?array $op = null): bool` | 严格校验 `$op['valid'] && $op['admin_id'] === 1 && $op['username'] === 'admin'` |
| `classifyOrderForDelete(array $order): string` | 返回 `CLASS_APPROVED` / `CLASS_PENDING` / `CLASS_TRUE_DRAFT` / `CLASS_TRUE_FAILED` / `CLASS_UNKNOWN_CONFLICT`（落实第 2.2 节从严规则） |
| `checkPhysicalDeleteBlockers(int $orderId): array` | 事务锁内执行全量关联阻断检查，返回 `['blocked' => bool, 'reasons' => string[], 'counts' => array]`（供 `check_status=3` 物理删除与回收站 `forceDelete` 共用） |
| `deleteOrder(int $orderId, string $reason = ''): array` | 供 `Order::del()` 调用（仅 POST）：事务内 `lock(true)` 读主单 → 分类 → `CLASS_APPROVED` 走软删除；`CLASS_TRUE_FAILED` 校验权限+关联阻断后走物理删除；`CLASS_PENDING`/`CLASS_TRUE_DRAFT`/`CLASS_UNKNOWN_CONFLICT` 一律拒绝；写脱敏日志 |
| `deleteDraft(int $orderId): array` | 供 `Order::deleteDraft()` 调用（仅 POST）：事务内 `lock(true)` 读主单 → 校验 `CLASS_TRUE_DRAFT && is_deleted===0 && pr_user_id===$aid` → 检查无异常发货关联 → 物理删 `crm_order_item` 与 `crm_client_order` |
| `searchRecycleList(array $params): array` | 校验 `canAccessRecycleBin()`；仅查 `is_deleted = 1`；支持按 `order_no`、`cname`、`pr_user`、`team_name`、`deleted_at` 范围筛选，默认 `ORDER BY deleted_at DESC, id DESC`（命中 `idx_is_deleted_deleted_at`）；批量补 `deleted_by_name` 与产品明细快照；结果强制经 `PhonePrivacyService::maskOrderList()` 脱敏，并对 `delete_reason` 做 `PhonePrivacyService::maskStructuredText()` 兜底 |
| `getRecycleOrderDetail(int $orderId): array` | 校验 `canAccessRecycleBin()`；仅允许读取 `is_deleted = 1` 订单；复用只读详情组装逻辑并强制 `PhonePrivacyService::maskOrderRow()` 脱敏；附加 `deleted_by_name`、`deleted_at`、`delete_reason`（脱敏）及只读横幅标志 |
| `restoreOrder(int $orderId, string $restoreNote = ''): array` | 校验 `canAccessRecycleBin()`；事务内 `lock(true)` 读主单 → 校验 `is_deleted === 1`（幂等拒绝已恢复）→ 备份原 `deleted_by`/`deleted_at`/`delete_reason` → 更新 `is_deleted=0, deleted_by=NULL, deleted_at=NULL, delete_reason=NULL`（**原样保留 `order_no`、`pr_user`、`check_status`、`audit_*`、明细、附件、拒绝历史；不重审、不发通知**）→ 同事务写 `crm_operation_log`（含原删除人/时间/原因） |
| `forceDeleteOrder(int $orderId, string $confirmOrderNo, string $note = ''): array` | 校验 `canForceDeleteOrder()`（仅 `admin(1)`）→ 事务内 `lock(true)` 读主单 → 校验 `is_deleted === 1` → 精确比对 `trim($confirmOrderNo) === trim($order['order_no'])` → 执行 `checkPhysicalDeleteBlockers($orderId)`（任一关联 > 0 即回滚阻断）→ 软删关联通知、清拒绝历史、删明细与主单 → 同事务写 `crm_operation_log` 脱敏全量摘要 |

### 6.3 物理删除（`check_status=3` 与永久删除）影响与关联阻断边界

基于本地库 `information_schema` 外键与全表只读实测：

| 关联表 | 关联字段 | 外键 / 级联 | 本地行数与孤儿现状 | 审核通过软删除影响 | 物理删除 / 永久删除阻断与清理边界 |
|---|---|---|---|---|---|
| `crm_order_item` | `order_id` → `crm_client_order.id` | **`fk_item_order` (`ON DELETE CASCADE`, `ON UPDATE CASCADE`)** | 411 行 / 390 单（含 **223 条历史孤儿**，本次**不清理**） | 完整保留，恢复即用 | 物理删主单前先锁定明细并显式删除，避免无感知级联破坏发货明细引用 |
| `crm_shipping_apply` | `order_id`, `order_no` | 无外键 | 11 行（正常 8 + 软删 3；`status`: 0草稿6条、20撤回/取消2条、50已审批3条），全关联 `check_status=2` | 完整保留，历史发货不受影响 | **硬阻断（不过滤 `is_deleted` 与 `status`）**：只要 `WHERE order_id = :id` 计数 `> 0`，**一律禁止物理/永久删除**（含已取消、已撤回、已软删除的发货申请） |
| `crm_shipping_apply_item` | `order_id`, `order_item_id` | 无外键 | 12 行（含 1 条历史孤儿 `order_item_id`，**不清理**） | 完整保留 | **硬阻断**：同时查 `WHERE order_id = :id` 及 `WHERE order_item_id IN ($itemIds)`，任一 `> 0` 禁止删除 |
| `crm_shipping_pm_substitute` | `order_item_id` | 无外键 | 1 行 | 完整保留 | **硬阻断**：查 `WHERE order_item_id IN ($itemIds)`，`> 0` 禁止删除 |
| `crm_shipping_apply_round_snapshot` / `task` / `log` / `cc` | 经 `shipping_apply_id` 间接关联 | 无外键 | 4 / 12 / 27 / 0 行 | 完整保留 | 由 `crm_shipping_apply` 阻断自然覆盖（无主申请则不可能有合法子表追溯需求） |
| `crm_client_history_order` | `order_no` | 无外键 | 16 行（本地与 `crm_client_order.order_no` 重叠为 `0`） | 无影响 | 若存在 `is_deleted=0` 且 `order_no` 相同记录可作为额外核对提醒（通常编号体系独立） |
| `crm_order_reject_history` | `order_id` | 无外键 | 16 行（全关联 `check_status=3`，0 孤儿） | 完整保留 | 通过全部阻断检查后，物理删单同事务内将其摘要写入 `crm_operation_log` 再物理删除，避免新增孤儿 |
| `crm_order_notifications` | `order_id`, `order_no` | 无外键 | 544 行（含 8 条历史孤儿，**不清理**） | 保留历史通知；恢复不重发 | 通过阻断后，物理删单同事务内仅对该 `order_id` 的通知置 `is_deleted = 1`（软删通知），不产生新的悬空未读提醒 |
| `crm_leads` | 经 `contact` 关联 | 无外键 | — | 不改回 `issuccess=-1` | 同现有 `Order::del()`（L3745 注释），不联动改客户成交态，避免误伤同客户其他订单或手工成交申请 |
| 附件文件（`contract_attachments` 9 单、`wechat_receipt_image` 158 单、`inquiry_assign_image` 156 单） | JSON 字段 | 文件系统 | — | **严禁删任何磁盘文件** | 软删除绝不删文件；审核失败物理删除与永久删除首期建议**保守保留磁盘文件**（尤其公网图片可能多单复用），合同附件共享检测 `isStorageKeyReferencedByOtherOrders` 保持不过滤 `is_deleted` |

> **历史孤儿数据边界**：本次实施**不清理**本地/线上既有的 223 条 `crm_order_item`、1 条 `crm_shipping_apply_item`、8 条 `crm_order_notifications` 历史孤儿数据；所有清理与阻断 SQL 严格限定在当前目标 `order_id` 及该订单自身的 `$itemIds` 范围内，避免被历史孤儿干扰。

### 6.4 脱敏与操作日志设计

1. **脱敏一致性**：
   - `PhonePrivacyService::FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395]`（`PhonePrivacyService.php:14`），郭海波（`393`）**不在其中**。
   - 回收站列表与详情分别强制调用 `PhonePrivacyService::maskOrderList()` 与 `PhonePrivacyService::maskOrderRow()`，郭海波查看他人订单时手机号与客户名称数字保持严格脱敏。
   - 回收站详情页响应头继续由 `Common::initialize()`（L43-46）输出 `Cache-Control: private, no-store, no-cache, must-revalidate`。
2. **操作日志（复用 `crm_operation_log`）**：
   - `leads_id = 0`、`main_phone = NULL`（**严禁写明文手机号**）、`user_id = $op['admin_id']`、`oper_user = $op['username']`、`created_at = $now`。
   - `oper_type` 枚举：`订单软删除`、`审核失败订单物理删除`、`订单恢复`、`订单永久删除`。
   - `description` 存结构化 JSON，包含：`order_id`、`order_no`、`check_status`、`status`、`pr_user`、`team_name`、`money`、`profit`、`cname_masked`（经 `PhonePrivacyService::maskCustomerName()` 脱敏）、`reason`（经 `PhonePrivacyService::maskStructuredText()` 脱敏防自由文本带入手机号）；其中**`订单恢复` 日志必须额外记录恢复前快照**：`prev_deleted_by`、`prev_deleted_by_name`、`prev_deleted_at`、`prev_delete_reason`（脱敏），确保清空软删除字段后历史删除轨迹永不丢失。

---

## 7. 并发与事务方案

### 7.1 关键结论：仅给删除接口加行锁**不够**！

以当前真实源码为证，若只给 `Order::del()` / `Order::deleteDraft()` 加 `SELECT ... FOR UPDATE`，以下 **5 条并发写入竞态仍会导致脏数据或误删**：

1. **竞态 1（高危）：草稿删除 / 定时清理 vs `Order::add()` 草稿转正**
   - 证据：`Order::add()`（`Order.php:1588, 1630`）先无锁读取 `$draftOrder`，随后直接执行 `Db::name('crm_client_order')->where('id', $draftId)->update($data)`（无 `lock(true)`、无 `where('check_status', 0)`、无 `where('is_deleted', 0)`）。
   - 同时 `clear_order_drafts.php`（L40-54）先无锁取 500 个 `$ids`，随后事务内直接按 `whereIn('id', $ids)` 硬删。
   - 结果：若草稿在 `clear_order_drafts.php` 查出 `$ids` 后被 `Order::add()` / `submitDraft()` 转正为 `check_status=1`，定时脚本会直接物理删掉刚刚正式提交的订单！
2. **竞态 2（高危）：`Order::del()` 物理删失败单 vs `Order::resubmitIndex()` 重新提交**
   - 证据：`Order::resubmitIndex()`（`Order.php:4059, 4137-4139`）在事务外读取 `$order`，事务内更新仅写 `->where('id', $id)->update($updateData)`，**无 `lock(true)`、无 `where('check_status', 3)`、无 `where('is_deleted', 0)`**。
   - 结果：若同时重提与删除/审核，状态机可能发生覆盖或对已删除/已变态订单错误回写 `check_status=1`。
3. **竞态 3（中高危）：`Order::del()` 软删审核通过单 vs `Order::edit()` 编辑保存**
   - 证据：`Order::edit()`（`Order.php:2889-2924`）虽然已对 `crm_client_order` 执行 `lock(true)`，但锁内**未检查 `is_deleted === 0`**，且更新语句 `->where('id', $id)->update($data)` 与明细 `delete+insertAll` 未阻止已软删订单。
   - 结果：`del()` 软删提交后，`edit()` 获得行锁仍会继续覆盖主表字段并重建 `crm_order_item`！
4. **竞态 4（中高危）：`Order::del()` 软删审核通过单 vs `ShippingApplyService` 发货草稿保存 / 提交 / 驳回编辑 / 重提 / 替代授权**
   - 证据：`ShippingApplyService` 的 `saveDraft`（L685）、`submitApply`（L5757 via `lockOrderForShippingSubmit:4201`）、`saveRejectedEdit`（L8204）、`resubmitRejectedApply`（L8710）、`lockPmSubstituteDraftContext`（L2758）**全部已经按统一锁序先对 `crm_client_order` 执行 `lock(true)`**，但 `validateOrderForApply()`（L1428）和 `lockPmSubstituteDraftContext()` 均**未检查 `is_deleted === 0`**！
   - 结果：若不补锁内 `is_deleted === 0` 校验，`del()` 软删提交后，并发的发货提交拿到行锁仍会为已回收订单创建出新的发货申请。
5. **竞态 5（防御性）：审核通过 / 拒绝 vs 软删除 / 状态变更**
   - 证据：`Order::doPassOrder()`（`Order.php:3907`）与 `OrderService::rejectPendingOrder()`（`OrderService.php:2076`）使用条件更新 `where('id', ...)->where('check_status', 1)` 但未带 `where('is_deleted', 0)`；虽然正常规则下待审核订单不可删，但补齐 `->where('is_deleted', 0)` 可与删除侧形成完整闭环，防止任何历史异常状态被并发审核。

### 7.2 最小并发协同与统一锁序方案（零死锁设计）

**全局统一锁序**（与 `ShippingApplyService` 现有锁序 100% 兼容，彻底避免 AB-BA 死锁）：
> **第 1 步：`crm_client_order`（按主键 `id` 升序 `lock(true)`） → 第 2 步：`crm_order_item`（按 `order_id`、`id ASC` `lock(true)`） → 第 3 步：关联子表检查/写入（`crm_shipping_apply` / `crm_order_reject_history` / `crm_order_notifications` / `crm_operation_log`）**。

各写入入口最小协调改造清单：

| 写入入口 | 现有锁情况 | 最小协调改造 |
|---|---|---|
| `OrderRecycleService::deleteOrder()`（软删 / 失败单物理删） | 新增 | 事务内先锁 `crm_client_order(id)` → 锁内判状态、判权限、判 `is_deleted===0`；物理删分支再锁 `crm_order_item` 并检查发货关联 → 执行更新/删除 + 写日志 → 提交 |
| `OrderRecycleService::deleteDraft()` | 原无锁 | 事务内先锁 `crm_client_order(id)` → 锁内判 `CLASS_TRUE_DRAFT && is_deleted===0 && pr_user_id===$aid` + 无发货关联 → 物理删明细与主单 |
| `OrderRecycleService::restoreOrder()` / `forceDeleteOrder()` | 新增 | 事务内先锁 `crm_client_order(id)` → 锁内复核 `is_deleted===1`（防重复恢复/重复永久删除）；`forceDelete` 锁 `crm_order_item` 后执行发货关联硬阻断 → 清理 + 写日志 |
| `public/cron/clear_order_drafts.php` | 原无锁批量硬删 | 查出候选 `$ids` 后，事务内**按 `id ASC` 对候选行执行 `lock(true)` 重读**，在 PHP/SQL 双重过滤出仍满足 `check_status=0 AND is_deleted=0 AND status IN ('草稿','')` 且无发货关联的 `$safeIds`，仅删除 `$safeIds`（被并发转正的订单安全跳过并记日志） |
| `Order::edit()` POST（`Order.php:2889`） | **已有 `lock(true)`** | 仅需在 L2890 锁内增加 `if ((int)($lockedOrderForPhone['is_deleted'] ?? 0) !== 0) throw ...`，并在 L2915 追加 `->where('is_deleted', 0)` |
| `Order::add()` 草稿转正（`Order.php:1588,1630`） | 原无锁 | 事务内对 `$draftId` 改用 `->where('id', $draftId)->where('check_status', 0)->where('is_deleted', 0)->lock(true)->find()`；更新带 `where('check_status', 0)->where('is_deleted', 0)` 并校验受影响行数 |
| `Order::submitDraft()`（`Order.php:5109`） / `autosaveDraft()`（`Order.php:5798`） | **已有 `lock(true)`** | 仅在锁内查询与 `update()` 追加 `->where('is_deleted', 0)` |
| `Order::resubmitIndex()`（`Order.php:4137`） | 原无锁 | 事务内加 `->where('id', $id)->lock(true)->find()`，复核 `check_status === 3 && is_deleted === 0`，更新带 `->where('check_status', 3)->where('is_deleted', 0)` |
| `Order::doPassOrder()`（`Order.php:3907`） & `OrderService::rejectPendingOrder()`（`OrderService.php:2076`） | 条件更新 | 查询与条件 `update()` 追加 `->where('is_deleted', 0)` |
| `ShippingApplyService` 全部写入口（`saveDraft` / `submitApply` / `saveRejectedEdit` / `resubmitRejectedApply` / `lockPmSubstituteDraftContext`） | **已有 `lock(true)`** | 仅需在 `validateOrderForApply()`（L1428）与 `lockPmSubstituteDraftContext()`（L2762）增加 `(int)($order['is_deleted'] ?? 0) !== 0` 拒绝即可自动完成全部并发串行防护！ |

---

## 8. 预计修改文件清单与具体修改目的

预计涉及 **32 个文件**（**新增 2 个 + 修改 30 个**；不含非运行备份副本 `Order - 最重要的一次备份副本.php` 与历史回填工具 `ShippingApplyRoundBackfillService.php`）：

### 8.1 新增文件（2 个）

| # | 文件路径 | 分层 | 具体职责 |
|---|---|---|---|
| 1 | `application/admin/service/OrderRecycleService.php` | Service | 承载状态从严识别、删除/回收/恢复/永久删除专用权限校验（实时查库 `is_open=1`）、软删除、审核失败物理删除（含关联阻断）、草稿物理删除校验、回收站分页与只读详情、恢复、永久删除硬阻断、脱敏操作日志 |
| 2 | `application/admin/view/order/recycleindex.html` | View | 「业绩订单 → 订单回收」Layui 列表页：筛选、脱敏字段展示、查看只读详情、恢复、仅 `admin` 可见的二次输入完整 `order_no` 永久删除弹窗 |

### 8.2 修改现有文件（30 个）

| # | 文件路径 | 分层 | 具体修改目的 |
|---|---|---|---|
| 3 | `application/admin/controller/Order.php` | Controller | ① `del()`、`deleteDraft()` 补 `isPost()` 并下沉转发至 `OrderRecycleService`；② 新增 `recycleindex()`、`recycleDetails()`、`restore()`、`forceDelete()` 仅编排转发；③ `index`/`exportindex`/`failedindex`/`personindex`/`collabIndex` 下发服务端删单显隐布尔变量；④ 全部正常读/写入口补 `is_deleted=0` 与锁内状态校验（详见第 5、7 节） |
| 4 | `application/admin/controller/Common.php` | Controller | `initialize()` 新增 `shouldBypassOrderRecycleAuth()`，仅对 `OrderRecycleService::canAccessRecycleBin()` 放行 `Order/recycleindex` 及 3 个配套子接口节点检查，避免给 `group_id=15` 整组授权 |
| 5 | `application/admin/controller/Index.php` | Controller | ① `index()` 左侧菜单中 `Order/recycleindex` 唯一按 `OrderRecycleService::canAccessRecycleBin()` 控制显隐；② `main()` 7 处订单统计补 `is_deleted=0` |
| 6 | `application/admin/controller/DataStatistics.php` | Controller | 6 处业绩汇总/排行/导出/产品分析订单查询补 `is_deleted=0` / `o.is_deleted=0` |
| 7 | `application/admin/controller/Operator.php` | Controller | 7 处运营统计、团队业绩、产品分析查询补 `is_deleted=0` / `o.is_deleted=0` |
| 8 | `application/admin/controller/Products.php` | Controller | 8 处产品与分类销量统计查询补 `is_deleted=0` / `o.is_deleted=0` |
| 9 | `application/admin/controller/HistoryOrder.php` | Controller | `add()` POST（L143-148）与 GET（L266-270）校验来源订单 `is_deleted === 0`，禁止关联回收单补录历史订单 |
| 10 | `application/admin/service/OrderService.php` | Service | `resolveOrderClientForFollow`、`resolvePendingOrderClientForFollow`、`checkClientHasApprovedOrderByAnyPhone`、`rejectPendingOrder`、`getFailedOrderReminderSummary` 补 `is_deleted=0`；**不改 `canManageAllOrders()`** |
| 11 | `application/admin/service/OrderExportService.php` | Service | `filterVisibleOrderIdsForAdmin()`（L592）与 `buildBaseQuery()`（L733）补 `is_deleted=0`，排除回收单导出及 `getOrderItems` 明细读取 |
| 12 | `application/admin/service/OrderContractAttachmentService.php` | Service | `resolveAccessibleFile()`（L1028）对 `is_deleted=1` 订单仅允许 `OrderRecycleService::canAccessRecycleBin()` 预览；**保持 `isStorageKeyReferencedByOtherOrders()`（L702）不过滤 `is_deleted`** |
| 13 | `application/admin/service/ShippingApplyService.php` | Service | `getSelectableOrders()`（L203）补 `o.is_deleted=0`；`validateOrderForApply()`（L1428）与 `lockPmSubstituteDraftContext()`（L2762）锁内拒绝 `is_deleted=1`；**历史发货列表与 `getApplyDetailForView` 保持完全可追溯** |
| 14 | `application/admin/service/CheckOrderService.php` | Service | `search()`（L76）、`canViewApprovedCheckOrder()`（L782）及 L963/1035/1155 补 `is_deleted=0` |
| 15 | `application/admin/service/ClientFollowService.php` | Service | L684 关联订单校验补 `is_deleted=0` |
| 16 | `application/admin/service/ClientOrderService.php` | Service | L37、L158 客户历史审核通过单与最新属性查询补 `is_deleted=0` |
| 17 | `application/admin/service/SuccessClientOrderService.php` | Service | L24、50、237、352、464 成交客户利润/时间聚合全部补 `o.is_deleted=0` |
| 18 | `application/admin/service/SupplyChainService.php` | Service | `fetchRows()`（L467）与 `fetchDetailRows()`（L702）补 `o.is_deleted=0` |
| 19 | `application/admin/service/OrderProductProfitAllocationService.php` | Service | `buildBaseQuery()`（L205）补 `o.is_deleted=0` |
| 20 | `application/admin/service/OrderProfitAchievementService.php` | Service | L34 业绩利润聚合补 `is_deleted=0` |
| 21 | `application/admin/service/AutumnBattleService.php` | Service | L149、182、283 战报聚合及缓存指纹补 `o.is_deleted=0` |
| 22 | `application/admin/service/WangchunAchievementService.php` | Service | L390、427 战报聚合及缓存指纹补 `o.is_deleted=0` |
| 23 | `application/admin/service/PhonePrivacyService.php` | Service | `loadOrderOwnerRow()`（L1203）的 `field()` 增加 `is_deleted` 列，**不加过滤条件** |
| 24 | `application/admin/model/ClientOrder.php` | Model | `paginatePersonSearch()`、`aggregateStatsByWhere()`、`sumMoneyByWhere()`、`sumProfitByWhere()` 统一追加 `o.is_deleted=0` |
| 25 | `application/admin/model/Client.php` | Model | L1133、L1153 成交时间筛选 `EXISTS` 子查询补 `AND o.is_deleted = 0` |
| 26 | `application/admin/view/order/index.html` | View | L591 删除按钮改用 `$canDeleteApprovedOrder`（移除 `gid=13/15`），弹窗改为软删除移入订单回收提示并支持原因输入 |
| 27 | `application/admin/view/order/exportindex.html` | View | L644、L654 两处删除按钮改用 `$canDeleteApprovedOrder`（移除 `gid=13/15`），同步软删除确认文案 |
| 28 | `application/admin/view/order/failedindex.html` | View | L507 删除按钮改用 `$canDeleteFailedOrder`（移除 `gid=15`），明确提示审核失败单物理删除不可恢复 |
| 29 | `application/admin/view/order/personindex.html` | View | L608 删除按钮统一改用 `$canDeleteApprovedOrder` 并调整软删除提示文案 |
| 30 | `application/admin/view/order/collabindex.html` | View | L554 删除按钮统一改用 `$canDeleteApprovedOrder` 并调整软删除提示文案 |
| 31 | `application/admin/view/order/details.html` | View | 按 `$isRecycledOrder` 展示“已移入订单回收（只读）— 删除人/删除时间/删除原因”顶部横幅 |
| 32 | `public/cron/clear_order_drafts.php` | Cron | 选单与事务内 `lock(true)` 重检双重过滤 `check_status=0 AND is_deleted=0 AND status IN ('草稿','')` 且无发货关联，跳过并发转正或状态冲突记录并记录日志 |

---

## 9. 本地验证计划与上线顺序

### 9.1 本地验证计划（第二阶段实施后执行）

| 编号 | 验证场景 | 预期结果 |
|---|---|---|
| **V1** | 四种状态删除分流与权限矩阵 | ① `check_status=0` 草稿：仅本人可经 `deleteDraft` 物理删，不进回收站；直调 `Order/del` 被拒；② `check_status=1` 待审核：任何账号（含 `admin` 与郭海波）直调 `Order/del` 或 `deleteDraft` 一律被拒；③ `check_status=3` 审核失败：仅 `admin(1)` 与郭海波（`393`）可物理删（无发货等阻断），不进回收站；叶诗龙（`392`）、其他财务、负责人/创建人直调被拒；④ `check_status=2` 审核通过：仅 `admin(1)` 与郭海波（`393`）可软删进回收站，明细与附件保留；叶诗龙、其他财务、负责人/创建人/协同人直调被拒；GET 请求一律被拒 |
| **V2** | 历史状态冲突 Fail-Closed 防护 | 构造测试数据（本地测试后回滚）：① `check_status=0, status='审核通过'` 或 `status='3'` 命中已审核特征，不被 `deleteDraft` 或 `clear_order_drafts.php` 物理删；② `check_status=0, status='待审核'` 或未知 `status` 被拒绝删除且定时脚本跳过并写异常日志；③ `check_status=2, status='待审核'` 正常走软删除 |
| **V3** | 共享权限零误伤回归 | 叶诗龙（`gid=13, 392`）与财务角色仍可正常访问订单列表全量数据、导出订单、编辑订单、查看合同附件、客户管理，仅失去删除按钮与删单/回收权限 |
| **V4** | 订单回收菜单、列表、只读详情与脱敏 | ① `admin(1)` 与郭海波（`393`）左侧可见「订单回收」且点击正常打开（不再跳控制面板或报空操作）；② 非授权账号无菜单且直调 `recycleindex`/`recycleDetails`/`restore`/`forceDelete` 全返 403/拒绝；③ 郭海波看非本人订单的手机号与客户名数字严格脱敏；④ `crm_operation_log` 无明文手机号（含自由文本 `delete_reason` 中故意输入手机号时亦被脱敏） |
| **V5** | 恢复与审计留痕 | 恢复软删除订单后：`is_deleted=0` 且删除元数据清空；原 `order_no`、负责人、`check_status=2`、`audit_*`、明细、附件、拒绝历史完整保留；不重新审核、不新增 `crm_order_notifications`；`crm_operation_log` 完整保留恢复前的 `prev_deleted_by`/`prev_deleted_at`/`prev_delete_reason` |
| **V6** | 永久删除硬阻断与二次确认 | ① 郭海波（`393`）调 `forceDelete` 被拒；② `admin(1)` 对 `is_deleted=0` 正常单调 `forceDelete` 被拒；③ `admin(1)` 输错 `confirm_order_no` 被拒；④ `admin(1)` 对存在任意 `crm_shipping_apply`（含已软删/已取消）或 `crm_shipping_apply_item` / `crm_shipping_pm_substitute` 的回收单调 `forceDelete` 被明确阻断；⑤ 无任何阻断关联的回收单输入完整 `order_no` 后物理删除成功并写入脱敏摘要日志 |
| **V7** | 全站正常过滤与历史发货追溯 | 软删已审核订单后：订单列表、我的订单、协同人、导出、`getOrderItems`、检查订单、运营成交单、客户历史单与成交利润、数据统计、运营数据、供应链、产品排行、战报大屏（缓存自动刷新）、首页看板、新建发货选单均即时排除；**但该订单既有历史发货申请列表与详情、审批日志、轮次快照 100% 正常展示**；恢复后所有业务数据立即还原 |
| **V8** | 并发竞态与定时清理防误删 | ① 并发软删 + 发货提交（或编辑保存）：事务行锁串行化，不产生孤立新发货单或覆写已删单；② 并发草稿转正 + `deleteDraft`/`clear_order_drafts.php`：转正后不被物理误删；③ 重复软删/重复恢复返回友好幂等提示，不覆盖原删除时间戳 |

### 9.2 推荐上线顺序

1. **上线前只读核验（线上库，由用户手动执行）**：
   - 核验郭海波真实 `admin_id`、`group_id`、`is_open`；
   - 核验 `crm_client_order` 4 个字段与 2 条复合索引（`idx_is_deleted_deleted_at`、`idx_deleted_check_ordertime`）均已到位；
   - 核验线上 `(check_status, status)` 分布是否存在遗留 `'审核通过'`/`'3'` 或未知冲突值；
   - 核验 `auth_rule` 中 `href = 'Order/recycleindex'` 节点存在且启用（无需勾给任何 `auth_group`）。
2. **代码灰度与发布**：
   - 确认白名单配置与线上郭海波 `admin_id` 一致；
   - 发布第二阶段 PHP/模板/定时脚本代码，并清理 ThinkPHP 模板与路由缓存（`runtime/temp`）；
   - 核对宝塔计划任务指向的 `public/cron/clear_order_drafts.php` 已同步更新。
3. **线上冒烟验收**：
   - 用 `admin` 与郭海波核验左侧「订单回收」菜单、列表、只读详情脱敏；
   - 用非白名单账号（如叶诗龙及普通销售）核验订单页无删除按钮且直调 `Order/del`、`Order/recycleindex` 返回拒绝；
   - 观察 `clear_order_drafts.log` 次日运行日志无异常报错。
4. **安全回退顺序**：先回退代码；若上线后已产生 `is_deleted = 1` 记录，回退前务必先核查这部分记录归属，**切勿直接删除 `is_deleted` 列**以免被删订单批量复活回业绩统计。

---

## 10. 实际阻断项与确需业务决定的问题

> 已明确的四类状态删除规则（草稿物理删、待审核不可删、审核失败仅 admin/郭海波带阻断物理删、审核通过仅 admin/郭海波软删进回收站）不再重复列入待确认项。

### 10.1 上线前必须解决的实际阻断项

1. **【硬阻断 1】线上环境郭海波 `admin_id` 须单独核验**  
   - 本地库确认为 `admin_id = 393`，但未连接线上库。二阶段写入代码白名单（或配置文件）前，须先确认线上 `admin` 表中郭海波的实际 `admin_id` 与启用状态，防止线上 ID 漂移导致本人无权或误授他人。
2. **【硬阻断 2】线上 `crm_client_order` 索引与历史 `status` 分布复核**  
   - 本地已核实 4 字段与 2 条复合索引完整且 `status` 仅含 `'草稿'`/`'待审核'`；上线发布前需确认线上库的两条复合索引均已创建，并只读排查线上是否存在 `check_status != 2` 却 `status IN ('审核通过', '3')` 或其他异常状态组合。
3. **【硬阻断 3】线上 `auth_rule` 的 `Order/recycleindex` 菜单记录确认**  
   - 本地存在 `id=386, pid=307, href='Order/recycleindex', menustatus=1, status=1`；需确认线上 `auth_rule` 同样存在该有效记录（代码将按 `href` 匹配而非硬编码 `id=386`）。

### 10.2 确需业务在实施前拍板的 2 个细节问题

1. **回收站筛选条件中是否对非完整手机号白名单账号（如郭海波）开放 `contact` 手机号搜索？**  
   - 若开放 `contact LIKE '%xxx%'`，理论上存在通过逐位试探反推他人完整手机号的隐私风险；
   - **建议**：回收站默认支持按「订单编号、客户名称（不含完整手机号反推）、负责人、团队、删除时间」筛选，`contact` 精确/模糊搜索仅对 `PhonePrivacyService::hasFullPhonePrivilege()`（如 `admin`）开放或直接不提供。
2. **无发货关联订单永久删除（及审核失败单物理删除）时，私有目录 `runtime/storage/contract_attachments/` 合同物理文件是否保留？**  
   - **建议**：首期采取保守策略——仅删除数据库记录并在 `crm_operation_log` 保留脱敏摘要，**不物理 unlink 磁盘文件**（零误删共享文件风险，且保留事后应急审计底稿）；公网图片 `wechat_receipt_image` / `inquiry_assign_image` 同样不删除磁盘文件。
