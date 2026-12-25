# 内贸版 CRM「运营管理 → 我的询盘 → 导出全部数据」大批量导出 504 实施与验收报告

> **重要状态声明**：本次交付**仅在本地工作区完成代码实施与本地自动化验证**，未修改生产 Nginx/PHP 超时、未修改生产数据库表结构或索引、未修改生产 Supervisor 配置、未操作线上服务、未执行 `git commit` 或 `git push`。**线上环境尚未发布生效，需按第 6 节部署上线并启动常驻导出 Worker 后方可认为线上修复完成。**

---

## 1. 工作区核验与文件变更清单

| 核验项 | 实际结果 |
|---|---|
| **实际工作区路径** | `f:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| **Git 当前分支** | `master` |
| **Git HEAD** | `f42b6f3561f9ef3e9d9a12ad776550766a3e5013`（`阶段性完成内贸CRM客户及订单电话号码脱敏、权限保护与安全修复`） |
| **项目身份确认** | 内贸版 CRM（`config/database.php`：`database='crmneimao'`；`config/cache.php`：`prefix='crm_in_'`, Redis `127.0.0.1:26739`, `select=1`；ThinkPHP 5.1，`application/admin/`） |
| **原有未提交改动处理** | 动手前 `git status` 仅存在未跟踪文件 `我的询盘_大批量Excel导出504_只读分析报告.md`（无其他已修改/暂存文件），已完整原样保留，未覆盖、未回退 |

### 1.1 实际新建 / 修改的业务文件

严格遵循本项目 `application/` 分层架构（`Controller → Service → Model`）：

| 文件路径 | 变更类型 | 职责与核心改动 |
|---|---|---|
| `application/admin/service/StreamingXlsxWriter.php` | **新建** | 原生 `XMLWriter::openURI()` + `ZipArchive::addFile()` 流式 XLSX 写入器；每 500 行落盘 flush，O(1) 恒定内存；12 列固定合理宽度（彻底取消 `setAutoSize`）；全单元格 `t="inlineStr"` + 文本格式 `@`(`numFmtId=49`)，首字符（含去前导空白）为 `=`/`+`/`-`/`@`/`\t`/`\r` 时追加 `quotePrefix="1"` 防公式注入；清洗 XML 1.0 非法控制字符与异常 UTF-8；写实例隔离临时文件（`*.sheet.tmp`/`*.zip.tmp`），支持打包前/落盘前租约回调，校验 ZIP 完整性后直接 `rename`（**移除先 `unlink` 再 `rename`，默认 `allowOverwrite=false` 禁止覆盖已有可下载文件**），失败清理本实例半成品 |
| `application/admin/service/OperatorInquiryExportService.php` | **新建** | 运营「我的询盘」导出专用领域 Service（无 HTTP/Session 副作用）：参数提取与标准化；实时校验操作者有效性及 `Operator/perList` 菜单权限；构建与 `perSearch` 完全等价的纯 `Db::table('crm_leads')` 查询（参数化 `EXISTS` 替代 `contact` 超大 `IN`、返单排除、产品 ID/文本双存法、团队 `OrgWhereHelper`、`at_time`/`to_kh_time` 双时间字段、参数化 `FIND_IN_SET` 端口约束）；预载 `admin.username -> team_name` 映射；按 `c.id DESC` 主键游标（先锁定 `$maxId` 上界）每批 1000 条查询 13 个必要字段并单批查询 `crm_contacts`；每批经 `PhonePrivacyService` 脱敏后流式写入 XLSX；支持批次回调返回 `false` 或抛异常立即中止及 `on_before_zip`/`on_before_publish` 租约校验钩子 |
| `application/admin/service/OperatorExportTaskService.php` | **新建** | 异步任务编排 Service：Redis 连接统一读取 `config/cache.php`（兼容 Redis 3.0~7.x，Lua 均使用 `HMSET`）；32 位加密随机 `task_id`；先绑定 `owner:{taskId}` 再原子入队；单用户并发防重（同筛选条件幂等复用 `reused=true`，异筛选条件返回 `429`）；全局排队上限 `50`；**任务级 Fencing**：每次领取生成独立 16 位 `lease_token` 与隔离产物路径 `export_<taskId>_a<attempt>_<leaseToken>_r<round>.xlsx`，`verifyTaskLease`/`renewTaskLease`/`completeTask`/`failTask` 均在 Redis Lua 中强校验 `status`/`worker_id`/`lease_token`/`lease_expire_at > now`，通过 `completeTask` Lua 原子提交 `file_key` 指针发布可下载文件（含同归属幂等重放）；`reclaimStaleTasks` 按过期 `old_lease_token` 精确清理；`removeAttemptFiles`/`removeTaskFiles` 核验任务与已发布文件归属；`cleanupExpiredFiles` 保护活跃有效租约任务临时文件（超 600s 也不删）并在 Redis 不可用时保守跳过；`executeClaimedTask` 统一编排 Worker 续约、ZIP 前后核验、中止与拒绝分支清理；下载保护租约 `downloading:{taskId}` 与白名单安全错误文案 |
| `export_operator_worker.php` | **新建** | 项目根目录常驻 CLI Worker（参照 `conflict_worker.php` 架构）：`BLPOP` 消费 `crm_in_op_export:queue`；委托 `OperatorExportTaskService::executeClaimedTask()` 执行带任务级 Fencing 的任务生成与发布（续租返回 `false` 或 Redis 重连不可恢复立即中止，MySQL 2006/2013/08S01 单任务最多整段重连重试 1 次）；每循环刷新心跳、自动回收过期租约、每 60s 清理过期与失效任务遗留文件；支持 `--once` / `--max-tasks=N` / `--block=N`；单行脱敏日志 |
| `application/admin/service/PhonePrivacyService.php` | **修改** | 新增 `resolveIdentityByAdminId(int $adminId)`、`hasFullPhonePrivilegeForIdentity()`、`canViewFullClientPhoneForIdentity()`、`maskClientRowForIdentity()`、`maskClientListForIdentity()`、`maskClientListForAdminId()`；原有 `canViewFullClientPhone` / `maskClientRow` / `maskClientList` 委托至统一实现，不改变任何既有 Web 入口签名与行为，供后台 Worker 在无浏览器 Session 环境下按实时数据库身份严格执行完整脱敏规则 |
| `application/admin/controller/Common.php` | **修改** | 新增 `shouldBypassOperatorExportChildAuth()`，将 `Operator` 下 `createExportTask` / `getExportTaskStatus` / `downloadExportFile` / `exportAll` 子接口与 `Operator/perList` 菜单权限对齐 |
| `application/admin/controller/Operator.php` | **修改** | 薄 Controller 编排：新增 `createExportTask()`、`getExportTaskStatus()`、`downloadExportFile()`（仅接受 `task_id`、释放 Session 锁、64KB 分块发送、安全 XLSX/no-store 响应头）；彻底删除旧 `exportToExcel()` 与 `PHP_INT_MAX` 同步导出路径；旧 `exportAll()` 收口为强制校验 `Operator/perList` 权限（未授权 403，AJAX 转发 `createExportTask()`，浏览器直接 GET 引导回 `Operator/perList` 使用异步按钮） |
| `application/admin/view/operator/per_list.html` | **修改** | 将工具栏「导出全部数据」按钮由同步 `window.location.href` 改造为：禁用防重复点击 → `POST createExportTask` → Layui 进度弹窗串行轮询 `getExportTaskStatus`（展示排队/已处理条数/耗时/失败原因/0 条提示） → 完成后通过隐藏 `<iframe>` 触发 `downloadExportFile?task_id=...` 自动下载（同时提供手动下载兜底链接） |

### 1.2 本地验证辅助脚本（位于 `.gitignore` 忽略的 `runtime/` 目录，不进入 Git 追踪）

- `runtime/verify_operator_export.php`：全维度自动化验证与压测脚本（只读真实表 + 隔离临时表 `tmp_op_exp_*`，运行完毕自动 `DROP TABLE` 并清理测试 Redis 键和临时目录）。
- `runtime/bench_export_scale.php`：单规模独立子进程内存/耗时测量脚本，确保 `memory_get_peak_usage()` 不受读取器或其他用例污染。
- `runtime/test_operator_export_concurrency.php`：上线前并发可靠性与任务级 Fencing 专项故障测试脚本（覆盖暂停过期接管、ZIP 打包期失租、`finish` 后 `completeTask` 被拒、Redis 续租不可恢复、`StreamingXlsxWriter::finish()` 防覆盖、`cleanupExpiredFiles` >600s 保护与 Redis 不可用保守跳过、以及真实 `export_operator_worker.php --once` 子进程接管）。

---

## 2. 方案说明与关键数据口径

### 2.1 是否已彻底消除旧全量路径与 N+1

- **已彻底消除**：
  1. `Operator::exportAll()` 不再以 `limit => PHP_INT_MAX` 调用 `perSearch()`，且已删除原 `Operator::exportToExcel()`（不再使用 `PhpSpreadsheet` 在内存中构造全量单元格树及 `setAutoSize(true)`）。
  2. 导出内核完全走 `OperatorInquiryExportService::exportToXlsxFile()`，使用纯 `Db::table('crm_leads')->alias('c')` 仅查询 13 个必要列，**不实例化 `app\admin\model\Client` 模型集合，不触发 `getContactAttr()` 的 N+1 查询，不做全量 ID 的超大 `IN (...)`，不执行全量 `COUNT(*)` 和未使用的 `crm_inquiry`/`crm_inquiry_port`/`joint_person` 派生查询**。
  3. 每批最多 1000 条，仅对该批 `<= 1000` 个 `leads_id` 执行 1 次 `crm_contacts WHERE is_delete = 0 AND leads_id IN (...) ORDER BY id ASC`。

### 2.2 一致性口径（明确非数据库快照事务）

- 任务启动时先通过 `(clone $baseQuery)->field('c.id')->order('c.id', 'desc')->limit(1)->value('c.id')` 锁定本次导出的最大主键 `$maxId`：
  - **新增记录**：任务开始后新写入的询盘（`id > $maxId`）不会混入本次导出。
  - **防重复**：每批严格按 `c.id < $cursorId ORDER BY c.id DESC LIMIT 1000` 递减推进，保证结果集**无重复 ID、无 OFFSET 批间移位**。
  - **历史记录并发修改/删除**：为避免长事务膨胀 InnoDB Undo 或阻塞线上写操作，本导出**不开启跨越全程的 REPEATABLE READ 快照事务**，每批为独立短读。因此导出期间若尚未扫描到的历史记录（`id < 当前游标`）被删除，导出结果不包含该行；若被修改，按扫描到该批次时的最新已提交内容输出；已导出批次保持读取当时的内容。此口径已通过 `T06` 自动化实测验证。

### 2.3 团队名称映射（`admin.username -> team_name`）

- 原 `perSearch` 使用 `LEFT JOIN admin a ON c.pr_user = a.username`（因 `crm_leads.pr_user` 为 `utf8mb4_general_ci`、`admin.username` 为 `utf8_general_ci` 导致跨字符集 BNL 全表连接和临时表排序）。
- 新内核改为一次性预载 `admin` 表（`ORDER BY admin_id ASC`，**不按 `is_open` 过滤**，与原 `LEFT JOIN` 保持一致，停用/离职账号历史客户仍正常带出团队名），同时建立：
  1. 精确映射 `$exact[$username]`；
  2. 对齐 MySQL `utf8_general_ci`（大小写不敏感 + PAD SPACE 忽略尾随 ASCII 空格）的归一化映射 `$normalized[mb_strtolower(rtrim($u, ' '), 'UTF-8')]`。
- 经核实本地 `admin` 表对 `username` 建有唯一索引 `admin_username`（无大小写同名冲突）；实测 `T03` 确认精确匹配、停用账号、大小写、尾空格、NULL 与未命中均与原 `LEFT JOIN` 结果一致，未静默改变原导出的团队名称。

### 2.4 “自定义日期但未填日期”页面列表与导出的口径核对

- **现状核实**：原有代码存在一处已知差异——
  - `per_list.html` 的列表查询走 `sanitizeKeyword()`：当 `timebucket === ''` 且 `at_time === ''` 时会回退为 `timebucket = 'today'`；
  - `per_list.html` 的 `<select id="dateRange">` 中**没有「全部时间」选项**，原 `exportAll` 按钮直接读取 `#dateRange` 与 `#at_time`（不回退 `'today'`），使运营人员在切到「自定义」且留空日期时可以导出名下**全部历史询盘**。
- **最终采用规则及原因**：
  - 遵循“不要悄悄改变原导出行为”的原则，前后端导出均**保持原 `exportAll` 规则**：
    - 当选择了具体快捷时间（今天/昨天/本周/上周/本月/上月/今年/去年/两个小时内）时，清空 `at_time`，列表与导出条件 100% 一致；
    - 当选择「自定义」并填写了 `at_time` 范围时，列表与导出条件 100% 一致；
    - 当选择「自定义」且未填写 `at_time` 时，**不静默回退为 `'today'`**，仍按原导出规则导出当前运营账号数据范围内的全部历史数据，并在前端进度弹窗中明确提示“当前为自定义日期且未填范围，将按原规则导出全部历史数据”，既不破坏原有全历史导出入口，也让用户清楚当前导出范围。

### 2.5 联系方式筛选 `EXISTS` 等价性与全部 8 项筛选

- 原 `perSearch` 对 `keyword[contact]` 先查 `crm_contacts` 取全量 `leads_id` 数组再 `whereIn('c.id', $contactLeadsIds)`，存在超大 `IN` 与字符串拼接风险。
- 新内核改为顶层参数化 `whereRaw('EXISTS (SELECT 1 FROM crm_contacts cc WHERE cc.leads_id = c.id AND cc.is_delete = 0 AND (...))', $bind)`：
  - 避免 ThinkPHP 5.1 闭包内 `whereOrRaw` 绑定丢失（HY093）问题；
  - 经真实库 57 条样本非空对比实测（`contact='15151'` 与带短横线 `'151-51'` 均命中 21 条），结果集与原 `perSearch` 逐行逐格 100% 一致。
- 其余筛选：`status`、`product_name`（兼容 `crm_products.id` 与历史文本双存法）、`kh_name`、`pr_user`、`team_name`（`OrgWhereHelper::getOrgWhere` 按操作者数据库最新 `org`）、`timebucket`/`at_time`（`at_time OR to_kh_time` 双字段）、返单排除（`source`/`xs_source <> '返单'` 且 `inquiry_id NOT IN 返单渠道`）、运营 `inquiry_id`/`port_id` 强约束均已逐项核对并通过等价性实测。

### 2.6 电话号码脱敏与权限防线

- **脱敏**：严格复用 `PhonePrivacyService::maskClientListForIdentity($batchRows, $privacyIdentity)`（与 Web 共用同一套 `canViewFullClientPhoneForIdentity` + `maskClientPhoneFields`）。每批写入 XLSX 前已完成脱敏，**磁盘临时文件与最终 XLSX 中均不存在申请人无权查看的明文手机号**。
- **权限双校验**：
  - Web 接口（`createExportTask` / `getExportTaskStatus` / `downloadExportFile` / `exportAll`）：实时验证有效登录身份与 `Operator/perList` 菜单权限（无权限统一返回 403）。
  - Worker 执行前与最终打包落盘前：按任务绑定的 `owner_admin_id` 实时重查 `admin` 表核验 `is_open = 1` 与 `Operator/perList` 权限；若账号停用或撤权则安全失败（`PERMISSION_DENIED`）并清理本尝试半成品。
  - 任务隔离：状态查询与文件下载强校验 `owner:{taskId}` 与 `task.owner_admin_id === current_admin_id`，其他账号（含其他运营及超管 `admin_id=1`）持同一 `task_id` 一律返回 `404`。

### 2.7 并发可靠性与任务级 Fencing 加固（上线前修复）

针对“旧 Worker 暂停超过租约时间后被新 Worker 接管，旧 Worker 恢复后继续写入/覆盖/误删同一任务文件”的高危并发场景，已完成全链路状态机与文件系统隔离修复：

1. **完整状态变更与任务级 Fencing (`lease_token` + `lease_expire_at > now`)**：
   - `claimSpecificTask()` 每次领取原子递增 `attempts` 并生成独立 16 位加密随机 `lease_token`（fencing token），写入 `task:{taskId}` 与 `processing` ZSET。
   - `verifyTaskLease()`、`renewTaskLease()`、`completeTask()`、`failTask()`（Worker 发起）均在 Redis Lua 中强制校验 `status == 'processing' && worker_id == expected && lease_token == expected && lease_expire_at > now`。
   - `OperatorExportTaskService::executeClaimedTask()` 在**每轮开始前、每批进度回调、ZIP 打包前 (`on_before_zip`)、ZIP 打包校验后落盘前 (`on_before_publish`)** 均强制调用 `renewTaskLeaseWithReconnect()` 并检查返回值；一旦返回 `false` 或 Redis 断线重连仍失败，立即抛出 `LEASE_LOST` 中止生成、关闭并删除本尝试临时文件，不再继续查询/写入，也不调用 `completeTask` 或 `failTask`。
   - 修复原 `failTask()` 两处并发隐患：① 不再在检查 Redis 归属前盲目删除全任务文件；② Worker 发起 `failTask` 不再允许覆盖 `pending` 任务，系统级 `pending` 超时失败仅允许从 `pending` 转 `failed`。
   - 修复原 `reclaimStaleTasks()` 竞态：Lua 返回被回收尝试的 `old_lease_token`，PHP 仅清理 `removeAttemptFiles($taskId, $oldLeaseToken, $redis)`，即使重投队列后新 Worker 已立刻领取下一次尝试，也不会误删新 Worker 文件。
2. **按尝试/轮次完全隔离的文件命名与归属核验清理**：
   - 每次尝试/轮次使用独立目标路径：`export_<taskId>_a<attempt>_<leaseToken>_r<round>.xlsx`（对应临时文件追加 `.<8hex>.sheet.tmp` / `.<8hex>.zip.tmp`）。
   - `completeTask()` Lua 校验 `file_key` 严格属于当前 `(task_id, lease_token)` 且文件可读非空后，原子写入 `status='done'` 与 `file_key` 指针（并支持同一 `(worker_id, lease_token, file_key)` 的网络重试幂等返回 `true`）。`getTaskStatusForOwner()` 与 `prepareDownloadForOwner()` 均通过 `resolvePublishedFilePath()` 解析 Redis 已提交的 `file_key`（HTTP 下载仍只接受 `task_id`）。
   - **“finish 已完成、completeTask 被拒绝”分支**：旧 Worker 只落盘在自己的隔离路径，`completeTask()` 被拒后仅调用 `removeAttemptFiles($taskId, $leaseToken, $redis)`，且删除 `.xlsx` 前必向 Redis 核验其不是当前已发布的 `file_key` 且无下载保护（Redis 不可用时保守不删 `.xlsx`）。
   - `removeTaskFiles($taskId, $redis)` 也升级为全归属核验：绝不删除有效活跃租约文件、已发布的 `done` 成品或正在下载中的文件；Redis 不可用时直接返回 `0` 拒绝盲删。
3. **`StreamingXlsxWriter::finish()` 移除非原子先 `unlink` 再 `rename`**：
   - 彻底删除 `finish()` 中 `if (is_file($this->targetPath)) @unlink($this->targetPath);` 逻辑，消除既有可下载文件在并发或 `rename` 失败时消失的窗口；
   - 默认 `$allowOverwrite = false`，目标路径已存在时直接拒绝覆盖并清理本实例 `.tmp`，且在代码与文档中不再把文件系统 `rename`（或先删再改名）表述为原子发布——真正的原子可见性发布由「隔离产物路径 + Redis Lua `completeTask()` 提交 `file_key` 指针」共同实现。
4. **`cleanupExpiredFiles()` 长任务保护与 Redis 异常保守策略**：
   - 只要任务处于 `status == 'processing'` 且 `lease_expire_at > now` 且 `lease_token` 匹配，其正在生成或 ZIP 打包的临时文件**即使 mtime 超过 600 秒也绝不清理**；
   - 任务失效（过期消失/`failed`/`pending`/租约过期超 30 秒宽限期）或被新尝试取代的旧尝试文件，超过 30 秒宽限期后清理；已发布成品仍按 `FILE_RETENTION_TTL`（1800s）且无下载保护后清理；
   - Redis 不可用（连接失败或单键查询异常）时采取保守策略跳过删除，不误删活跃或可下载文件。

---

## 3. 本地验证命令与实测结果

### 3.1 PHP 语法检查

执行命令（含并发修复后全部 7 个业务文件及 2 个本地测试脚本）：

```powershell
php -l application/admin/service/PhonePrivacyService.php
php -l application/admin/service/StreamingXlsxWriter.php
php -l application/admin/service/OperatorInquiryExportService.php
php -l application/admin/service/OperatorExportTaskService.php
php -l application/admin/controller/Common.php
php -l application/admin/controller/Operator.php
php -l export_operator_worker.php
php -l runtime/test_operator_export_concurrency.php
php -l runtime/verify_operator_export.php
```

结果：全部 9 个文件 `No syntax errors detected`。

### 3.2 自动化全量回归验证与大规模实测（并发修复后重跑）

执行命令：

```powershell
php runtime/verify_operator_export.php
```

> **数据来源严格区分**：
> - **真实本地库数据（`crmneimao`）**：`crm_leads` 共 112 行、`crm_contacts` 共 229 行、`admin` 共 98 行（仅用于小批量等价性、真实 Worker 端到端与账号权限核验，全程只读未改动）。
> - **隔离临时表模拟数据（`tmp_op_exp_*`）**：本地真实库数据量不足以测 3,000 / 20,000 / 55,000 规模，故在独立临时表内批量构造同结构测试数据完成真实 MySQL 查询 + 脱敏 + 流式 XLSX 生成压测，脚本结束后立即 `DROP TABLE` 清理；**未往任何业务表造数**。
> - 本地测试环境为 PHP `7.4.3nts`（**开启了 Xdebug 2.9.4**，关闭 Xdebug 后生产 PHP-CLI 耗时通常还会明显更快）、MySQL `5.7.26`、Redis `3.0.504`（空闲 `timeout=65s`）。

#### 汇总实测结果（11/11 全部 PASS + 非空筛选补充等价验证 6/6 全部 PASS）

| 编号 | 验证场景 | 数据来源 | 实测结果 | 结论 |
|---|---|---|---|---|
| **T01** | **0 条导出**（未配 `inquiry_id` 的超管 `admin_id=1` & 无命中筛选的运营 `311`） | 真实本地库 | 均返回 `exported_rows=0, has_file=false`，磁盘无空/损坏文件，不报 500 | **PASS** |
| **T02** | **小批量 12 列逐格等价性**（运营 `311` 12 条、`312` 57 条、`317` 无端口 5 条；8 项筛选、自定义区间、返单排除、`EXISTS` 联系方式） | 真实本地库 | 新导出的 XLSX 经 `PhpSpreadsheet IOFactory::load()` 回读，与原 `Operator::perSearch` 逐行逐格 100% 一致；另对 `op312` 补测非空筛选：`contact` 子串(21条)、带横杠 `vdigits`(21条)、`team_name='勇敢者'`(4条)、`pr_user='闫雪'`(1条)、`status=2` 公海(7条)、`status=1` 有效(50条) 全部 100% 一致 | **PASS** |
| **T03** | **团队名称映射边界** | 真实本地库 `admin` | 停用账号(`抖音备用`→`聚量队`)、尾空格(`李鹏辉   `→`亮剑队`)、大小写(`ADMIN`=`admin`)、`NULL`→`''`、未知用户名→`''` 均符合预期 | **PASS** |
| **T04** | **XLSX 规范、文本手机号、特殊字符与防公式注入** | 构造用例 + `PhpSpreadsheet` 回读 | `=SUM(1,2)`、`+CMD\|...`、`-2+3`、`@HYPERLINK(...)` 回读均为 `inlineStr`（非 `FORMULA`）、`getCalculatedValue()` 保持原文、`quotePrefix=true`；纯数字 `13800138000` 为文本格式 `@` 非科学计数法；`XML<&>"'`、中文、`\r\n` 换行完整还原，`\x00\x07\x1F` 已清洗 | **PASS** |
| **T05** | **脱敏权限矩阵与临时文件原文核查** | 隔离临时表 + 真实 `admin` | 本人有效(`311`)可见明文；他人有效(`312`)与公海(`status=2`)均脱敏且解压 `sheet1.xml` **零越权明文**；转移负责人 `311→312` 后立即脱敏；白名单 `1/395` 可见明文；停用账号(`315`)、无菜单权限(`325`)、非法 ID 均抛 `PERMISSION_DENIED` 且无文件产出 | **PASS** |
| **T06** | **导出期间并发新增/修改/删除口径** | 隔离临时表（15 行，每批 5 行） | 批间并发新增 `id=16`(>`maxId=15`) 未混入；修改未扫行 `id=3` 反映最新值；删除未扫行 `id=7` 正常跳过，最终 14 行无重复无移位 | **PASS** |
| **T07-3K** | **3,000 条规模实测** | 隔离临时表（独立子进程） | 3 批，耗时 **1.27s**，峰值内存 **10.00 MB**（`emalloc` 9.04 MB），文件 **0.14 MB**；经 `PhpSpreadsheet` + `XMLReader` 双校验通过 | **PASS** |
| **T07-20K** | **20,000 条规模实测** | 隔离临时表（独立子进程） | 20 批，耗时 **15.98s**，峰值内存 **10.00 MB**（`emalloc` 9.04 MB），文件 **0.93 MB**；经 `PhpSpreadsheet` + `XMLReader` 双校验通过（表头/20,000行/首末行/公式单元格文本化/零越权明文） | **PASS** |
| **T07-55K** | **55,000 条规模实测** | 隔离临时表（独立子进程） | 55 批，耗时 **34.72s**（含本地 Xdebug），峰值内存 **10.00 MB**（`emalloc` 9.04 MB），文件 **2.56 MB**；经 `ZipArchive` + `XMLReader` 全量流式校验通过（表头/55,000行/首末行/无重复/零越权明文） | **PASS** |
| **T08** | **安全、并发防重、崩溃恢复、下载保护与故障降级** | 真实 Redis + 真实控制器/服务 | 1) 无权限业务员(`325`)调 4 个接口全返 **403**；2) `311` 建任务后 `312` 及超管 `1` 查状态/下载均返 **404**，路径穿越 `task_id` 返 **404**；3) 同条件连点幂等复用，异条件返 **429**；4) 模拟 Worker 崩溃（租约过期+独立 `lease_token` 残留 `.tmp`）：第 1 次按旧 `lease_token` 清理 `.tmp` 并重投 `pending`，第 2 次获得新 `lease_token` 后再过期置 `failed(WORKER_INTERRUPTED)` 释放用户锁；5) 持下载租约时过期文件不被 `cleanupExpiredFiles` 删除，释放后立即清理；6) 磁盘不可写 & Redis 端口故障均返 `500` 安全文案，零路径/密码泄露 | **PASS** |
| **T09** | **真实 `export_operator_worker.php --once` 端到端** | 真实本地库 + 真实 Redis + 子进程 | 真实入队 → Worker 消费完成 `status=done`（12 条，4,750 B，隔离 `file_key`）→ 跨账号 404 → `prepareDownloadForOwner` + `PhpSpreadsheet` 完整打开校验通过 | **PASS** |

### 3.3 并发可靠性与 Fencing 故障专项测试（7/7 全部 PASS）

执行命令：

```powershell
php runtime/test_operator_export_concurrency.php
```

> **测试性质明确标注**：
> - **C01 ~ C06 为本地可重复模拟并发故障测试**：通过同一套生产方法 `OperatorExportTaskService::executeClaimedTask()` + 故障注入回调，配合真实本地 Redis 与隔离临时表，确定性地复现暂停超租约、ZIP 打包期间失租、`finish` 后 `completeTask` 被拒、Redis 续租断连不可恢复、并发覆盖目标文件、超 600s 长任务临时文件清理及 Redis 不可用场景；
> - **C07 为混合真实多进程测试**：暂停中的 Worker A 模拟超租约后，拉起**真实 `export_operator_worker.php --once` CLI 子进程**作为 Worker B 自主完成 `reclaimStaleTasks` → `claim` → 导出 → `completeTask`，随后恢复 A 验证其立即中止且不破坏 B 的成品与下载。

| 编号 | 故障测试场景 | 测试性质 | 实测结果 | 结论 |
|---|---|---|---|---|
| **C01** | **Worker A 暂停至租约过期 → Worker B 接管并完成 → A 恢复尝试续租/完成/失败/清理** | 模拟并发故障（真实 Redis + 隔离表） | A 在第 1 批后失租被 B 接管（`attempts=2`，隔离文件 `export_*_a2_*_r1.xlsx`）；A 恢复后 `renewTaskLease` 返回 `false` 立即中止（`A_batches=1`，不执行第 2 批）；强行调用 `completeTask`/`failTask` 全返回 `false`，`removeTaskFiles` 返回 `0` 拒绝删 B 文件；最终任务状态、文件内容与 `prepareDownloadForOwner` 下载全部属于 B，A 无残留文件 | **PASS** |
| **C02** | **Worker A 在 ZIP 打包期间失去租约** | 模拟并发故障（真实 Redis + 隔离表） | A 通过 `on_before_zip` 并完成 `ZipArchive` 打包生成 `.zip.tmp`，期间租约过期并由 B 接管完成；A 在 `on_before_publish`（`rename` 之前）复核租约失败立即 `abort()` 删除自身 `.zip.tmp`，不执行 `rename`，B 成品与下载完好 | **PASS** |
| **C03** | **“finish 已完成、completeTask 被拒绝”分支 + 同归属幂等重放** | 模拟并发故障（真实 Redis + 隔离表） | A 已完成 `finish()` 生成独立隔离成品文件，但 `completeTask` 因 B 已胜出返回 `false`；A 仅清理自身隔离 `.xlsx`（`A_cleaned=true`），B 成品与下载完好；另验证 B 同归属重放 `completeTask` 返回 `true` 不误删自身成品 | **PASS** |
| **C04** | **Redis 续租异常且重连不可恢复** | 模拟故障（关闭 Redis 连接 + 失败重连回调） | 第 1 批续租失败且重连失败后立即抛 `LEASE_LOST` 中止（`batches_run=1`），不继续跑第 2 批，不留 `.tmp`/`.xlsx` | **PASS** |
| **C05** | **`StreamingXlsxWriter::finish()` 已有目标文件保护** | 单元测试（本地文件系统） | 默认 `allowOverwrite=false` 时拒绝覆盖已有文件并清理自身 `.tmp`，已有可下载文件内容字节不变、从未消失；`allowOverwrite=true` 时直接 `rename` 成功且无预 `unlink` | **PASS** |
| **C06** | **`cleanupExpiredFiles()` 长任务保护与 Redis 不可用保守行为** | 模拟故障（真实 Redis + 故障端口 `19999`） | 活跃有效租约任务的 `.sheet.tmp`（1200s）与 `.zip.tmp`（900s）均保留（`active_1200s=kept`）；被取代旧尝试文件（`stale_cleaned=2`）与失败任务残留（`failed_cleaned=1`）按规则清理；Redis 不可用时返回 `0`（`redis_down_deleted=0`），既不删 `.tmp` 也不删 `.xlsx` | **PASS** |
| **C07** | **暂停 Worker A + 真实 `export_operator_worker.php --once` 子进程接管** | 真实 CLI Worker 子进程 + 真实本地库 + 真实 Redis | 真实子进程 `op_exp_*` 自动回收过期租约并完成导出（12 条）；A 恢复后 `outcome=lease_lost` 立即中止并清理自身临时文件；最终状态、文件与下载全部属于真实子进程 Worker B | **PASS** |

> **实施中发现并修复的真实兼容性问题**：
> 1. 本地 Redis 版本为 `3.0.504`，Lua 中多字段 `HSET` 仅 Redis 4.0+ 支持；已全部改为全版本兼容的 `HMSET`（Redis 2.6 ~ 7.x 均支持），且不使用 Redis 3.0 Lua 写命令中受限的 `redis.call('TIME')`。
> 2. 本地 Redis 配置了 `timeout = 65` 秒空闲断线；已在续约（`renewTaskLeaseWithReconnect`）与完结写状态路径增加单次自动重连兜底，且重连仍失败时立即中止生成（不静默忽略续约失败）。

---

## 4. 模拟验证与现场验收边界、剩余风险

### 4.1 本地模拟/自动化已验证项 vs 尚需预发/生产环境验收项

- **本地已验证（含模拟并发故障测试）**：
  - 全部 12 列口径、8 项筛选、返单排除、脱敏权限矩阵、防公式注入、0 条导出、3K/20K/55K 隔离表流式导出内存与完整性；
  - 模拟并发故障场景（C01~C06）与单任务双进程接管（C07）：任务级 `lease_token` Fencing、批间/打包前后失租立即中止、`finish` 后 `completeTask` 拒绝分支、Redis 续租不可恢复、`StreamingXlsxWriter::finish()` 无预 `unlink`、超 600s 活跃临时文件保护与 Redis 不可用保守清理。
- **尚需在预发/生产环境现场验收项**：
  1. **生产环境真实大表性能与真实多进程并发验收**：本地压测基于隔离临时表（55,000 行）与单机模拟故障注入，生产 `crm_leads` 实际总行数、磁盘 IO、索引分布、高峰期锁竞争以及多 Supervisor Worker（如 `numprocs=2`）在真实 OS 调度/慢盘/网络抖动下的并发表现，需上线后用真实运营账号导出 2 万+ 条并模拟重启 Worker 进程现场验收。
  2. **浏览器真实登录态人工验收**：
     - 使用运营账号登录「运营管理 → 我的询盘」，在多种筛选条件（含“今天”、自定义日期范围、自定义留空全历史、联系方式、产品、团队）下点击「导出全部数据」，核对按钮禁用防重、Layui 进度弹窗、自动触发下载与 Microsoft Excel / WPS 打开无修复提示；
     - 使用无 `Operator/perList` 权限的普通业务员登录，手动请求 `/admin/operator/createExportTask`、`/admin/operator/exportAll` 确认返回 403；
     - 使用两个已登录运营账号 A / B，确认 B 访问 A 的 `getExportTaskStatus` / `downloadExportFile` 返回 404；
     - 核对导出文件中非本人客户与公海客户手机号均已脱敏。
  3. **生产部署拓扑与时钟同步核对**：
     - 本异步方案将临时 XLSX 存放在应用机本地 `runtime/exports/operator_inquiry/`。若生产为**单台 Web 服务器**（与当前 `conflict_worker.php` 一致），直接部署即可；若未来扩展为**多台负载均衡 Web/Worker 节点**，必须将 `runtime/exports/operator_inquiry/` 挂载至共享存储（NFS/NAS，并确认共享存储支持同目录 `rename`）且各节点启用 NTP 时钟同步（因 Redis 3.0 兼容方案由 PHP 传入 `nowTs` 参与租约超时判断）。
  4. **可选数据库索引优化（非本次改动）**：若生产 `crm_leads` 尚未建立 `(inquiry_id, id)` 复合索引，建议 DBA 低峰评估添加，可显著缩短主键倒序分批查询的扫描耗时。

### 4.2 剩余风险说明

1. **单次 `ZipArchive::close()` 压缩超 60 秒的风险**：虽然已在 `ZipArchive` 打包前执行续约刷新整段 60s 租约并在打包完成后 `rename` 前再次校验租约，但 PHP `ZipArchive::close()` 为同步阻塞调用，期间无法周期续租；若极端超大数据量（如数十万行）叠加慢磁盘导致单次 ZIP 压缩本身超过 `LEASE_TTL=60s`，租约会被回收重试（不会破坏新 Worker 文件，但会导致该任务耗时增加或达 `MAX_ATTEMPTS=2` 后失败）。生产验收时应实测最大运营导出规模的 ZIP 压缩耗时，必要时结合实际调大 `LEASE_TTL`。
2. **多节点时钟偏移风险**：为兼容 Redis 3.0（不支持 Lua 写脚本内调用非确定性 `TIME`），租约时间戳由调用方 PHP `time()` 传入；单机部署无此风险，未来多机部署需保证节点间 NTP 同步。
3. **Redis 长时间不可用时的临时磁盘占用**：Redis 不可用期间 `cleanupExpiredFiles()` 采取保守跳过策略以防误删活跃/下载中文件；若 Redis 长时间宕机，需恢复 Redis 后由 Worker 周期清理或运维人工检查 `runtime/exports/operator_inquiry/` 磁盘空间。

---

## 5. 生产部署指南（Worker / Supervisor 配置、启动、检查与回滚）

> **注意**：本工作区无法访问生产服务器，下列配置中涉及生产服务器绝对路径、PHP 二进制路径、运行用户及日志路径的条目均标为 **`【待现场核对】`**，上线前请先对照生产现有 `neimao_chongtuchaxun`（`conflict_worker.php`）的 Supervisor 配置核实。

### 5.1 部署前检查

1. 核对生产 Redis 配置（本项目 `config/cache.php` 当前为 `127.0.0.1:26739`、`select => 1`，若生产有独立配置，Web 与 `export_operator_worker.php` 均自动读取同一份 `config/cache.php`，无需额外改 Worker 代码）。
2. 确保导出目录存在且 Web PHP-FPM 用户与 Supervisor Worker 用户**具备共同读写权限**（推荐二者使用同一系统用户，如 `www`）：

```bash
# 【待现场核对】项目根目录与运行用户（例如 /www/wwwroot/neimao_crm 与 www）
mkdir -p /www/wwwroot/neimao_crm/runtime/exports/operator_inquiry
chown -R www:www /www/wwwroot/neimao_crm/runtime/exports
chmod 750 /www/wwwroot/neimao_crm/runtime/exports/operator_inquiry
```

3. 确认生产 PHP CLI 版本 >= 7.4 且已加载 `redis`、`zip`、`xmlwriter`、`pdo_mysql`、`mbstring` 扩展：

```bash
# 【待现场核对】生产 PHP 7.4 CLI 路径（如 /www/server/php/74/bin/php）
/www/server/php/74/bin/php -v
/www/server/php/74/bin/php -m | grep -E '^(redis|zip|xmlwriter|pdo_mysql|mbstring)$'
```

### 5.2 Supervisor 配置示例

参照生产现有 `neimao_chongtuchaxun`（运行 `conflict_worker.php`），新增一个独立进程配置文件，例如 `/etc/supervisor/conf.d/neimao_operator_export.conf`（宝塔面板常见路径为 `/www/server/panel/plugin/supervisor/profile/neimao_operator_export.ini`，**【待现场核对】**）：

```ini
[program:neimao_operator_export]
; 【待现场核对】生产 PHP 7.4 CLI 路径与项目根目录
command=/www/server/php/74/bin/php /www/wwwroot/neimao_crm/export_operator_worker.php --max-tasks=200
directory=/www/wwwroot/neimao_crm
; 【待现场核对】需与 PHP-FPM 运行用户一致（如 www），保证 runtime/exports 目录权限互通
user=www
; 建议先启动 1~2 个进程，避免并发大导出打满 MySQL
numprocs=1
process_name=%(program_name)s_%(process_num)02d
autostart=true
autorestart=true
startsecs=3
startretries=5
stopwaitsecs=60
stopasgroup=true
killasgroup=true
redirect_stderr=true
; 【待现场核对】生产日志目录
stdout_logfile=/www/wwwlogs/supervisor_neimao_operator_export.log
stdout_logfile_maxbytes=20MB
stdout_logfile_backups=5
```

> 说明：`--max-tasks=200` 可使 Worker 每完成 200 次导出后主动优雅退出并由 Supervisor 自动重启，防止长驻进程内存碎片累积；单个导出任务完成前不会中断。

### 5.3 上线发布、启动与健康检查命令

建议发布顺序：**先发布代码 → 核对目录权限 → 启动 Supervisor Worker → 验证心跳与端到端导出**。

```bash
# 1. 重载并启动新增的导出 Worker（路径与进程名按现场配置调整）
supervisorctl reread
supervisorctl update
supervisorctl status neimao_operator_export:*

# 2. 查看启动日志（应看到 event=started）
tail -n 30 /www/wwwlogs/supervisor_neimao_operator_export.log

# 3. 校验 Redis 中 Worker 存活心跳（应有非空返回值且 TTL <= 30）
# 【待现场核对】redis-cli 路径、端口、密码与库号（默认 127.0.0.1:26739 DB 1）
redis-cli -h 127.0.0.1 -p 26739 -a '<REDIS_PASSWORD>' -n 1 GET crm_in_op_export:worker_heartbeat
redis-cli -h 127.0.0.1 -p 26739 -a '<REDIS_PASSWORD>' -n 1 LLEN crm_in_op_export:queue

# 4. 浏览器登录真实运营账号进入「运营管理 → 我的询盘」发起小批量及 2 万+ 条导出验收
```

### 5.4 回滚步骤

如上线后发现异常需紧急回滚：

```bash
# 1. 停止导出 Worker
supervisorctl stop neimao_operator_export:*

# 2. 回退本次修改的 4 个文件并移除新增的 4 个文件（或在发布系统回滚至上一版本）
#    修改文件：
#      application/admin/controller/Common.php
#      application/admin/controller/Operator.php
#      application/admin/service/PhonePrivacyService.php
#      application/admin/view/operator/per_list.html
#    新增文件：
#      application/admin/service/StreamingXlsxWriter.php
#      application/admin/service/OperatorInquiryExportService.php
#      application/admin/service/OperatorExportTaskService.php
#      export_operator_worker.php

# 3. 清理残留导出队列与临时文件（不影响业务数据及其他 Redis 业务键）
redis-cli -h 127.0.0.1 -p 26739 -a '<REDIS_PASSWORD>' -n 1 --scan --pattern 'crm_in_op_export:*' | xargs -r redis-cli -h 127.0.0.1 -p 26739 -a '<REDIS_PASSWORD>' -n 1 DEL
rm -rf /www/wwwroot/neimao_crm/runtime/exports/operator_inquiry/*

# 4. （如需彻底移除 Supervisor 配置）删除配置文件后执行
supervisorctl reread
supervisorctl update
```

> 注：本次改造未变更任何数据库表结构、字段、索引或线上数据，因此回滚无需执行任何数据库回滚操作。
