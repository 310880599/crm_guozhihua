# 内贸版 CRM「运营管理 → 我的询盘 → 导出全部数据」大批量导出 504 只读分析报告

> **阶段声明**：本报告为第一阶段**只读排查**产物，未修改任何业务代码、配置文件、数据库结构或线上数据；未切换 Git 分支，未执行提交或推送。

---

## 1. 环境与项目身份核验

| 核验项 | 核验结果 | 证据来源 |
|---|---|---|
| **实际工作区路径** | `f:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` | PowerShell `Get-Location` |
| **Git 当前分支** | `master` | `git branch --show-current` |
| **Git HEAD** | `f42b6f3561f9ef3e9d9a12ad776550766a3e5013`（`f42b6f3 阶段性完成内贸CRM客户及订单电话号码脱敏、权限保护与安全修复`） | `git rev-parse HEAD` / `git log -1 --oneline` |
| **是否确认内贸版 CRM** | **已确认（内贸版 CRM）** | 1. `config/database.php:19-21`：`database => 'crmneimao'`、`username => 'crmneimao'`<br>2. `config/cache.php:44`：`prefix => 'crm_in_'`<br>3. Git HEAD 提交说明明确为“内贸CRM”<br>4. 业务代码位于 `application/admin/`（ThinkPHP 5.1，`composer.json:3-5`），本地 Nginx 虚拟主机 `guoneizuixinone.hnyugong.com_80.conf` 指向本项目 `public/` |
| **本地 PHP / 扩展环境** | PHP `7.4.3nts`（本地 phpStudy）；已启用 `pdo_mysql`、`redis`、`zip`、`xmlwriter`、`zlib`、`mbstring`；**未安装 `xlswriter`**（且本地开启了 `Xdebug`） | `php.exe -m` |
| **Composer 依赖** | `topthink/framework: 5.1.*`、`phpoffice/phpspreadsheet: ^1.29`、`topthink/think-queue: ^2.0`（`vendor/` 中含 `maennchen/zipstream-php`） | `composer.json:2-6`、`vendor/` 目录 |

---

## 2. 完整调用链追踪

从前端点击“导出全部数据”到返回 XLSX 文件（或 Nginx 返回 504），完整调用链如下：

```text
[浏览器 per_list.html]
  └─ toolbar 按钮 lay-event="exportAll" (per_list.html:377, 618-641)
      └─ window.location.href = '/admin/operator/exportall?keyword[...]=...' (同步 GET 整页导航下载)
          │
          ▼
[Nginx] ──fastcgi_pass──► [PHP-FPM]
                              │
                              ▼
[Common::initialize()] (application/admin/controller/Common.php:35-78)
  ├─ 登录态校验 session('aid')
  ├─ Header 写入 Cache-Control: private, no-store, no-cache, must-revalidate
  └─ 非超管查 auth_rule 匹配 MODULE_NAME/ACTION_NAME（本地库无 operator/exportall 节点）
                              │
                              ▼
[Operator::exportAll()] (application/admin/controller/Operator.php:319-367)
  ├─ 解析 keyword 参数、当 timebucket 非空时清空 at_time (lines 322-341)
  ├─ 构造 $params = ['keyword' => $keyword, 'page' => 1, 'limit' => PHP_INT_MAX] (lines 344-348)
  ├─ 写 ThinkPHP 调试日志 (lines 351-352)
  └─ 调用 $this->perSearch($params) (line 355)
                              │
                              ▼
[Operator::perSearch()] (application/admin/controller/Operator.php:50-314)
  ├─ 实例化 ORM 模型 $model = model('client') → app\admin\model\Client (line 58)
  ├─ 调用 Common::_search($params, $model, callback) (line 64, 185；注：第4/5实参被忽略)
  │   │
  │   ▼
  │ [Common::_search()] (application/admin/controller/Common.php:339-355)
  │   ├─ 执行回调：
  │   │   ├─ 若 keyword[contact] 非空，先查 crm_contacts 拿 leads_id 数组 (Operator.php:69-89)
  │   │   ├─ $query->alias('c')->join('admin a', 'c.pr_user = a.username', 'LEFT')
  │   │   │        ->field('c.*, a.team_name')->append(['contact'])->hidden(['contacts']) (lines 91-95)
  │   │   ├─ applyInquirySummaryExcludeRepeatLead($query, 'c') 排除返单 (line 98, 3938-3963)
  │   │   ├─ 拼接 8 项筛选条件 (lines 101-149)
  │   │   └─ 查当前运营人员 admin 表，强约束 inquiry_id 与 port_id (FIND_IN_SET) (lines 152-182)
  │   ├─ $model->order('crm_leads.id', 'desc') → ThinkPHP 映射为 ORDER BY c.id DESC (Common.php:347)
  │   └─ $model->paginate(['list_rows' => PHP_INT_MAX, 'page' => 1])->toArray() (Common.php:348)
  │       ├─ Query::paginate() (thinkphp/library/think/db/Query.php:1777-1784)
  │       │   ├─ SQL #1: SELECT COUNT(*) AS tp_count FROM crm_leads c LEFT JOIN admin a ...
  │       │   └─ SQL #2: SELECT c.*, a.team_name ... ORDER BY c.id DESC LIMIT 0, 9223372036854775807
  │       │              → 一次性实例化 N 个 app\admin\model\Client 对象
  │       └─ Paginator::toArray() → 逐个调用 Client::toArray() (Conversion.php:131-200)
  │           └─ 遍历 append=['contact'] → Client::getContactAttr() (Client.php:134-143)
  │               └─ 访问 $this->contacts（未 with 预载入！）
  │                   └─ Attribute::getRelationAttribute() (Attribute.php:528-555)
  │                       └─ HasMany::getRelation() (HasMany.php:49-67)
  │                           └─ ★ SQL #3 .. #(N+2)：逐条执行 N 次 SELECT ... FROM crm_contacts WHERE is_delete=0 AND leads_id=?
  │
  ├─ 派生字段补齐（Operator.php:198-304）：
  │   ├─ 全表查 crm_inquiry、crm_inquiry_port、crm_products 映射 (lines 202-206)
  │   ├─ ★ 再查一次 crm_contacts WHERE leads_id IN (<全部 N 个 ID>) AND contact_type IN (1,3) (lines 211-217)
  │   ├─ 解析 joint_person 并查 admin 表映射协同人 (lines 270-303)
  │   └─ 注：exportToExcel() 实际根本不使用 inquiry_name、port_name、main_phone、aux_phone、joint_person_names
  │
  └─ PhonePrivacyService::maskClientList($rows) (Operator.php:305 → PhonePrivacyService.php:437-448)
      └─ 逐行鉴权 + 多字段多正则脱敏（contact 数组、main_phone、aux_phone 等）
                              │
                              ▼
[Operator::exportToExcel($result['data'])] (application/admin/controller/Operator.php:373-451)
  ├─ new Spreadsheet()，逐行逐格写入 N × 12 个 Cell 对象（全内存驻留）(lines 381-435)
  ├─ 对 A..L 全部 12 列调用 setAutoSize(true) (lines 438-440)
  ├─ 设置下载响应头 header(...) (lines 443-445)
  └─ (new Writer\Xlsx($spreadsheet))->save('php://output') (lines 448-449)
      ├─ Writer\Xlsx::save() (Writer/Xlsx.php:300-405)：构建 sharedStrings.xml、styles.xml、sheet1.xml
      │   └─ Writer\Xlsx\Worksheet.php:411 → Worksheet::calculateColumnWidths() (Worksheet.php:735-825)
      │       └─ ★ 遍历全部 N × 12 个单元格逐格计算字体宽度（getCalculatedValue + NumberFormat + Font::calculateColumnWidth）
      └─ 全部 XML 打包 ZIP 完成后才向 php://output 输出首字节
          └─ ★ 整个过程耗时超过 Nginx fastcgi_read_timeout（默认 60s）→ Nginx 断开上游并返回 504 Gateway Time-out
```

---

## 3. 根因与逐项成本剖析

> **核心结论**：2 万条以上导出返回 Nginx `504 Gateway Time-out` **并非单一原因所致**，而是 **“ORM `contact` 追加属性 N+1 逐条查库（2 万+ 次 SQL） + `PhpSpreadsheet` 全内存 24 万单元格构建与 12 列 `setAutoSize(true)` 逐格宽度计算 + `LIMIT PHP_INT_MAX` 无索引/跨字符集 JOIN 扫描 + 末尾打包前零字节输出（TTFB = 全流程总耗时）”** 四重放大效应叠加，使得总处理时长必然突破 Nginx `fastcgi_read_timeout`（通常为 60s），同时内存峰值极易逼近 PHP `memory_limit`。
>
> 这也完整解释了现象：**4 条 / 3,000 条**时 N+1 与单元格规模仍处于“数秒~二十余秒”区间，低于 Nginx 超时阈值因而成功；**2 万条以上**时 N+1 查询次数、内存对象数和 `calculateColumnWidths()` 扫描量均线性/超线性暴涨，必然超时失败。

### 3.1 分项成本明细表

| 成本项 | 代码位置（文件:行号） | 机制与 2 万条规模下的代价评估 | 证据状态 |
|---|---|---|---|
| **1. 模型实例化 + `contact` 追加属性 N+1 查询（头号数据库瓶颈）** | `Operator.php:58, 94-95`<br>`Common.php:348`<br>`Client.php:129-143`<br>`Conversion.php:170-196`<br>`Attribute.php:528-555`<br>`HasMany.php:49-67` | `perSearch()` 使用 `model('client')` 并调用 `->append(['contact'])->hidden(['contacts'])`，但**未调用 `with('contacts')`**。`paginate()->toArray()` 逐条触发 `Client::getContactAttr()` 访问 `$this->contacts`，导致 **2 万条主记录触发 2 万次独立 SQL**（`SELECT ... FROM crm_contacts WHERE is_delete=0 AND leads_id=?`），并实例化 2 万个 `Client` 对象 + 2 万个 `HasMany` / `ModelCollection` + 数万个 `Contacts` 对象。哪怕单次查询仅 1~2ms，2 万次网络往返+对象创建就需 **20~40+ 秒**及数十 MB 内存。 | **已由代码证实**（精确耗时需线上日志/实测确认） |
| **2. PhpSpreadsheet 24 万单元格全内存对象（头号内存瓶颈）** | `Operator.php:381-435` | 2 万条 × 12 列 = **240,000 个 Cell 对象**驻留于默认的内存缓存 `Memory` 集合中（未配置细胞缓存）。PHP 7.4 下 PhpSpreadsheet 每单元格约 1~1.5 KB，仅单元格树即占 **240~360 MB+**，再叠加全量 `$list['data']`、`$rows` 脱敏副本、XML 字符串缓冲，极易逼近或触及 `memory_limit`（本地 `php.ini` 为 `256M`）。且循环内使用已弃用的 `setCellValueByColumnAndRow()` 与默认 `DefaultValueBinder`（逐格做数据类型/公式嗅探）。 | **已由代码证实**（线上 `memory_limit` 及是否伴随 OOM 需线上日志确认） |
| **3. 全部 12 列 `setAutoSize(true)`（头号 CPU 瓶颈）** | `Operator.php:438-440`<br>`Writer/Xlsx/Worksheet.php:411`<br>`Worksheet.php:735-825` | 对 `A`~`L` 全部 12 列开启 `setAutoSize(true)` 后，`Xlsx::save()` 期间会调用 `Worksheet::calculateColumnWidths()`，**二次遍历全部 240,000 个单元格**，逐格执行 `getCalculatedValue()`、`NumberFormat::toFormattedString()`、`Shared\Font::calculateColumnWidth()`。24 万次调用耗时通常达 **15~45+ 秒**。 | **已由代码证实**（精确耗时需实测确认） |
| **4. XLSX 全量构建与零首字节响应（直接触发 Nginx 504）** | `Operator.php:443-449`<br>`Writer/Xlsx.php:300-405` | `header()` 直到全部单元格写入后才发送；`Writer\Xlsx::save('php://output')` 必须先在内存构建完整 `sharedStrings.xml`、`sheet1.xml`（`$zipContent` 数组）并完成 ZIP 压缩后才开始吐出字节流。**整个执行期间 TTFB = 100% 总耗时，上游无任何字节返回**，一旦超过 Nginx `fastcgi_read_timeout`（默认 60s），Nginx 立即返回 `504 Gateway Time-out`。此外请求全程未释放 PHP Session 锁，易阻塞同一账号其他页面操作。 | **已由代码证实**（线上实际 `fastcgi_read_timeout` 数值需核实 Nginx 配置） |
| **5. SQL 查询：无索引全表扫描、`LEFT JOIN admin` 字符集失配、冗余 `COUNT(*)`、`LIMIT PHP_INT_MAX`** | `Operator.php:91-93, 128-135, 158-174, 344-348`<br>`Common.php:347-348, 421-428`<br>`Query.php:1777-1784` | 1. **索引缺失（本地库实测）**：`crm_leads` 上**无 `inquiry_id` 索引、无 `at_time` 单列索引、无 `to_kh_time` 索引、无 `port_id` 索引**；`port_id` 使用 `FIND_IN_SET`、`at_time OR to_kh_time` 使用 `OR`、`xs_source` 使用 `TRIM(IFNULL(...)) <> '返单'`，均导致主表 `type=ALL` 全表扫描。<br>2. **JOIN 字符集失配（本地库实测）**：`crm_leads.pr_user` 为 `utf8mb4_general_ci`，`admin.username` 为 `utf8_general_ci`，导致 `LEFT JOIN admin a ON c.pr_user = a.username` **无法使用 `admin_username` 唯一索引**，`EXPLAIN` 显示 `table: a, type: ALL, Using join buffer (Block Nested Loop)` 且主查询出现 `Using temporary; Using filesort`。<br>3. **冗余 `COUNT(*)` 与 `SELECT c.*`**：`paginate()` 强制先跑一次全条件 `COUNT(*)`；`c.*` 拉取 `crm_leads` 全部 **42 列**（导出仅需约 12 列）；`LIMIT 0, 9223372036854775807` 一次性拉取全量。 | **已由代码及本地库 `SHOW INDEX` / `SHOW FULL COLUMNS` / `EXPLAIN` 证实**（线上大表实际扫描行数与耗时需线上低峰 `EXPLAIN` 确认） |
| **6. 关联数据超大 `IN (...)` 与导出无用字段的冗余查询** | `Operator.php:199-304` | 1. 在 N+1 查完 `crm_contacts` 后，`Operator.php:211-217` **再次**以全部 2 万+ `$leadIds` 拼装 `WHERE leads_id IN (id1, id2, ..., id20000+)` 查询主/辅电话（超长 SQL 解析开销大，极端情况还受 `max_allowed_packet` 限制）。<br>2. 同时还查了 `crm_inquiry`、`crm_inquiry_port` 和 `joint_person` 对应的 `admin`，但 `exportToExcel()` 输出的 12 列**完全未使用** `inquiry_name`、`port_name`、`main_phone`、`aux_phone`、`joint_person_names`。<br>3. 若前端输入 `keyword[contact]` 模糊匹配出大量联系人，Line 102 的 `whereIn('c.id', $contactLeadsIds)` 同样存在超大 `IN` 风险。 | **已由代码证实** |
| **7. 电话号码脱敏计算成本** | `Operator.php:305`<br>`PhonePrivacyService.php:437-448, 1075-1142, 278-385` | `currentIdentity()` 有请求级静态缓存（仅查库 1 次）；由于 `c.*` 已含 `pr_user_id` 和 `status`，`fillClientOwnerFields()` 不会再查库。但运营账号（`group_id=12`）通常既不在 `[1, 395]` 白名单中，也不是客户负责人，因此近 100% 记录会进入 `maskClientPhoneFields()`，对 `contact`（数组）、`main_phone`、`aux_phone` 等逐条执行 `preg_split` + 多轮 `preg_match`/`preg_replace_callback`（2 万行约 20 万~60 万次正则调用），消耗约 **1~5 秒 CPU** 并产生 `$rows` 副本内存开销。并非单独致 504 主因，但在全量内存中会放大内存与耗时。 | **已由代码证实**（精确 CPU 耗时需实测确认） |
| **8. 前端“自定义日期未选时间”参数差异（诱发大批量导出的业务触发点）** | `per_list.html:406-429, 618-639`<br>`Operator.php:339-341` | 列表查询通过 `sanitizeKeyword()` 兜底：当 `timebucket` 与 `at_time` 同时为空时默认回退 `'today'`；但 `exportAll` 工具栏按钮直接读取 `$('#dateRange').val()` 与 `$('#at_time').val()`，未走 `sanitizeKeyword()`。当运营人员切到“自定义”且未填日期范围时，后端不会回退 `'today'`，直接触发该运营账号下**全历史时间范围**导出，极易一次性命中 2 万+ 条记录。 | **已由代码证实** |

### 3.2 性能风险排序（按对 504 超时与稳定性影响从高到低）

1. **【P0 - 致命】`Client` 模型 `append(['contact'])` 引发 2 万+ 次 N+1 查询与对象爆炸**（`Operator.php:94` + `Client.php:134-143`）
2. **【P0 - 致命】同步 HTTP 请求内全量构建 PhpSpreadsheet（24 万单元格）+ 12 列 `setAutoSize(true)` + 末尾打包零 TTFB**（`Operator.php:381-449`）
3. **【P1 - 严重】一次性 `LIMIT PHP_INT_MAX` 拉取全量 + 冗余 `COUNT(*)` + 2 万+ ID 超大 `IN (...)` + 无用派生查询**（`Operator.php:199-304, 344-348` + `Common.php:348`）
4. **【P1 - 严重】`crm_leads` 缺少 `inquiry_id` / 时间索引 + `FIND_IN_SET` + `LEFT JOIN admin` 字符集失配导致全表扫描与临时表文件排序**（`Operator.php:91-93, 158-174`）
5. **【P2 - 中等】运营账号近全量记录正则脱敏开销及数组副本内存占用**（`PhonePrivacyService.php:437-448, 278-385`）
6. **【P2 - 中等】同步长耗时请求未释放 PHP Session 锁 + 前端无防重复点击机制（重复触发并发大导出易打满 PHP-FPM / MySQL 连接池）**

---

## 4. 权限、数据范围、筛选条件、返单排除与脱敏规则核对

后续任何分批或异步改造**必须严格保持以下口径 100% 等价**，不得扩大可见范围、漏掉筛选条件、出现重复/漏行，或泄露无权查看的完整号码。

### 4.1 权限与账号范围校验
1. **登录与基础节点权限**（`Common.php:38-64`）：
   - 必须校验已登录（`session('aid')` 有效且在 `admin` 表中 `is_open = 1`、用户名与会话一致）。
   - **现状风险发现**：本地 `auth_rule` 表中仅存在 `Operator/perList`（`id=315`），**不存在 `Operator/exportAll`**，因此 `Common::initialize()` 当前仅拦截未登录，未拦截无 `Operator/perList` 权限的账号。
   - **改造要求**：改造后新接口（创建导出任务 / 查询状态 / 下载文件）及 `Operator/exportAll` 应参照 `Common::shouldBypassFirstTimeoutChildAuth()`（`Common.php:108-153`）的思路：**非超管账号必须具备 `Operator/perList` 菜单权限**（或统一在 `auth_rule` 管控），且异步任务的状态查询与文件下载**必须强校验 `task.owner_admin_id === current_valid_identity.admin_id`**，跨账号（含他人甚至其他超管持同一 `task_id`）一律返回 `404` / 拒绝下载。
2. **运营人员 `inquiry_id` / `port_id` 强约束**（`Operator.php:152-182`）：
   - 必须按当前操作人 `admin_id` **实时从 `admin` 表查询** `inquiry_id`、`port_id`、`org`（禁止信任前端传入或过期 Session 快照）。
   - 若 `admin.inquiry_id` 为空（包括超管 `admin_id=1` 未配置 `inquiry_id` 的情形）：**必须构造必假条件 `1=0`，返回 0 条数据**。
   - 若 `admin.inquiry_id` 非空：强制 `c.inquiry_id = :inquiry_id`。
   - 若 `admin.port_id` 非空：按逗号拆分为非空正整数集合，强制 `(FIND_IN_SET(?, c.port_id) > 0 OR ...)`（注意改为参数绑定/整数白名单，消除原代码 `Operator.php:168` 字符串拼接风险）；若 `admin.port_id` 为空，则仅按 `inquiry_id` 过滤。

### 4.2 全部 8 项筛选条件核对（`per_list.html:273-350, 621-630` vs `Operator.php:69-149`）

| 序号 | 前端参数 | 后端 `perSearch` 过滤逻辑 | 分批/异步改造注意事项 |
|---|---|---|---|
| 1 | `keyword[status]` | `c.status = :status`（1=有效，2=公海） | 严格保留 |
| 2 | `keyword[contact]` | 在 `crm_contacts`（`is_delete=0`）中按 `contact_value LIKE %con%` OR `CONCAT(contact_extra, contact_value) LIKE %con%` OR（若纯数字不同）`vdigits LIKE %cleaned%` 匹配 `leads_id` | 建议改写为参数绑定的 `EXISTS (SELECT 1 FROM crm_contacts cc WHERE cc.leads_id = c.id AND cc.is_delete = 0 AND ...)`，避免超大 `IN` 与 SQL 拼接注入，且结果集与原逻辑严格一致 |
| 3 | `keyword[product_name]` | 先查 `crm_products` 中 `product_name LIKE %val%` 的 `id` 集合，再 `c.product_name IN ($productIds) OR c.product_name LIKE %val%` | 严格保留兼容历史文本与产品 ID 两种存法 |
| 4 | `keyword[kh_name]` | `c.kh_name LIKE %val%` | 严格保留 |
| 5 | `keyword[pr_user]` | `c.pr_user = :pr_user` | 严格保留 |
| 6 | `keyword[team_name]` | 按当前操作人 `org`（`OrgWhereHelper::getOrgWhere($admin['org'])`）查 `admin` 表同 `team_name` 的 `username` 集合，`c.pr_user IN ($usernames)`；为空则 `1=0` | 异步 Worker 内不可调用控制器 `getOrgWhere`，必须直接调用无 HTTP 副作用的 `OrgWhereHelper::getOrgWhere()`，且使用数据库最新 `admin.org` |
| 7 | `keyword[timebucket]` | `Common::getClientimeWhere($timebucket, 'c')` → `(c.at_time BETWEEN ... OR c.to_kh_time BETWEEN ...)`（`-2 hours` 为 `>=`） | 严格保留 `at_time OR to_kh_time` 双时间字段口径 |
| 8 | `keyword[at_time]` | 仅在 `timebucket` 为空时生效，同 `getClientimeWhere($at_time, 'c')` | 明确与业务确认：当 `timebucket` 与 `at_time` 同时为空时，是保持当前“导出全历史”行为，还是与列表一致回退 `'today'` |

### 4.3 返单排除规则核对（`Operator.php:98, 3824-3963`）
- 动态检查 `crm_leads` 实际字段：
  - 若存在 `source` 列：`(c.source IS NULL OR TRIM(IFNULL(c.source, '')) <> '返单')`
  - 若存在 `xs_source` 列（本地库存在）：`(c.xs_source IS NULL OR TRIM(IFNULL(c.xs_source, '')) <> '返单')`
- 动态查询 `crm_inquiry` 中 `TRIM(IFNULL(inquiry_name, '')) = '返单'` 的所有 `id`（本地库为 `[13]`）：
  - 若非空：`(c.inquiry_id IS NULL OR c.inquiry_id NOT IN (...))`
- **改造要求**：下沉到公共 Service 方法后与 `perSearch` 共用，禁止两套实现导致统计与导出口径漂移。

### 4.4 客户电话脱敏规则与防泄露核对（`PhonePrivacyService.php`）
- **完整号码白名单**：仅 `FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395]` 且账号有效（`is_open = 1`）。
- **普通账号（含运营人员 `group_id = 12`）**：
  - 客户状态为公海/非有效（`status === '2'` 或 `'3'`）：**强制脱敏**。
  - 客户有效（`status === '1'`）且 `(int)$row['pr_user_id'] === (int)$identity['admin_id']`：可见完整号码；**否则强制脱敏**。
- **联系方式格式与脱敏链路**：
  - `contact` 字段格式与 `Client::getContactAttr()` 保持完全一致：`contactType:contact_extra.contact_value`（按 `Client::CONTACT_MAP` 反向映射，`crm_contacts.is_delete = 0`，按该客户全部联系方式逗号拼接）。
  - 经过 `PhonePrivacyService::maskClientList()` / `maskClientRow()` 处理时，**每批行数据必须显式包含 `id`、`pr_user_id`、`status`、`contact`**，确保权属判断不退化、不误放行。
- **后台异步 Worker 专项安全约束**：
  - `PhonePrivacyService::currentIdentity()` 当前从 Web `Session` 取身份，CLI 下无 Session；`useIdentityForTest()` 仅限测试。
  - 因此异步方案中必须在 `PhonePrivacyService` 增加**受控的显式身份评估方法**（如 `maskClientRowsForAdminId(array $rows, int $adminId)`）：内部实时查询 `admin` 表校验 `admin_id > 0 && is_open === 1 && username !== ''`，失败则 fail-closed 全部脱敏；**绝不允许**在 Worker 中写明文完整号码后再依赖下载时脱敏，而应在**生成 XLSX 写入每一批数据时即按申请人的实时权限完成脱敏**，这样磁盘临时文件中永远不会出现申请人无权查看的明文手机号！
- **Excel 文本安全**：联系方式列写入时强制使用字符串类型，并对 `=`/`+`/`-`/`@` 开头且非纯电话的内容做防公式注入保护（或纯文本 `inlineStr` 写入，不解析公式）。

### 4.5 分批防重复、防漏行机制
- **禁止使用 `OFFSET/LIMIT`（`page=1,2,3...`）分批**：在 `ORDER BY c.id DESC` 下，导出期间若有新询盘写入，`OFFSET` 会导致批间记录重复；且深分页性能线性劣化。
- **必须使用主键键集游标分页（Keyset Pagination）**：
  1. 导出启动时先记录快照上界 `$maxId`（当前条件下 `MAX(c.id)`，或首个批次自然推进），每批查询条件附带 `c.id <= :maxId` 且（从第 2 批起）`c.id < :lastId`，排序 `ORDER BY c.id DESC LIMIT 1000`；
  2. 每批结束后更新 `$lastId = (int)end($batch)['id']`，同时仅用本批 ≤ 1000 个 `$leadIds` 执行 1 次 `crm_contacts WHERE is_delete = 0 AND leads_id IN (...) ORDER BY id ASC`；
  3. 严格保证：**零重复、零漏行、批间查询复杂度恒定、单次 `IN` 规模恒定 ≤ 1000**。

---

## 5. 现有基础设施盘点与方案 A / B 对比

### 5.1 项目现有可复用能力盘点

| 基础设施 | 现状核实 | 可复用程度与注意点 |
|---|---|---|
| **Redis** | 已部署于 `127.0.0.1:26739`（`select=1`，`config/cache.php`、`config/session.php`、`config/queue.php`、`Client.php:7822`），本地实测 `PING=true`，`phpredis` 支持 `eval` Lua 脚本 | **可直接复用**（注意使用独立键前缀如 `crm_in_export:`，勿与 `waimao_conflict_*` 混用） |
| **常驻 Worker + Supervisor 模式** | 项目已有经过生产加固的 `Client::conflict()` + `conflict_worker.php`（32 位 `random_bytes(16)` `task_id`、Lua 原子入队、`owner` 归属先绑定后入队、`pending/processing/done/failed` 状态机、MySQL 2006/2013 断线自动重连；文档显示生产 Supervisor 运行 `neimao_chongtuchaxun`） | **架构模式高度可复用**。需注意仓库中不含生产 Supervisor 配置文件，上线异步 Worker 需运维配合在 Supervisor 新增常驻项 |
| **`topthink/think-queue ^2.0`** | 已安装于 `composer.json`、`config/queue.php` 指向 Redis `select=1`，存在 `ExcelImport.php`、`ProductImportJobV2.php` | **慎用/需先核实**：1）`config/queue.php:4` 设置了 `'expire' => 60`，超过 60s 的长任务会被队列重投导致重复执行；2）线上是否运行 `queue:work` 守护进程在本工作区未证实；3）本地 PHP 日志曾记录单独运行脚本时因未走 `think` 入口出现 `Class 'think\Console' not found`。相比之下，参照 `conflict_worker.php` 编写独立 `export_worker.php`（或先核实并调大 `queue` 超时）更可控 |
| **安全流式文件下载与清理** | `SupplyChain.php:1266-1391` 已实现成熟的 `createSecureTempFilePath()`、`outputRankXlsxFile()`（`fopen` + `fpassthru` + `Content-Length` + `Cache-Control: private, no-store...` + `clearOutputBuffersSafely()` + `unlink` + `register_shutdown_function`） | **可直接复用**（下载流输出与响应头安全实践非常完善） |
| **前端轮询交互** | `application/admin/view/client/conflict.html` 已有 Layui + jQuery 轮询 `task_id` 状态的既有前端模式 | **可直接复用** |
| **流式 XLSX 写入能力** | 本地 PHP 7.4 已内置 `xmlwriter` 与 `zip`（`ZipArchive`），但无 `xlswriter` 扩展 | **零新增依赖**：可基于原生 `XMLWriter`（流式写 `inlineStr` 单元格到临时 `sheet1.xml`）+ `ZipArchive` 封装轻量级 `StreamingXlsxWriter`（约 200 行），恒定 O(1) 内存（~15~25 MB），彻底替代 PhpSpreadsheet 内存单元格树 |

### 5.2 方案 A vs 方案 B 深度对比

> **前提声明**：**不把单纯调大 Nginx `fastcgi_read_timeout` 或 PHP `max_execution_time` 当作最终修复**——调大超时既不能解决 N+1 数据库冲击与 PhpSpreadsheet OOM，还会长期占死 PHP-FPM Worker 进程池引发雪崩。

| 对比维度 | 方案 A：单次 HTTP 请求内分批查询 + 流式生成文件 | 方案 B：后台异步生成文件 + 页面轮询状态 + 安全下载（内核同样采用分批键集查询 + 流式 XLSX） |
|---|---|---|
| **核心流程** | 同步请求内：`session_write_close()` → 主键游标每批 1000 条查库 + 批量查 `crm_contacts` + 脱敏 → 流式写入临时 `.xlsx` → `fpassthru()` 输出并删除临时文件 | 1. `POST createExportTask`：校验权限/参数、绑定 `owner`、写并发锁、入 Redis 队列，**< 50ms 返回 `task_id`**<br>2. 独立常驻 Worker：按主键游标每批 1000 条查库 + 脱敏 + 流式写 `runtime/exports/` 临时 `.xlsx`，实时回写进度<br>3. `GET getExportTaskStatus`：前端每 1.5~2s 轮询状态/进度<br>4. `GET downloadExportFile`：校验 `owner` 后流式下载；到期由 Worker 定时清理 |
| **2 万条表现** | 消除 N+1 + 去除 PhpSpreadsheet 内存树和 `setAutoSize` 后，预计可压至 **~3~10 秒**，内存 **< 30 MB**，一般不会触发 60s 504 | Worker 后台 ~3~10 秒生成完毕，HTTP 请求全程 **< 100ms**，**彻底与 504 绝缘** |
| **5 万 / 10 万+ 条及高峰期表现** | **仍存在 504 天花板**：`crm_leads` 缺索引 + `FIND_IN_SET` + `at_time OR to_kh_time` 在生产大表高峰期扫描叠加 10 万行写入，总耗时仍可能逼近/超过 Nginx 60s 超时（且 `.xlsx` 写完临时文件前仍无首字节） | **稳定支撑 2 万、5 万、10 万乃至更大规模**：完全脱离 Nginx/PHP-FPM HTTP 超时链路，不受 60s 限制；可配置任务级超时与重试/失败明确提示 |
| **PHP-FPM 并发与防雪崩** | 导出期间持续占用 1 个 FPM 进程；用户无进度感知容易重复点击导致并发叠加 | FPM 进程瞬间释放；Redis 队列天然削峰串行/限流，且可按 `admin_id` 限制同时仅允许 1 个进行中的导出任务，防止重复点击打爆数据库 |
| **用户体验** | `window.location.href` 跳转期间无进度条，失败仅显示白屏/504 | 弹窗显示“排队中 → 已导出 X 条 → 准备下载”，失败给出清晰错误原因与重试入口 |
| **运维与部署依赖** | **零额外运维依赖**（纯 PHP 代码发布即可生效），天然支持多机负载均衡 | 需在生产 Supervisor 中新增 1 个导出 Worker 进程，并确保 `runtime/exports/` 可写；**若线上为多台 Web 负载均衡，需共享存储或固定下载路由**（需确认生产拓扑） |
| **临时文件与安全复杂度** | 临时文件在请求结束/shutdown 时立即 `unlink`，无留存窗口 | 需落实文件目录隔离（禁止放 `public/`）、`task_id` 随机性、`owner` 强校验、TTL 过期自动清理（如 30 分钟） |

### 5.3 推荐方案与落地策略

- **最终推荐方案：方案 B（后台异步任务 + 页面轮询 + 安全下载），且底层导出内核必须采用“主键游标分批查询 + 消除 N+1/冗余查询 + 原生 `XMLWriter`/`ZipArchive` 流式 XLSX 写入”**。
  - **推荐理由**：
    1. 目标明确要求“**稳定导出 2 万条及更多记录**”。当前 `crm_leads` 缺少 `inquiry_id`/时间索引且存在 `FIND_IN_SET`、`OR` 条件，随着业务数据持续增长，仅靠方案 A 仍无法从架构上根除未来 5 万~20 万条或高峰期锁竞争下的 Nginx 504 风险。
    2. 本项目已具备现成的 Redis（`127.0.0.1:26739`）、Supervisor 常驻 Worker 实践（`conflict_worker.php`）、前端轮询范式（`conflict.html`）以及流式安全下载工具（`SupplyChain.php`），落地方案 B 的技术风险和工程成本可控。
    3. 按项目分层规范（`Controller → Service → Model`），将“筛选条件构造 + 分批数据流 + 脱敏 + 流式 XLSX 生成”封装为无 HTTP 副作用的独立 Service：
       - **若生产为单机部署且可新增 Supervisor 进程**：直接完整交付方案 B；
       - **若短期运维暂不具备新增 Supervisor 条件（或生产为多机无共享存储）**：可先将同一套无状态 Service 接入 `Operator::exportAll()`（即**方案 A 作为第一阶段应急止血**，先将 2 万条从 >60s 压降至数秒级并消除 OOM），待共享存储/Supervisor 就绪后零重写切换至方案 B 外壳。
- **可选数据库索引配合（非阻塞但收益显著，需 DBA/运维低峰评估）**：
  - 在 `crm_leads` 增加 `(inquiry_id, id)` 复合索引，可令主键倒序游标分批查询直接走索引范围扫描，大幅降低大表全表扫描成本。

### 5.4 推荐的具体改动文件与方法（第二阶段规划，本阶段未改动）

严格遵循本项目 `application/` 分层架构（`Controller → Service → Model`）：

| 文件路径 | 变更类型 | 具体方法与职责 |
|---|---|---|
| `application/admin/service/OperatorInquiryExportService.php` | **新建（核心 Service）** | 1. `normalizeKeyword(array $rawParams): array`：统一参数标准化与时间互斥规则<br>2. `resolveOperatorContext(int $adminId): array`：实时查库获取 `admin_id/username/is_open/org/inquiry_id/port_id`（无 Session 依赖）<br>3. `buildBaseQuery(array $keyword, array $operatorCtx)`：纯 `Db::table('crm_leads')->alias('c')` 构建筛选、返单排除、运营 `inquiry_id`/`port_id` 限制（使用 `EXISTS` 替代 `contact` 超大 `IN`；不 `LEFT JOIN admin`，改用一次性内存 `$adminTeamMap` 映射 `team_name`）<br>4. `exportToXlsxFile(int $adminId, array $keyword, string $targetFile, callable $onProgress = null): array`：按 `c.id DESC` 键集游标每批 1000 条查库，仅取导出所需 14 列，批量查本批 `crm_contacts` 组装 `contact`、按 `PhonePrivacyService` 脱敏后流式写入 `.xlsx`，定期回调写入进度 |
| `application/admin/service/StreamingXlsxWriter.php` | **新建（通用流式写入器）** | 基于 PHP 原生 `XMLWriter` + `ZipArchive` 实现 O(1) 内存流式 `.xlsx` 写入：支持自定义固定列宽（彻底取消 `setAutoSize(true)`）、表头样式、全文本 `inlineStr`（防止手机号科学计数法与公式注入）、异常时自动清理半成品临时文件 |
| `application/admin/service/PhonePrivacyService.php` | **小幅扩展** | 新增 `maskClientRowsForAdminId(array $rows, int $adminId): array`（复用现有 `canViewFullClientPhone` 与 `maskClientPhoneFields` 核心逻辑，按 `admin_id` 实时查库验证 `is_open=1`，校验失败 fail-closed 全脱敏；不修改现有任何 Web 入口签名与行为） |
| `application/admin/service/OperatorExportTaskService.php` | **新建（异步任务编排）** | 复用 `Client::conflict` 的 Redis 安全范式：生成 32 位 `random_bytes(16)` `task_id`、单用户并发防抖锁、先写 `owner` 归属键（TTL > 任务生命周期）再 Lua 原子入队、状态机 `pending → processing → done / failed`、进度更新、任务文件归属校验与 `runtime/exports/operator_inquiry/` 过期文件自动清理 |
| `export_operator_worker.php`（项目根目录，或 Console Command） | **新建（常驻 Worker）** | 参照 `conflict_worker.php` 结构：`blPop` 消费 `crm_in_operator_export_queue`、MySQL 2006/2013 断线重连、调用 `OperatorInquiryExportService::exportToXlsxFile()` 生成文件、更新 Redis 状态/进度、每次循环顺带清理过期导出文件 |
| `application/admin/controller/Operator.php` | **薄 Controller 改造** | 1. 保留 `perSearch()` 供页面分页列表使用（顺手评估将 `perSearch()` 列表也补齐 `with('contacts')` 以优化列表页性能，但保持返回结构完全不变）<br>2. 新增 `createExportTask()`、`getExportTaskStatus()`、`downloadExportFile()`（下载流复用 `SupplyChain::outputRankXlsxFile` 安全范式）<br>3. 兼容旧入口 `exportAll()`（鉴权收口至 `Operator/perList` 权限；按部署策略转发或降级使用同一流式 Service） |
| `application/admin/controller/Common.php` | **权限放行对齐** | 参照 `shouldBypassFirstTimeoutChildAuth()` 增加对 `Operator` 导出配套子接口（`createExportTask`/`getExportTaskStatus`/`downloadExportFile`/`exportAll`）的 `Operator/perList` 权限联动校验，防止未授权账号越权调用或合法运营账号被拦截 |
| `application/admin/view/operator/per_list.html` | **前端交互改造** | 将 `exportAll` 按钮由 `window.location.href` 改为：防重复点击禁用 → AJAX POST `createExportTask` → Layui 进度弹窗定时轮询 `getExportTaskStatus` → 状态 `done` 后触发隐藏 iframe / `location.href` 下载 `downloadExportFile?task_id=...`；明确处理 `failed`、超时与无数据提示 |

---

## 6. 日志与数据库只读检查结果

### 6.1 日志核查（严格区分已核实与未核实）

| 检查对象 | 核查结果 | 状态 |
|---|---|---|
| **线上生产环境失败时间附近的 Nginx 错误日志（`upstream timed out`）、PHP-FPM 日志（`Fatal error` / `Allowed memory size` / `request_terminate_timeout`）、ThinkPHP 日志** | **本工作区为本地开发环境，无法访问生产服务器日志目录** | **未核实** |
| **本地项目 ThinkPHP 日志（`runtime/log/`）** | 检索全部日志文件（含最新 `runtime/log/202612/21.log`），未见 `ExportAll received params` 或 `exportAll` 相关报错记录 | 已检查（本地无复现记录） |
| **本地 phpStudy Nginx 日志（`F:\phpstudy_pro\Extensions\Nginx1.15.11\logs\error.log`）** | 仅存在历史其他路径（如 `Operator/main`、`phpmyadmin`）的 `upstream timed out (10060)` 记录，无 `Operator/exportAll` 记录 | 已检查（本地无复现记录） |
| **本地 phpStudy PHP 错误日志（`F:\phpstudy_pro\Extensions\php\php7.4.3nts.log`）** | 无 `exportAll` 或 `Allowed memory size` 报错记录 | 已检查（本地无复现记录） |
| **本地 Nginx / PHP 配置参考** | 本地 `Nginx1.15.11/conf/nginx.conf` 与 `vhosts/guoneizuixinone.hnyugong.com_80.conf` **未显式设置 `fastcgi_read_timeout`**（即采用 Nginx 默认 **60s**）；本地 `php.ini` 为 `max_execution_time=300`、`memory_limit=256M`、`output_buffering=4096` | 本地已核实（**线上实际值未核实**） |

### 6.2 本地数据库只读核查（`crmneimao`，MySQL `5.7.26`）

> 说明：本地库仅含测试样本数据（`crm_leads`: 112 行、`crm_contacts`: 229 行、`admin`: 98 行、`crm_inquiry`: 8 行、`crm_inquiry_port`: 73 行、`crm_products`: 218 行），**表结构、索引定义、字符集排序规则与字段存在性具有直接参考价值**；执行计划在百万级生产表上会更严峻，需线上低峰复核。

1. **核心表结构与字符集发现**：
   - `crm_leads` 共 **42 列**：存在 `xs_source`，不存在 `source`；`inquiry_id` 为 `varchar(255) utf8mb4_general_ci`、`port_id` 为 `varchar(255) utf8mb4_general_ci`、`pr_user` 为 `varchar(30) utf8mb4_general_ci`。
   - `admin`：`username` 为 `varchar(20) utf8_general_ci`、`inquiry_id` 与 `port_id` 为 `varchar(255) utf8_general_ci`。
   - **关键失配**：`crm_leads.pr_user`（`utf8mb4_general_ci`）与 `admin.username`（`utf8_general_ci`）排序规则不一致，导致 `LEFT JOIN admin a ON c.pr_user = a.username` 无法命中 `admin.admin_username` 唯一索引。
   - **运营账号配置分布**：本地 `group_id = 12` 运营账号共 13 人，13 人均配 `inquiry_id`，12 人配 `port_id`；超管 `admin_id = 1` 的 `inquiry_id` 为 `NULL`、`port_id` 为空字符串。
   - **返单渠道**：`crm_inquiry` 中 `inquiry_name = '返单'` 对应 `id = 13`。
2. **索引核查（`SHOW INDEX`）**：
   - `crm_leads`：有 `PRIMARY(id)`、`kh_name`、`idx_pr_user`、`idx_pr_user_id`、`idx_status_success_id(status,issuccess,id)`、`idx_auto_candidate_base(status,issuccess,pr_user_id,at_time)` 等；**缺少 `inquiry_id`、`at_time`、`to_kh_time`、`port_id` 的可用单列/前导索引**。
   - `crm_contacts`：有 `PRIMARY(id)`、`leads_id`、`idx_is_delete`、`idx_contact_value`、`inx_vdigits`、`idx_delete_type_contact(is_delete,contact_type,contact_value)`。单条 `WHERE is_delete=0 AND leads_id=?` 能走 `leads_id` 索引（`type=ref`），但 2 万次 N+1 叠加往返开销依然巨大；改为每批 1000 个 ID 的 `WHERE is_delete=0 AND leads_id IN (...)` 可高效复用 `leads_id` 索引。
   - `admin`：有 `PRIMARY(admin_id)`、`admin_username(username)`（唯一索引，确认 `LEFT JOIN` 不会产生重复行）。
3. **只读 `EXPLAIN` 代表性结果**：
   - **带 `inquiry_id` + 时间范围 + 返单排除 + `LEFT JOIN admin` + `ORDER BY c.id DESC`**：
     - `c (crm_leads)`: `type=ALL`, `possible_keys=null`, `Extra="Using where; Using temporary; Using filesort"`
     - `a (admin)`: `type=ALL`, `possible_keys=null`, `Extra="Using where; Using join buffer (Block Nested Loop)"`
   - **带 `FIND_IN_SET('1', c.port_id) > 0`**：同上，全表扫描 + BNL + `Using temporary; Using filesort`。
   - **`COUNT(*)` 查询**：`c` 全表扫描 + `a` 索引全扫（BNL）。
   - **ThinkPHP 实际生成数据 SQL 验证（`fetchSql(true)`）**：
     ```sql
     SELECT `c`.*,`a`.`team_name` FROM `crm_leads` `c` LEFT JOIN `admin` `a` ON `c`.`pr_user`=`a`.`username` WHERE `c`.`inquiry_id` = '10' ORDER BY `c`.`id` DESC LIMIT 0,9223372036854775807
     ```

---

## 7. 验收用例（供第二阶段实施后验证）

### 7.1 规模与性能验收用例

| 用例编号 | 数据规模 | 测试场景 | 预期结果 |
|---|---|---|---|
| **P01** | **0 条** | 筛选条件无命中，或当前账号未配置 `inquiry_id` | 明确提示“没有可导出的数据”，不生成空损坏文件、不报 500 |
| **P02** | **4 条** | 运营账号按今日/指定客户名导出小批量 | 1 秒内完成（或异步秒级完成），正常下载打开 `.xlsx`，列头、列序、数据、状态文本与原 `exportToExcel()` 100% 一致 |
| **P03** | **约 3,000 条** | 运营账号导出月度/季度约 3,000 条记录 | 全流程无超时、无报错，导出总行数与 `perSearch` `count` 严格一致，无重复行、无漏行 |
| **P04** | **约 20,000~30,000 条** | 运营账号导出年度/宽范围 2 万+ 条记录 | **无 Nginx 504 / 无 PHP OOM**；Worker 内存峰值稳定在 `< 64 MB`；浏览器进度正常更新并成功下载完整 `.xlsx`，Excel/WPS 打开无修复警告，行数严格一致 |
| **P05** | **更大规模（50,000~100,000+ 条）** | 压测/预发造数验证大规模导出与导出期间并发写入新询盘 | **无 504 / 无 OOM**；导出期间持续插入新 `crm_leads` 记录时，依靠主键键集游标，导出文件**无重复 ID、无批间漂移**；并发连点导出按钮被幂等/防重锁拦截，不打满 FPM/MySQL |

### 7.2 权限、口径与脱敏验收用例

| 用例编号 | 验证维度 | 测试场景 | 预期结果 |
|---|---|---|---|
| **S01** | **运营 `inquiry_id`/`port_id` 边界** | 运营 A（配渠道 10 + 端口 1,2）、运营 B（仅配渠道 10 无端口）、运营 C（未配 `inquiry_id`）分别导出 | A 仅含渠道 10 且 `port_id` 交集 1/2 的记录；B 含渠道 10 全部端口；C 返回 0 条；篡改请求参数无法越权 |
| **S02** | **全部 8 项筛选条件 + 返单排除** | 逐一及组合测试 `team_name`、`status`、`contact`、`product_name`（ID/名称）、`kh_name`、`pr_user`、`timebucket`、`at_time` | 导出记录集合与 `perSearch` 列表集合完全一致；任何 `xs_source='返单'` 或 `inquiry_id=返单渠道` 均被排除 |
| **S03** | **电话脱敏矩阵** | 分别用运营普通账号（本人客户/他人客户/公海客户）、白名单账号（`admin_id=1/395` 若配渠道）导出，检查生成的 `.xlsx` 明文内容（含解压 `sheet1.xml` 核查） | 非白名单账号下，他人有效客户与全部公海客户联系方式均按 `PhonePrivacyService` 脱敏（如 `138****5678` 或 `***********`），**临时文件与下载文件均无越权明文号码**；仅本人有效客户与白名单账号可见完整号码 |
| **S04** | **异步任务安全与清理** | 账号 A 创建任务获取 `task_id`，账号 B（含超管）持同一 `task_id` 调 `getExportTaskStatus` / `downloadExportFile`；等待超过 TTL 后再次下载 | 跨账号访问严格返回 `404`/拒绝；下载响应含 `Cache-Control: private, no-store...`；临时文件不可通过 Web 路径直接访问；TTL 到期后磁盘临时文件被自动清理 |
| **S05** | **权限节点校验** | 无 `Operator/perList` 权限的普通业务员账号直接请求导出相关接口 | 被拒绝访问，不得绕过页面权限导出数据 |

---

## 8. 尚需确认的信息（进入第二阶段前请确认）

1. **生产服务器实际配置与失败日志**：
   - 生产 Nginx `fastcgi_read_timeout`、`proxy_read_timeout`（若前置有 SLB/WAF/反代）；
   - 生产 PHP-FPM `max_execution_time`、`request_terminate_timeout`、`memory_limit`；
   - 本次 2 万条导出失败时间点附近的生产 Nginx `error.log` 与 PHP-FPM 日志（确认是纯 504 还是伴随 PHP `Allowed memory size` OOM）。
2. **生产部署拓扑与运维权限（决定直接上方案 B 还是分两步走）**：
   - 生产环境是**单台 Web 服务器**还是**多台负载均衡**？若为多机，是否有共享文件系统（NFS/OSS）存放异步导出文件？
   - 是否允许在生产 Supervisor 中新增 1 个常驻导出 Worker 进程（参照现有 `neimao_chongtuchaxun`）？以及线上当前是否已有运行中的 `php think queue:work`？
3. **生产数据规模与表结构差异**：
   - 生产 `crm_leads`、`crm_contacts` 的实际总行数，以及单个运营账号单次导出历史最大预期条数（例如 2 万、5 万还是 20 万+）；
   - 生产 `crm_leads` 是否已额外建有 `inquiry_id` / `at_time` 索引（需在生产低峰期只读执行 `SHOW INDEX FROM crm_leads` 与 `EXPLAIN` 核对）。
4. **业务口径微调确认**：
   - 前端切到“自定义日期”且未填 `at_time` 时点击“导出全部数据”，业务期望是**导出全历史**（当前行为）还是与列表一致默认 `'today'`？
   - 导出文件的列集合（当前 12 列：`团队名称、客户名称、产品、地区、联系方式、客户级别、客户来源、客户状态、成交状态、最新跟进记录、负责人、创建时间`）与文件名格式（当前 `客户列表_YYYYMMDD.xlsx`）是否保持完全不变？
   - 若单次导出极大（例如超过 10 万~50 万条），是否需要设定合理上限或分文件/CSV 选项？
