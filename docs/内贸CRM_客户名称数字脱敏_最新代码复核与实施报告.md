# 内贸 CRM 客户名称数字脱敏：最新代码复核与实施报告

> 生成时间：2026-12-21  
> 工作区：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`  
> 技术栈：ThinkPHP 5.1 / PHP 7.4.3 / MySQL（`crmneimao`）/ Redis（`127.0.0.1:26739` db `1` 前缀 `crm_in_`）/ Layui / jQuery

---

## 一、当前完整 HEAD、开始时工作区状态及本次修改基线

| 基线项 | 核实结果 |
|---|---|
| 实际工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`（已核对 `config/database.php` = `crmneimao`、`config/cache.php` 前缀 `crm_in_`，确认为河南豫工机械内贸 CRM） |
| Git 分支 | `master` |
| 开始时完整 HEAD | `ca90359c1d70f1b1b98f3749d20873dc10daa258`（提交信息：`运营管理的我的询盘，导出全部数据，改成使用队列下载`） |
| 前序电话脱敏提交 | `f42b6f3561f9ef3e9d9a12ad776550766a3e5013`（`阶段性完成内贸CRM客户及订单电话号码脱敏、权限保护与安全修复`） |
| 开始时 `git status --short` | 干净（无未提交变更；「我的询盘导出全部数据队列下载」改造已完整提交至 `ca90359`，本次未覆盖其任何代码） |
| `git remote -v` | `origin`（Gitee `final-version-of-crm.git`）、`github`、`github2`、`github3` |
| 修改前 `PhonePrivacyService.php` 基线 | 1330 行，SHA-256 = `0C7949663AA8E2842B0C10078262AC278089D5EAA9376A1ED55A50A47F21E4C1` |
| 修改后 `PhonePrivacyService.php` SHA-256 | `DB359849EC216249785A8AF239643FB490B52AE58E242841B5E3174E67CEF539` |
| 本次 Git 操作守则 | 未执行任何 `git reset / restore / checkout / clean / pull / merge / add / commit / push`，仅在工作区实施最小必要业务修改并新增报告与 `runtime/` 独立测试文件 |

---

## 二、旧分析报告中因最新代码变更而失效的结论核对

对比第一阶段报告《内贸CRM_客户名称数字脱敏与电话号码间接泄露专项分析报告.md》与当前 HEAD `ca90359` 源码：

| 维度 | 旧报告结论 | 当前最新源码实际状态 | 本次处理结论 |
|---|---|---|---|
| Git 基线 | 旧 HEAD `66ea3181` + 未提交变更 | HEAD 已推进至 `ca90359c1d70f1b1b98f3749d20873dc10daa258`，工作区干净 | 以 `ca90359` 为唯一实施基线 |
| `PhonePrivacyService.php` 版本 | 1261 行，SHA-256 `4A9BC711...`，仅支持 Session 判权 | 1330 行，SHA-256 `0C794966...`，已含显式身份方法 `resolveIdentityByAdminId()` / `maskClientRowForIdentity()` / `maskClientListForIdentity()` / `maskClientListForAdminId()` | 直接在 `maskClientPhoneFields()` 中扩展客户名称脱敏，天然兼容 Session 与 Worker 显式身份 |
| 运营「我的询盘导出全部数据」 | 旧报告称 `Operator::exportAll()` 同步调用 `perSearch()` + PhpSpreadsheet | 已改为异步队列导出：`Operator::createExportTask()` / `getExportTaskStatus()` / `downloadExportFile()` + `OperatorExportTaskService` + `OperatorInquiryExportService` + `StreamingXlsxWriter` + `export_operator_worker.php`；旧 `exportAll()` 已废弃 | 完整复核队列全链路，**无需改动队列系统本身**，由 `maskClientListForIdentity()` 自动覆盖 Worker 导出 |
| `Operator.php` 方法与行号 | 旧报告标注 `opMain()` 与旧行号 | 实际方法名为 `Operator::main()`，行号因队列改造偏移约 77 行 | 按最新行号精准修改 `dialogue()` / `main()` / 明细与导出采集方法 |
| 额外发现的未覆盖/嵌套点 | 旧报告未覆盖 `Liberum::liberumSearch()`、未发现 3 处嵌套二次脱敏链路、未列 `Clues::edit()` | 核查发现 `Liberum::liberumSearch()` 遗漏脱敏；发现 `Client::checkOrderSearch()` / `jsonRestrictedCheckOrderFollowDetail()` / `importLog()` 存在真实嵌套调用；`Clues::edit()` 已有电话保护需补充名称保护 | 一并纳入本次最小修改并验证 |
| 预计修改文件数 | 旧报告估算 10 个文件 | 实际最小必要范围为 **12 个业务文件**（11 个 PHP + 1 个模板），无冗余改动 | 以实际调用链为准，不凑数也不遗漏 |

---

## 三、当前客户名称实际输出和写入链路核对表

### 3.1 对外输出链路（均在后端输出边界完成脱敏）

| 模块 / 入口 | 原始名称来源与字段别名 | 权限依据（复用既有电话权限） | 最终输出载体 | 处理位置与状态 |
|---|---|---|---|---|
| 客户列表 / 我的客户 / 检查客户 / 公海列表（`Client::index/perCliList/checkClient/checkClientSearch/mySearch/personClientSearch` 等） | `crm_leads.kh_name`（含别名 `kh_name_display` / `client_name`） | 客户负责人 `pr_user_id` + 公海状态 `status in (2,3)` + 白名单（1/395） | JSON / Layui 表格 / Layui 导出 | `PhonePrivacyService::maskClientPhoneFields()`（已覆盖） |
| 公海独立查询（`Liberum::liberumSearch`、`Liberum::index` 等） | `crm_leads.kh_name` | 同客户规则（公海记录 `status=2` 即使有残留 `pr_user_id` 亦强制脱敏） | JSON / Layui 表格 | `Liberum::liberumSearch()` 补齐 `maskClientList()`（已覆盖） |
| 客户详情 / 编辑页 GET / 跟进弹窗 / 负责人历史（`Client::edit` GET、`dialogue`、`getOwnerHistory`、`CheckOrderService::buildRestrictedFollowDialogClient`） | `crm_leads.kh_name` | 同客户规则 | HTML 模板 / 隐藏域 / JS 初始化 / JSON | `Client::edit()` GET 4120 行二次查库后强制 `maskClientRow()` + `edit.html` 只读提示；`getOwnerHistory()` 补选 `l.status` 并 `maskClientRow()`（已覆盖） |
| 订单列表 / 检查订单 / 订单详情 / 审核 / 编辑页 GET / 打印 / 导出（`Order::index/personindex/clientSearch/edit/detail`、`CheckOrderService::search`） | `crm_client_order.cname`（含别名 `kh_name` / `customer_name`） | 订单负责人 `pr_user_id` + 白名单（1/395），与既有订单电话权限完全一致 | JSON / HTML / 打印 / Excel 导出 | `PhonePrivacyService::maskOrderRow()` / `maskOrderList()`（已覆盖） |
| 订单新增前客户校验 / 订单跟进关联客户 / 订单草稿恢复（`Order::changeyewu`、`Order::getLatestDraft`、`OrderService::resolveOrderClientForFollow` / `resolvePendingOrderClientForFollow`） | `crm_leads.kh_name` / `crm_client_order.cname` | 关联客户权限（`canViewFullClientPhone`）；草稿同时校验订单权限与关联客户权限 | JSON（`custname` / `msg` / `formData.cname`） | `Order.php` 与 `OrderService.php`（已覆盖） |
| 发货选单 / 6 个发货列表（草稿/我的/失败/全部/待审）/ 详情 / 快照（`ShippingApplyService`） | `crm_client_order.cname`、`crm_shipping_apply.customer_name`、`crm_shipping_apply_round_snapshot.header_json` | **按关联订单负责人** `crm_client_order.pr_user_id` 判权（与发货电话权限一致） | JSON / 详情 / 快照 JSON | `ShippingApplyService` 6 个列表接入 `maskShippingApplyList()`（单次 IN 批量查单，无 N+1）+ `maskShippingHeader()` 同步脱敏 `customer_name`/`cname`/`header_json`（已覆盖） |
| 成交客户审核（`SuccessClientApplyService::getApplyList` / `getApplyDetail`） | `crm_success_client_apply.kh_name`、`crm_leads.kh_name` | 关联客户 `crm_leads.pr_user_id` + `status` | JSON / 审核详情 | `SuccessClientApplyService` 调用 `maskClientList()` / `maskCustomerNameForClient()`（已覆盖） |
| 运营首页 / 运营询盘明细 / 数据统计明细与 Excel 导出（`Index::main`、`Operator::dialogue/main`、`Operator` 与 `DataStatistics` 业绩/询盘产品/未知来源明细与导出） | `crm_client_order.cname`、`crm_leads.kh_name` | 订单明细按订单负责人；询盘明细按客户负责人与公海状态；汇总统计始终用原始数据分组聚合，仅在输出明细前脱敏 | HTML / JSON / 多 Sheet XLSX | `Index.php`、`Operator.php`、`DataStatistics.php`（已覆盖） |
| 查重与 Redis 冲突结果（`Client::getConflictResult` / 批量导入冲突） | 冲突行 `kh_name`、`repeat_info` | 按关联 `leads_id` 客户权限 | JSON | `PhonePrivacyService::maskConflictResultList()`（已覆盖） |
| 询盘常规导出与队列导出（`maskInquiryExportRows` + `OperatorInquiryExportService::exportToXlsxFile`） | `crm_leads.kh_name`（列索引 `1` / 键 `kh_name`） | 常规按当前登录身份；队列导出按任务绑定 `owner_admin_id` 显式身份 | XLSX 文件流 | `maskInquiryExportRows()` + `maskClientListForIdentity()`（已覆盖） |
| 操作日志 / 转移消息 / 导入日志（`maskOperationLogRows` / `maskStructuredText` / `maskStructuredArray`） | `客户[...]`、`客户名称:...`、结构化 JSON 中的 `kh_name`/`cname`/`client_name`/`customer_name`/`custname`/`客户名称` | 按关联客户权限（无权或未知主体 fail-closed 脱敏） | JSON / 日志列表 | `PhonePrivacyService::maskStructuredText()` / `maskStructuredArray()`（已覆盖） |

### 3.2 写入保护链路（服务端保护原始名称，绝不允许脱敏名入库）

| 写入入口 | 保护策略（前端只读仅作提示，服务端强校验） | 事务锁内二次校验 |
|---|---|---|
| `Client::edit()` POST | 判定 `$protectClientName = !PhonePrivacyService::canEditClientName($clientForPermission)`；受保护时跳过 `kh_name` 查重（避免提交的脱敏名误撞其他记录唯一索引）且不写入 `$data['kh_name']` | 在 `lock(true)` 事务内基于 `$lockedLead` 二次校验 `canEditClientName($lockedLead)`，无权则强制 `unset($data['kh_name'])` |
| `Order::add()` POST | 无论正式提交还是 `save_type=draft`，服务端优先通过清洗后的 `$cleanContact` 从可信 `crm_leads` 查出原始 `kh_name` 覆盖 `$data['cname']` | 延续原有订单归属与协同人下单权限规则，不依赖前端传来的脱敏 `cname` |
| `Order::edit()` POST | 若当前人无权编辑该订单名称（`!canEditOrderName`）或提交值疑似被脱敏/与关联客户脱敏值一致，则禁止覆盖原 `cname`；合法更换客户时从可信客户表取原始 `kh_name` | 在 `lock(true)` 事务内基于 `$lockedOrderForPhone` 再次校验 `canEditOrderName()`，无权时强制恢复 `$lockedOrderForPhone['cname']` |
| `Order::autosaveDraft()` POST | 与 `Order::add()` / `edit()` 一致：通过可信客户记录取得原始 `kh_name`；更新已有草稿时在 `lock(true)` 事务内基于 `$lockedDraft` 二次校验，防止草稿原名被脱敏名覆盖 | 已在事务锁内二次校验并保持原始值 |
| `Clues::edit()` POST | 当 `!$canEditPhone` 时忽略 POST 提交的 `xs_name` / `kh_name` | 保留数据库原始名称 |

---

## 四、实际修改的业务文件、方法、原因及关键代码位置

共修改 **12 个业务文件**（`558 insertions(+), 64 deletions(-)`），全部位于 `application/admin/` 对应分层内：

1. **`application/admin/service/PhonePrivacyService.php`**（核心服务，+353 / -5 行）
   - `maskCustomerName()`（约 470–510 行）：实现独立客户名称 ASCII 数字累计脱敏算法（0–3 位不变、4 位藏第 4 位、5 位藏 4–5 位、6 位藏 4–6 位、≥7 位仅藏 4–7 位，跨文字/标点累计，不因原始含 `*` 跳过）。
   - `maskCustomerNameForIdentity()` / `maskCustomerNameForClient()` / `maskCustomerNameForOrder()` / `maskCustomerNameForShipping()`（约 512–610 行）：完全复用既有 `canViewFullClientPhoneForIdentity()` / `canViewFullOrderPhone()` / `canViewFullShippingPhone()` 判权逻辑，并引入按实体作用域（`entityScope`）键控的有界防重复脱敏注册表（`$maskedNameRegistry` / `$maskedStructuredTextRegistry`，上限 4096，并在 `useIdentityForTest()` / `resetMaskedNameGuardForTest()` 中清理），防止嵌套公共方法重复脱敏且绝不误伤原始含 `*` 名称。
   - `canEditClientName()` / `canEditOrderName()`（约 615–630 行）：复用 `canEditClientPhone()` / `canEditOrderPhone()`。
   - `maskClientPhoneFields()`、`maskOrderRow()`、`maskInquiryExportRows()`、`maskConflictResultList()`、`maskShippingHeader()`、`maskShippingApplyList()`、`maskStructuredText()`、`maskStructuredArray()`：在既有电话脱敏边界同步加入客户名称脱敏（其中 `maskShippingApplyList()` 单次批量查询 `crm_client_order.pr_user_id`，清理临时 `_mask_order_id`，零 N+1）。
   - **未修改任何既有电话号码脱敏函数**（主电话、辅助电话、订单电话、收货电话格式与规则 100% 保持原样）。

2. **`application/admin/controller/Client.php`**（+45 / -6 行）
   - `edit()` POST（约 3606–3880 行）：增加 `$protectClientName`、跳过受保护时的 `kh_name` 查重（有权且重名时确保释放 `redisUnLock()`）、并在 `lock(true)` 事务内基于 `$lockedLead` 二次校验并 `unset($data['kh_name'])`。
   - `edit()` GET（约 4120–4129 行）：修复原 4110 行二次查库覆盖已脱敏 `$result` 的缺陷，重新计算 `$canEditPhone`、执行 `PhonePrivacyService::maskClientRow($result)` 并分配 `canEditCustomerName`。
   - `getOwnerHistory()`：补选 `l.status` 并调用 `PhonePrivacyService::maskClientRow()`。
   - `checkOrderSearch()`、`jsonRestrictedCheckOrderFollowDetail()`、`importLog()`：移除 3 处确认存在的冗余嵌套二次脱敏调用（底层 Service 已脱敏）。

3. **`application/admin/view/client/edit.html`**（+9 行）
   - 无编辑权限（`!canEditPhone`）时为 `input[name="kh_name"]` 增加 `readonly`、灰显样式及 `#khNamePrivacyTip` 提示（仅作 UX 提示，真实保护在服务端）。

4. **`application/admin/controller/Order.php`**（+82 / -11 行）
   - `changeyewu()`：使用 `maskCustomerNameForClient()` 同步脱敏返回 JSON 中的 `custname` 及 `msg`。
   - `add()` POST：服务端从可信 `crm_leads` 记录回填原始 `kh_name` 作为 `$data['cname']`。
   - `edit()` POST：事务前及 `lock(true)` 事务内基于 `$lockedOrderForPhone` 二次校验 `canEditOrderName()`，保护原有 `cname` 不被脱敏展示值或篡改参数覆盖。
   - `getLatestDraft()`：结合订单权限与关联客户权限脱敏草稿 `cname`。
   - `autosaveDraft()`：服务端优先从可信客户表取原始 `kh_name`，并在 `lock(true)` 事务内二次校验保护已有草稿原名。

5. **`application/admin/service/OrderService.php`**（+4 行）
   - `resolveOrderClientForFollow()`、`resolvePendingOrderClientForFollow()`：按客户权限脱敏返回的 `kh_name`。

6. **`application/admin/service/ShippingApplyService.php`**（+22 / -2 行）
   - `searchOrdersForApply()`：补选 `o.pr_user_id` 并调用 `maskCustomerNameForShipping()`。
   - `listDrafts()`、`listMyApplies()`、`listFailedApplies()`、`listAllApplies()`、`listPendingApplies()`：补选 `order_id` 传递 `_mask_order_id` 给 `PhonePrivacyService::maskShippingApplyList($data)` 批量按关联订单负责人脱敏。

7. **`application/admin/service/SuccessClientApplyService.php`**（+9 / -2 行）
   - `getApplyList()`：对列表调用 `PhonePrivacyService::maskClientList($rows)`。
   - `getApplyDetail()`：补选 `pr_user_id`，同步脱敏 `$apply['kh_name']` 与 `$lead`。

8. **`application/admin/controller/DataStatistics.php`**（+23 / -5 行）
   - `getMemberPerformanceDetail()`、`getOperationInquiryUnknownSourceDetailData()`（批量）、`collectBusinessPerformanceExportData()`、`collectTeamPerformanceExportData()`、`collectInquiryProductExportData()`：在完成全部查询、分组和金额聚合之后，仅对输出明细行中的 `cname` / `kh_name` 按对应订单或客户权限脱敏。

9. **`application/admin/controller/Operator.php`**（+30 / -6 行）
   - `dialogue()`、`main()`、`getMemberPerformanceDetail()`、`getOperationInquiryUnknownSourceDetailData()`、`collectBusinessPerformanceExportData()`、`collectTeamPerformanceExportData()`、`collectInquiryProductExportData()`：按对应对象权限脱敏客户名称，保持分组统计口径不变。

10. **`application/admin/controller/Index.php`**（+2 / -1 行）
    - `main()`：补选 `l.pr_user_id,l.status` 并对首页客户列表调用 `PhonePrivacyService::maskClientList()`。

11. **`application/admin/controller/Liberum.php`**（+1 行）
    - `liberumSearch()`：对公海列表数据补齐 `PhonePrivacyService::maskClientList()`（修复此前遗漏的公海列表脱敏缺口）。

12. **`application/admin/controller/Clues.php`**（+9 行）
    - `edit()` POST：在已有 `!$canEditPhone` 保护基础上同步保护 `xs_name` / `kh_name`。

---

## 五、新「我的询盘导出全部数据」队列下载全链路审查与名称脱敏验证

### 5.1 全链路机制审查（未修改队列架构代码）

| 阶段 | 代码位置 | 身份/权限与隔离机制 | 客户名称处理情况 |
|---|---|---|---|
| 1. 任务创建 | `Operator::createExportTask()` -> `OperatorExportTaskService::createTask()` | 校验 Session 身份有效 + `Operator/perList` 菜单权限（`hasPerListMenuPermission`）；Redis 写入 `owner:{taskId}` 与 `task:{taskId}.owner_admin_id = $adminId`；防重键 `filter_hash` 绑定当前 `$adminId`，不同用户永不复用同一文件 | 安全绑定任务归属人 |
| 2. 后台 Worker 执行 | `export_operator_worker.php` -> `OperatorExportTaskService::executeClaimedTask()` -> `OperatorInquiryExportService::exportToXlsxFile()` | **不依赖任何浏览器 Session**；启动时与发布前双次从 DB 重新核验 `owner_admin_id` 的 `is_open=1`、`has_menu_permission`、`inquiry_id`、`port_id`、`org`；通过 `PhonePrivacyService::resolveIdentityByAdminId($adminId)` 构造显式 `$privacyIdentity` | 按 1000 条/批 keyset 分页查询（含 `c.id,c.kh_name,c.status,c.pr_user_id`），批量加载 `crm_contacts`，写入单元格前调用 `PhonePrivacyService::maskClientListForIdentity($batchRows, $privacyIdentity)`，**本次改造后自动同步脱敏 `kh_name` 与电话，零额外 SQL、零内存膨胀** |
| 3. XLSX 文件生成 | `StreamingXlsxWriter` | 仅输出 `inlineStr` XML 至 `runtime/exports/operator_inquiry/`（Web 根目录之外），`docProps/core.xml` 与 `docProps/app.xml` 仅含固定元数据，无隐藏原始名称缓存、无公式注入 | 写入文件前已脱敏，临时文件与最终文件均不存无权明文 |
| 4. 状态查询与下载 | `Operator::getExportTaskStatus()` / `downloadExportFile()` -> `prepareDownloadForOwner()` | 校验当前登录 Session 有效 + `Operator/perList` 权限 + 双重核对 `owner_admin_id === $adminId`（跨账号统一返回 HTTP 404）+ `realpath` 目录逃逸校验 | 仅任务原提交人可下载，无权用户无法获取临时/最终文件 |

### 5.2 实际队列导出 XLSX 回读验证结果

- **隔离端到端队列测试（`QE01–QE06`）**：在无 Session 环境下以运营账号刘彪（ID=317）走完 `createTask -> claimSpecificTask -> executeClaimedTask(多批) -> getTaskStatusForOwner -> prepareDownloadForOwner`，跨账号（311）查询与下载均返回 404；真实解压回读生成 `.xlsx` 的 `xl/worksheets/sheet1.xml` 及全部 ZIP XML 条目：
  - 本人客户 `本人客户13811112222` → 保持原样；
  - 他人客户 `他人客户13987654321` → `他人客户139****4321`；
  - 公海残留旧负责人 `公海残留13766665555` → `公海残留137****5555`；
  - 原含星号客户 `含星原名123*456789` → `含星原名123*****89`；
  - 短数字客户 `短数字客户123` → `短数字客户123`；
  - 产品型号 `YG-2026-12345678钻机` / `YG-2026-88889999机型` → 未误伤；
  - 全压缩包所有 XML 扫描：无权明文名称与号码 **0 泄露**。
- **真实本地库刘彪（317）只读导出回读（`QE07`）**：导出 5 条真实记录，回读全部 XML，无权记录原始名称 **0 泄露**。
- **既有队列官方验收脚本 `runtime/verify_operator_export.php` 回归**：`T01–T06, T08, T09`（含真实 `export_operator_worker.php --once`）全部 **PASS**；`T07` 55,000 行大规模流式压测中，旧断言期望他人客户名 `=FORMULA_TEST_00001` 不脱敏，实际输出为 **`=FORMULA_TEST_000**`**，直接证实 5.5 万行压测路径已生效客户名称数字脱敏（遵循要求不修改旧断言）。

---

## 六、客户名称算法、权限、防重复处理与保存保护要点

1. **算法**：严格按 ASCII `0–9` 出现顺序累计计数，仅将第 4–7 位替换为 `*`（总位数 ≤3 不变；4 位藏第 4 位；5 位藏 4–5 位；6 位藏 4–6 位；≥7 位仅藏 4–7 位，第 8 位起保持原样）；非 ASCII 数字字符不计位且原样保留；跨文字/标点累计不重置。
2. **权限**：100% 复用 `PhonePrivacyService` 既有白名单（`admin`=1、`李营`=395）及客户/订单/发货/公海/停用账号 fail-closed 逻辑，不另建白名单，不扩大原有菜单、记录可见性及编辑权限。
3. **跨对象一致表现（可观察业务现象）**：若某笔订单的订单负责人与关联客户负责人不同（如协同人下单后成为订单负责人），则在「客户页面」按客户负责人判权（协同人看到脱敏客户名），在「订单页面/发货页面」按订单负责人判权（订单负责人看到完整订单客户名）；本次严格遵照既有电话权限保持一致，未重新设计订单权限。
4. **防重复脱敏**：不以“字符串含 `*`”作为跳过条件，而是通过“请求生命周期内按 `scope + entity_id + masked_value` 键控的有界注册表”实现嵌套幂等，既保证原始名称含 `*`（如 `客户123*456789` → `客户123*****89`）不会被误跳过，也保证跨 ID 巧合撞值不会被误跳过，同时移除了 3 处已确认的嵌套二次调用。
5. **原始名称保存保护**：数据库原值、`crm_leads.kh_name` 唯一索引、查重、搜索与分组统计全部保持不变。

---

## 七、专项测试逐项结果、未测项目及剩余业务边界

### 7.1 新增专项自动化套件（`runtime/customer_name_privacy_test.php` → `runtime/customer_name_privacy_test_result.json`）

| 测试分层 | 用例编号 | 覆盖内容 | PASS | FAIL | BLOCKED | NOT VERIFIED |
|---|---|---|---:|---:|---:|---:|
| 纯函数测试 (`pure_function`) | `PF01–PF27`, `DM01–DM09` | 0–3/4–6/≥7 位、前导 0、全 0、20 位、横杠/空格/括号/跨文字累计、原始星号、全角/Unicode、双手机号/年份边界、6 类防重复脱敏 | 36 | 0 | 0 | 0 |
| 权限集成 (`permission`) | `PM01–PM11` | admin(1)、李营(395)、本人、他人、公海残留旧负责人、客户转移前后、跨对象差异、发货按订单负责人判权（含 `header_json` 且不误伤 `receiver_name`）、停用账号、空/无效身份 | 11 | 0 | 0 | 0 |
| 服务/控制器输出集成 (`service/controller_integration`) | `SV01–SV10` | `maskInquiryExportRows`、`maskConflictResultList`、`maskOperationLogRows`、`maskShippingApplyList`、`SuccessClientApplyService`、`DataStatistics` 3 类导出（统计汇总不变 + 明细精准脱敏） | 10 | 0 | 0 | 0 |
| 队列导出端到端 (`queue_e2e`) | `QE01–QE07` | 无 Session 下任务创建→Worker 多批流式导出→状态/下载归属 404 校验→XLSX 单元格及全压缩包 XML 零泄露回读（隔离样本 + 真实刘彪 317） | 7 | 0 | 0 | 0 |
| 写入保护集成 (`write_protection`) | `WP00–WP08` | `Client::edit` GET 二次查库修复、POST 协同人提交脱敏撞名/篡改名保护与负责人正常改名、`Order::changeyewu`、`autosaveDraft`、`getLatestDraft`、`Order::add`、`Order::edit`（隔离合成样本，`finally` 全量清除） | 9 | 0 | 0 | 0 |
| 性能与零 N+1 (`performance`) | `PFM01–PFM03` | `maskClientList`(50 条 0 SQL)、`maskOrderList`(50 条 0 SQL)、`maskShippingApplyList`(30 条仅 1 次批量 IN 查询) | 3 | 0 | 0 | 0 |
| 真实登录态浏览器测试 (`browser_manual`) | `BR01` | 真实账号登录浏览器逐页交互与文件下载验收 | 0 | 0 | 0 | 1 |
| **本次专项套件合计** | **77 项** | **自动化 76/76 全部 PASS，浏览器人工验收待执行** | **76** | **0** | **0** | **1** |

### 7.2 尚未覆盖的泄露路径与明确业务边界（未私自扩改）

1. **全角数字与 Unicode 数字**：如 `张经理１３８１２３４６３９５`、`张经理١٢٣٤٥٦٧٨`，按要求仅统计 ASCII `0–9`，保持原样，存在全角绕过剩余边界。
2. **名称中包含两个手机号**：如 `13812346395 / 15112341511` → `138****6395 / 15112341511`，按累计规则仅隐藏第 4–7 位，第二个手机号保持可见（遵照要求不私自改为逐号脱敏）。
3. **手机号前含年份或编号**：如 `客户2026-13812346395` → `客户202*-***12346395`，因年份占用了第 1–4 位，手机号后 8 位保持可见。
4. **原始名称自身含星号**：如 `客户123*456789` → `客户123*****89`，按真实 ASCII 数字累计，不会跳过。
5. **发货收货人姓名（`receiver_name`）**：属于物流收货人而非客户名称，本次未做脱敏（若业务录入时把手机号误写入 `receiver_name`，属独立后续议题）。
6. **既有未处理边界（单列）**：此前讨论的**“职位文字内第二个带分隔符号码”**边界，按要求本次未顺带修改，原样保留为未处理事项。
7. **自由文本备注/跟进记录**：如 `remark`、`last_up_records`、`reply_msg` 等自由文本字段不属于客户名称字段，按要求不误伤处理；若人工把手机号写入自由备注，仍属非结构化文本边界。

---

## 八、数据库原始数据完整性、唯一索引及电话脱敏回归结果

### 8.1 数据库前后逐行无截断流式 SHA-256 校验（`runtime/customer_name_privacy_db_before.json` vs `runtime/customer_name_privacy_db_after.json`）

全部 9 张客户名称相关表与 5 张电话号码相关表按稳定主键逐行流式计算 SHA-256，**测试前后 100% 逐字节一致**，`crm_leads` 的 `UNIQUE KEY kh_name (kh_name)` 完整无损：

| 分组 | 表名 | 行数 | 含 `*` 行数 | 测试前 / 测试后 SHA-256（完全一致） |
|---|---|---:|---:|---|
| 名称表 | `crm_leads` | 112 | 0 | `e864ef29e8ce5626d9e90a92a593acd557dd3b4c9fb76250e6d9695428fac614` |
| 名称表 | `crm_client_order` | 199 | 0 | `d312958c3d2ff925eb7b82609e3d7233969745e43c256111b64a98ec28c0f830` |
| 名称表 | `crm_shipping_apply` | 11 | 0 | `0982b10af85a74077013b0d738855de6ae90abdf10a87cfc55cdae84a0ac808f` |
| 名称表 | `crm_shipping_apply_round_snapshot` | 4 | 0 | `6e9e4a54527d45600683b7a2ef2208bfda4f3d5b7a5bcdf40afb98034312fd58` |
| 名称表 | `crm_liberum_in_log` | 22 | 0 | `d209258bca300c50556f9c0cb86d0b4a288ade653a02824f01e2cb5875775c20` |
| 名称表 | `crm_liberum_pick_log` | 13 | 0 | `2cfbb3d5fa96421830d5402d2bdb9016c51e514d89a246c59b0c40e588f5bd1e` |
| 名称表 | `crm_success_client_apply` | 4 | 0 | `18638e4d238418d690051451d25c602a197193d2e1fb808d2bbc41522374806d` |
| 名称表 | `crm_operation_log` | 324 | 0 | `7f370fd14c063d3dc30ad9a66bc02993de6eb59fd126f1911861bd7c879cd39e` |
| 名称表 | `crm_client_history_order` | 16 | 0 | `399bdf0f02b86596344f9f983f441e9648f648d56169f099d6be66650abc6e35` |
| 电话表 | `crm_contacts` | 229 | 0 | `005f90a6f0895ca55ba94c0e779862cfa34b0b4aeea636b23792168a6d4d465d` |
| 电话表 | `crm_client_order` | 199 | 0 | `91f22269170f41816444261e7301ebd2472758e6cb49d35b8ca7a5b06bbcc01f` |
| 电话表 | `crm_client_history_order` | 16 | 0 | `0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` |
| 电话表 | `crm_shipping_apply` | 11 | 0 | `7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` |
| 电话表 | `crm_shipping_apply_round_snapshot` | 4 | 0 | `61cbf3d7b8935e81e7dfb22bd0383375f4407285a9f346b28257914d6052537b` |

### 8.2 既有电话脱敏与队列导出回归结果（原脚本与原结果 100% 保留，新结果另存）

| 既有测试套件 | 新另存结果文件 | 结果 | 说明 |
|---|---|---|---|
| `phone_privacy_mask_format_test.php`（含魏红岩/何文可 13 项） | `runtime/customer_name_privacy_reg_mask63_result.json` | **76/76 PASS**（0 FAIL） | 11 位号码格式、调用链及魏红岩/何文可全部通过 |
| `phone_privacy_phase2_v2_test.php` | `runtime/customer_name_privacy_reg_v2_14_result.json` | **14/14 PASS**（0 FAIL） | 冲突结果隔离、owner TTL、并发与越权防护全部通过 |
| `phone_privacy_phase2_test.php` | `runtime/customer_name_privacy_reg_phase2_62_result.json` | **59/62 PASS**（3 个历史已知旧断言 FAIL） | 3 项 FAIL（`D01-contacts-count` / `D03-orders-count` / `C01-conflict-owner`）与改前基线 `phone_privacy_mask_format_reg_62_result.json` 完全一致，未改旧断言 |
| `phone_privacy_phase2_audit_test.php` | `runtime/customer_name_privacy_reg_audit41_result.json` | **40/41 PASS**（1 个历史已知旧断言 FAIL） | 1 项 FAIL（`A36`）与改前基线 `phone_privacy_mask_format_reg_41_result.json` 完全一致，未改旧断言 |
| `verify_operator_export.php`（队列导出既有验收） | 终端实测 | **8/9 PASS**（1 项旧断言 FAIL） | `T01–T06, T08, T09` 全部 PASS；`T07` 55K 压测因旧断言期望 `=FORMULA_TEST_00001` 未脱敏而实际输出 `=FORMULA_TEST_000**`，验证了队列导出名称脱敏生效 |

---

## 九、下一步真实员工登录态人工验收建议

当前代码已满足恢复本地真实账号浏览器验收条件，建议按以下清单核验（勿将待测项预先标为 PASS）：

1. **白名单账号（`admin` / `李营`）**：检查客户列表、公海、订单列表、发货管理、数据统计导出与「我的询盘」队列下载，确认在原有数据访问范围内客户名称与电话均完整显示，原有菜单权限未扩大。
2. **普通业务员与协同人账号（如郭海波 / 乔亚峰）**：
   - 查看本人客户与本人订单：客户名称完整显示；编辑本人客户名称可正常保存。
   - 查看协同客户/他人客户/公海客户：客户名称第 4–7 位数字隐藏为 `*`；打开协同客户编辑页，`kh_name` 只读灰显，保存其他字段后用 `admin` 复查原名称未被星号覆盖。
   - 协同人新建订单并输入客户电话：校验弹窗与表单显示脱敏名称，保存草稿/提交订单后用 `admin` 检查订单表 `cname` 为完整原始名称。
3. **运营账号（如 `刘彪`）**：
   - 进入「运营管理 → 我的询盘」点击「导出全部数据」触发队列任务，等待任务完成并下载 XLSX，打开检查本人/他人/公海客户名称均按权限脱敏，且用另一账号无法下载该 `task_id`。
   - 检查「运营管理 → 数据统计 / 首页」列表与业绩/询盘导出文件，汇总金额与旧版一致、原始明细按权限脱敏。
4. **跨角色（主管 / 财务 / 产经 / 检委 / 售后）**：核验发货管理列表、发货详情、成交客户审核列表与详情、检查客户/检查订单页面，确认无完整电话权限时客户名称同步脱敏。

---

## 十、最终 Git 状态与 PHP 7.4 语法检查证据

### 10.1 `git status --short`（业务修改文件）

```text
 M application/admin/controller/Client.php
 M application/admin/controller/Clues.php
 M application/admin/controller/DataStatistics.php
 M application/admin/controller/Index.php
 M application/admin/controller/Liberum.php
 M application/admin/controller/Operator.php
 M application/admin/controller/Order.php
 M application/admin/service/OrderService.php
 M application/admin/service/PhonePrivacyService.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/service/SuccessClientApplyService.php
 M application/admin/view/client/edit.html
?? 内贸CRM_客户名称数字脱敏_最新代码复核与实施报告.md
```

### 10.2 `git diff --stat` 与 `git diff --check`

```text
 application/admin/controller/Client.php            |  51 ++-
 application/admin/controller/Clues.php             |   9 +
 application/admin/controller/DataStatistics.php    |  28 +-
 application/admin/controller/Index.php             |   3 +-
 application/admin/controller/Liberum.php           |   1 +
 application/admin/controller/Operator.php          |  36 ++-
 application/admin/controller/Order.php             |  93 ++++--
 application/admin/service/OrderService.php         |   4 +-
 application/admin/service/PhonePrivacyService.php  | 353 ++++++++++++++++++++-
 application/admin/service/ShippingApplyService.php |  24 +-
 .../admin/service/SuccessClientApplyService.php    |  11 +-
 application/admin/view/client/edit.html            |   9 +
 12 files changed, 558 insertions(+), 64 deletions(-)
```

- `git diff --check`：退出码 `0`（无空白字符/冲突标记异常）。

### 10.3 PHP 7.4.3 语法检查（`php -l`）

已对全部 11 个修改的 PHP 业务文件逐一执行 `php -l`，结果均为 `No syntax errors detected`。
