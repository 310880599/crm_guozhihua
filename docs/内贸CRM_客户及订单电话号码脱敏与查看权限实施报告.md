# 内贸CRM客户及订单电话号码脱敏与查看权限实施报告

- 报告阶段：第二阶段（本地正式实施及回归测试）
- 报告日期：2026-12-17
- 工作区：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`
- 实施性质：仅本地代码修改与隔离测试，未提交 Git、未推送、未部署正式环境
- 本报告不记录真实客户完整电话号码、密码或 Session 凭证

---

## 1. 项目背景及正式实施目标

河南豫工机械内贸版 CRM 需要在不改数据库结构、不改真实电话号码、不改原有数据访问范围的前提下，对无完整号码查看权限的员工隐藏客户/订单结构化电话号码，并禁止其改写受保护号码。

第二阶段目标：

1. 数据库继续保存真实号码。
2. 仅 admin（员工 ID=1）、李营（员工 ID=395）以及本人负责数据的员工，可在原有数据访问范围内查看完整号码。
3. 其他人员查看相关号码时统一后端脱敏。
4. 无号码修改权限人员不能修改或破坏真实号码，其他业务字段仍可保存。
5. 原有查重、模糊搜索、冲突检测、Redis Lua 入队算法保持不变。

## 2. 用户确认的19项业务规则

以下规则已按确认内容落实到后端判断与输出层，未再次询问。

| 序号 | 规则 | 落实情况 |
|---|---|---|
| 1 | admin ID=1 可在原有数据范围内看完整号码 | 已落实，白名单仅按员工 ID |
| 2 | 李营 ID=395 可在原有数据范围内看完整号码 | 已落实 |
| 3 | 本人负责人可看本人负责数据完整号码 | 已落实，依据 `pr_user_id` |
| 4 | 协同人查看他人客户/订单时脱敏 | 已落实 |
| 5 | 团队主管查看下属数据时脱敏 | 已落实，不按角色授予完整号码 |
| 6 | 财务、产品总监、售后查看他人数据时脱敏 | 已落实 |
| 7 | 其他跨团队特殊权限人员查看非本人数据时脱敏 | 已落实 |
| 8 | 客户与订单分别按各自负责人判断 | 已落实 |
| 9 | 未领取公海客户除 admin/李营外默认脱敏 | 已落实，`status=2` 忽略残留负责人 |
| 10 | 客户转移后原负责人立即失去完整号码权限 | 权限按当前 `pr_user_id` 实时判断 |
| 11 | 历史订单按订单负责人判断 | 已落实，不按 `create_user_id` |
| 12 | Excel、打印、接口同步脱敏 | 后端列表/导出已接入；前端打印复用已脱敏列表接口，实际打印未用登录账号验证 |
| 13 | 新增/编辑查重失败提示中的他人号码脱敏 | 已落实 |
| 14 | 通知、操作日志中的结构化号码脱敏 | 已落实到输出层 |
| 15 | 不改库结构、不改历史真实号码 | 已遵守 |
| 16 | 无完整号码权限禁止改号，其他字段可保存 | 已落实保存保护 |
| 17 | 发货客户电话与收货电话按关联订单负责人判断 | 已落实 |
| 18 | 保持原有搜索、查重、冲突、Redis 规则 | 已遵守，未改 Worker 匹配算法 |
| 19 | 跟进正文、普通备注、合同附件本次不处理 | 已遵守；系统拼接号码字段已处理 |

## 3. 实际工作区及Git基准

| 项目 | 实际值 |
|---|---|
| 工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 项目身份 | 内贸版 CRM（ThinkPHP 5.1，本地库 `crmneimao`） |
| Git 分支 | `master` |
| HEAD | `66ea3181b6d6f0eb210b35a2002524e4c59e3c71` |
| 与第一阶段 HEAD 是否一致 | 一致 |
| 实施前 Git 状态 | 仅第一阶段分析报告为未跟踪文件 |
| 实施后 Git 状态 | 业务文件未提交；第一阶段报告保持未跟踪且未改 |

数据库连接：`127.0.0.1` / `crmneimao`。  
Redis 连接：`127.0.0.1:26739`。冲突队列使用默认 DB，缓存/Session 使用 select 1。  
未连接正式生产库或正式 Redis。

账号核实（只读）：

- admin：`admin_id=1`，`is_open=1`
- 李营：`admin_id=395`，`is_open=1`

客户负责人字段：`crm_leads.pr_user_id`。  
订单负责人字段：`crm_client_order.pr_user_id`。  
历史订单负责人字段：`crm_client_history_order.pr_user_id`。  
与第一阶段报告一致。

## 4. 第一阶段分析报告读取情况

已完整读取：

`内贸CRM_客户及订单电话号码脱敏与查看权限专项分析报告.md`

覆盖第 1 至 27 章及附录 A/B，包括字段清单、页面清单、接口清单、冲突链路、保存风险、导出、缓存与预计文件清单。  
该报告实施前后 SHA256 均为：

`C5C89DDDA6B6B2ED7C009AB43A0BC3B8FF3066213875295B36084C4AFCB0A2B1`

文件大小 99153 字节，未被本阶段修改。

## 5. 实际采用的脱敏技术架构

采用“内部真号 + 输出副本脱敏 + 保存入口保护”：

1. 查询、查重、冲突、Redis、保存内部继续使用真实号码。
2. 仅对返回浏览器/Excel 的副本按当前登录身份和当前归属脱敏。
3. 无完整号码权限时，保存接口忽略前端提交的电话号码，回写数据库原值。
4. 脱敏格式：`138****5689`。
5. 不把脱敏号码写入数据库。

调用方向遵守本项目分层：Controller 调用 Service；权限与脱敏集中在 `PhonePrivacyService`。

## 6. 公共脱敏服务设计及主要方法

新增文件：`application/admin/service/PhonePrivacyService.php`

主要方法：

| 方法 | 作用 |
|---|---|
| `currentIdentity()` | 以 Session `aid`/`username` 对照 `admin` 表校验有效身份 |
| `hasFullPhonePrivilege()` | 仅 `[1, 395]` |
| `canViewFullClientPhone()` | 客户完整号码权限；公海 `status=2` 默认拒绝 |
| `canViewFullOrderPhone()` | 订单完整号码权限 |
| `canViewFullHistoryOrderPhone()` | 历史订单按 `pr_user_id` |
| `canViewFullShippingPhone()` | 发货按关联订单负责人 |
| `canEdit*Phone()` | 当前与对应查看权限一致；原有业务编辑权限仍由原逻辑校验 |
| `maskPhone()` / `maskPhoneListValue()` / `maskPhoneWithPosition()` | 单号、多号、职位拼接、数组联系方式 |
| `maskClientRow()` / `maskClientList()` | 客户输出 |
| `maskOrderRow()` / `maskOrderList()` | 订单输出 |
| `maskHistoryOrderRow()` / `maskHistoryOrderList()` | 历史订单输出 |
| `maskConflictResultList()` | 冲突结果出口 |
| `maskInquiryExportRows()` | 询盘导出，兼容关联数组与数字下标行 |
| `maskNotificationRows()` | 通知 |
| `maskShippingHeader()` | 发货号码字段 |
| `maskOperationLogRows()` | 导入/操作日志 |
| `maskFollowClientPayload()` / `maskDetailViewData()` | 跟进弹窗与详情回填 |
| `bindConflictTaskOwner()` / `assertConflictTaskOwner()` | 冲突任务归属 |
| `protectSubmittedPhone()` | 保存保护辅助 |

身份缓存仅在当前请求内按 `session_id|aid|username` 复用，不跨账号共享。  
测试脚本可调用 `useIdentityForTest()`，业务请求不使用该方法。

## 7. 超级管理员及李营权限判断

完整号码跨负责人权限只认员工 ID：

```php
const FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395];
```

不使用 `group_id==1`、角色名、用户名字符串、检查客户/订单特殊名单、合同附件名单授予完整号码权限。  
前端传入的 `admin_id`、`can_view_phone` 等参数一律不信任。  
账号不存在、已停用、Session 用户名与库中不一致时，不授予完整号码权限。

单元测试：U01–U04 PASS。真实登录页面验证因本地测试账号密码未知，标记为 BLOCKED。

## 8. 客户、订单、历史订单及发货归属判断

- 客户：`crm_leads.pr_user_id`。创建人、前负责人、协同人、团队均不作为本人依据。
- 公海：`status=2` 时，除 1/395 外一律脱敏，即使残留旧负责人。
- 订单：`crm_client_order.pr_user_id`。
- 历史订单：`crm_client_history_order.pr_user_id`。
- 发货：关联订单的真实 `pr_user_id`。
- 客户详情中的客户电话按客户负责人；嵌套订单电话按各订单负责人。
- 负责人为空、为 0、无法确认时，除 1/395 外默认脱敏。

本地只读统计：客户负责人与对应订单负责人不一致的记录 9 条。因此客户电话与订单电话必须分开判断。

## 9. 标准号码和异常号码脱敏规则

| 数据情况 | 处理 |
|---|---|
| 标准 11 位 | 前 3 + `****` + 后 4 |
| NULL | 保持 NULL |
| 空字符串 | 保持空字符串 |
| 多号码 | 分别脱敏 |
| 号码+职位 | 只脱敏号码，保留分隔符和职位 |
| 已脱敏 | 不重复破坏 |
| `+86`、空格、横杠 | 识别后对号码主体脱敏 |
| 无法可靠识别 | 无权限时显示安全掩码 `***********` |
| 数组联系方式（运营询盘 `contact`） | 保持数组，逐项脱敏，避免被转成 `"Array"` |

不对数据库历史号码做格式清洗。

## 10. 客户编辑及联系人数据保护

文件：`application/admin/controller/Client.php` 的 `edit()`。

无电话修改权限时：

1. 跳过主/辅电话 11 位校验和提交查重。
2. 使用数据库快照中的原号码做后续内部逻辑。
3. 事务内锁定客户行后再次判断权限。
4. 不删除、不重插 `crm_contacts`。
5. 调用 `updateClientContactTitlesPreservingPhones()`，只按现有联系人记录 ID 更新职位身份。
6. 保留原联系人 ID、真实号码、主辅关系、`vdigits`。

有电话修改权限时，仍走原有删除重插联系人逻辑。  
职位等非号码字段继续可改。前端不再接收真实号码，也不再把真实号码放入隐藏域。

## 11. 订单编辑及草稿自动保存保护

文件：`application/admin/controller/Order.php`

- `edit()` POST：无权限时用数据库原 `contact`，忽略前端号码；事务内再次锁定订单并回写原 `contact`/`cphone`。
- `autosaveDraft()`：无权限、提交脱敏值或空值覆盖时，保持原草稿号码；拒绝把带星号字符串写入 `contact`。
- 新建本人草稿仍允许按原机制暂存未完整号码。
- `getLatestDraft()`：无查看权限时回填脱敏号码。
- 编辑页无权限时联系方式只读，并跳过会因脱敏号码触发的 `changeyewu` 重查。

## 12. 历史订单保存保护

文件：`application/admin/controller/HistoryOrder.php`

- 编辑：无权限时保持原 `client_phone` 和 `client_id`。
- 新增：从正式订单进入时，URL 只传 `order_id`，不再传 `client_phone`。后端按订单 ID 取真实号码；若页面回填的是脱敏号，保存时由后端还原真号写入。
- 详情/编辑 GET：按历史订单 `pr_user_id` 脱敏输出。

## 13. 发货客户电话及收货电话保护

文件：

- `application/admin/controller/Ship.php`
- `application/admin/service/ShippingApplyService.php`

保护字段：`customer_phone`、`receiver_phone`、`default_receiver_phone`、订单 `contact`。  
`resolveProtectedReceiverPhone()`：

- 已有申请：无权限、提交脱敏值或空值时保持原收货电话。
- 新建申请：无权限时强制使用关联订单真实电话作为默认收货电话，禁止把页面星号写入库。

业务边界：非订单负责人新建发货时，不能再另行录入一个不同于订单电话的新收货号码。这是“禁止改受保护号码”与“允许改收货电话”之间的边界冲突。本阶段选择不放开改号权限，也不伪造号码。该场景需业务确认，但不阻塞其他发货资料保存；是否阻塞上线见第 39 章。

发货快照原始 JSON 仍保存真实号码；输出给浏览器时由 `Ship::maskShippingOutput()` 按订单负责人脱敏。

## 14. 客户及订单全部输出接口覆盖清单

结论口径：已接入脱敏 / 通过公共接入点覆盖 / 实际不含客户电话 / 非正式入口 / 未验证 / 待修复。  
“已接入”指源码出口已调用脱敏服务；登录后 HTTP 响应验证见第 32 章，多数为 BLOCKED。

| 序号 | 接口 | 结论 |
|---|---|---|
| 1 | `Client/clientSearchAll` | 已接入脱敏 |
| 2 | `Client/personClientSearch` | 已接入脱敏 |
| 3 | `Client/jointPersonClientSearch` | 已接入脱敏 |
| 4 | `Client/checkClientSearch` | 已接入脱敏 |
| 5 | `Client/chengjiaoClientSearch` | 已接入脱敏 |
| 6 | `Client/clientSearch` | 已接入脱敏 |
| 7 | `Client/details` | 已接入脱敏 |
| 8 | `Client/edit` GET | 已接入脱敏 |
| 9 | `Client/getClientDetailAndComments` | 已接入脱敏 |
| 10 | `Client/getClientCommentsPage` | 实际不含结构化客户电话；跟进正文属范围例外 |
| 11 | `Client/historyApprovedOrders` | 实际不返回订单电话 |
| 12 | `Client/getSuccessClientOrders` | 已接入脱敏 |
| 13 | `Client/quickFollowList` | 已接入脱敏 |
| 14 | `Client/checkOrderSearch` | 已接入脱敏；Service 内亦脱敏 |
| 15 | `Client/conflict` + `getConflictResult` | 已接入脱敏，并增加任务归属校验 |
| 16 | `Client/exportCheckClientExcel` | 已接入脱敏 |
| 17 | `buildAlterTransferClientList` / 转移确认 | 已接入脱敏 |
| 18 | `Client/toMoveGh` GET | 已接入脱敏 |
| 19 | `Client/importLog` | 已接入脱敏 |
| 20 | `ClientFollow/followSearch` | 通过 `ClientFollowService` 公共接入点覆盖 |
| 21 | `FollowTeam/followSearch` | 通过同一 Service 覆盖 |
| 22 | 检查订单受限跟进 | 已接入脱敏 |
| 23 | `Liberum/index` POST | 已接入脱敏 |
| 24 | `Liberum/getClientDetails` | 已接入脱敏 |
| 25 | `Liberum/libdialog` | 已接入脱敏 |
| 26 | `Liberum/getPickLogList` | 已接入脱敏 |
| 27 | `Liberum/getInLogList` | 已接入脱敏 |
| 28 | `Liberum/getAutoCandidateList` | 已接入脱敏 |
| 29 | `Liberum/getFirstTimeoutList` | 已接入脱敏 |
| 30 | `Liberum/firstTimeoutDetail` | 已接入脱敏 |
| 31 | `Liberum/exportPickLog` | 已接入脱敏 |
| 32 | `Liberum/exportInLog` | 已接入脱敏 |
| 33 | `Order/clientSearch` | 已接入脱敏 |
| 34 | `Order/personClientSearch` | 已接入脱敏 |
| 35 | `Order/personClientSearchOld` | 已接入脱敏 |
| 36 | `Order/collaboratorClientSearch` | 已接入脱敏 |
| 37 | `Order/pendingClientSearch` | 已接入脱敏 |
| 38 | `Order/failedClientSearch` | 已接入脱敏 |
| 39 | `Order/draftClientSearch` | 已接入脱敏 |
| 40 | `Order/exportindex` POST | 复用 `clientSearch`，通过公共接入点覆盖 |
| 41 | `Order/details` | 已接入脱敏 |
| 42 | `Order/edit` GET | 已接入脱敏 |
| 43 | `Order/getLatestDraft` | 已接入脱敏 |
| 44 | `Order/changeyewu` | 实际不回传电话 |
| 45 | `Order/checkReturnOrderRule` | 无权限时移除 `phones`/`matched_contact` |
| 46 | `Order/checkHistoryOrderMissing` | 实际不回传电话；脱敏提交时按 `order_id` 还原真号做内部判断 |
| 47 | `Operator/perSearch` | 已接入脱敏，含数组 `contact` |
| 48 | `Operator/exportAll` | 复用 `perSearch`，通过公共接入点覆盖 |
| 49 | `Operator/personOrderSearch` | 已接入脱敏 |
| 50 | `HistoryOrder/index` POST | 已接入脱敏 |
| 51 | `HistoryOrder/detail` | 已接入脱敏 |
| 52 | `HistoryOrder/edit` GET | 已接入脱敏 |
| 53 | `HistoryOrder/add` GET | 已接入脱敏，URL 不再传完整号码 |
| 54 | `Index/main` 通知 | 已接入脱敏 |
| 55 | `Index/getNotifications` | 已接入脱敏 |
| 56 | `Ship/createShip` `get_order_detail` | 已接入脱敏 |
| 57 | `Ship/createShip` 草稿回填 | 已接入脱敏 |
| 58 | `Ship/editRejectedShip` | 已接入脱敏 |
| 59 | `Ship/applyDetail` | 已接入脱敏 |
| 60 | `Ship/search_orders` 及发货列表 | 实际不含电话字段 |
| 61 | `DataStatistics/exportInquirySummary` | 已接入脱敏 |
| 62 | `DataStatistics/exportOperationInquirySummary` | 已接入脱敏 |
| 63 | `Operator/exportInquirySummary` | 已接入脱敏 |
| 64 | `Operator/exportOperationInquirySummary` | 已接入脱敏 |
| 65 | `Clues/index` POST、`perClulist` POST、编辑 GET/POST | 防御性接入；当前库 `crm_leads` 无 `phone` 列，`status=0` 记录数为 0 |
| 66 | 询盘汇总页面 JSON | 页面本身不返回原始电话明细 |
| 67 | 业绩/产品类统计导出 | 原始明细不含客户电话列 |
| 68 | `Auth/adminList` 员工电话 | 不属于本次客户/订单范围 |
| 69 | 备份 Controller/HTML/Worker | 非正式入口，仅记录残留风险 |
| 70 | 登录后真实 HTTP 响应抽查 | 未验证 |

实际已接入或公共覆盖的结构化电话输出接口：64 个。  
确认不含结构化客户电话或属范围例外：6 个。  
登录后 HTTP 未验证：见第 32、39 章。

## 15. 公海相关输出处理

已处理：公海列表、详情、旧弹窗、领取记录、流入记录、自动候选、首次超时列表/详情、领取/流入导出。  
未领取客户除 1/395 外脱敏。领取后新负责人可看完整号码。历史领取人、原负责人不因历史关系获得完整号码。  
公海领取、分配、回收、并发锁和日志写入逻辑未改。

## 16. 冲突查询完整调用链路及修改内容

原链路保持：

首页/运营首页 → `Client::conflict()` → Redis Lua 入队 → `conflict_worker.php` → Redis 保存原始结果 → `Client::getConflictResult()` → 浏览器。

本阶段修改：

1. 入队成功后写入任务归属元数据。
2. `getConflictResult()` 先校验任务归属，再读取状态和结果。
3. 对返回副本处理 `main_phone`、`assist_phone`、`repeat_info`，并去掉 `vdigits`/`contact_value`。
4. 结果缺少负责人时，按客户 ID 批量读取当前归属。
5. 脱敏结果不写回 Redis。

未修改：`conflict_worker.php` 内部匹配、LIKE 规则、队列名、Lua 脚本、结果条数、排序。

## 17. 冲突任务归属校验及Redis元数据说明

| 项 | 说明 |
|---|---|
| 新增键 | `waimao_conflict_owner:{taskId}` |
| 值 | 服务端当前有效员工 ID |
| TTL | 360 秒 |
| 写入时机 | Lua 入队成功并确认返回正整数之后 |
| 原状态/结果 TTL | 300 秒 |
| 读取校验 | 仅任务发起人可读取状态和结果 |
| admin/李营 | 完整号码特权不自动赋予读取他人任务的权限 |
| 旧任务无归属元数据 | 安全拒绝，提示重新查询 |
| 清理 | 测试键已删除；业务键依赖 TTL 自然过期 |
| 未使用 | `KEYS` 扫描、清空 Redis |

Worker 不读取该新键，因此本次不必因元数据方案重启 Worker。若生产 Worker 进程本身异常，仍按原运维方式处理。

## 18. 客户查重失败提示保护

- `Client::checkDuplicateNew()`：内部仍用真号查重；回显号码按已存在客户当前负责人决定是否脱敏。
- `Client::edit()` 额外重复电话提示：同样按对方客户归属脱敏。
- 错误提示不回显受保护真实号码。

## 19. 返单规则及隐藏接口脱敏

`Order::checkReturnOrderRule()`：

- 内部继续用真号判断 `must_return`。
- 编辑页若提交脱敏号，按 `order_id` 还原数据库真号后再判断。
- 前端 `order/add.html`、`order/edit.html` 只使用 `must_return`，未使用 `phones`、`matched_contact`。
- 因此对无该客户完整号码权限的人员，最终响应层移除这两个字段。有权限人员仍返回原字段。

`Order::changeyewu()`：成功时不回传电话。  
`Order::checkHistoryOrderMissing()`：不回传电话；脱敏提交时按订单 ID 还原真号做内部判断。  
按一个已知号码反查客户时，不会把该客户全部主辅电话返回给无权限人员。

## 20. 前端编辑页面适配

已改页面：

- `client/edit.html`：无权限时号码只读，跳过 11 位校验，显示简洁提示。
- `order/edit.html`：无权限时 `contact` 只读，跳过 changeyewu，历史订单入口只传 `order_id`。
- `order/add.html`：历史订单入口不再把 `client_phone` 放入 URL。
- `history_order/add.html`、`history_order/edit.html`：无权限只读，跳过 11 位校验。
- `ship/create_ship.html`：无权限时收货电话只读。

未新增“查看完整号码”按钮，未把真号放入 hidden、data、title、LocalStorage。  
列表页因后端已脱敏，未改表格模板。

## 21. Excel导出及打印覆盖清单

| 导出 | 处理 |
|---|---|
| `Client::exportCheckClientExcel` | 写出前 `maskClientList`，电话列按文本写入 |
| `Operator::exportAll` | 复用已脱敏 `perSearch` |
| `Liberum::exportPickLog` / `exportInLog` | 写出前脱敏 |
| 四个询盘统计导出 | 见第 22 章 |
| 订单/客户 Layui 前端导出与打印 | 复用已脱敏列表接口；实际登录后导出文件回读 NOT VERIFIED |

专项脚本生成并回读了脱敏 xlsx，星号按文本保留。业务角色实际下载文件未验证。

## 22. 四个补充统计导出接口处理结果

均已在写出 Excel 前调用 `PhonePrivacyService::maskInquiryExportRows()`：

1. `DataStatistics::exportInquirySummary`
2. `DataStatistics::exportOperationInquirySummary`
3. `Operator::exportInquirySummary`
4. `Operator::exportOperationInquirySummary`

兼容关联数组 `contact_text` 与数字下标行（第 0 列为客户 ID，第 2 列为电话）。  
无法确认归属时，除 1/395 外默认脱敏。不按运营人员或导出人身份授予完整号码。

源码接入完成。登录后实际导出回读 NOT VERIFIED。

## 23. 通知、操作日志和发货快照处理

- 通知：`Index::main`、`Index::getNotifications` 输出前按关联订单当前负责人脱敏 `contact`，并对 `message` 中明确 11 位号码做结构化替换。不改历史通知库记录。
- 导入失败日志：`Client::importLog` 对 `main_phone` 和 description 中明确号码脱敏。无法确认归属时，非 1/395 采用安全掩码。
- 发货快照：库内原文保留；详情/草稿/驳回编辑输出时脱敏。
- 跟进正文、客户备注、订单备注、合同附件：本次不处理。

## 24. 缓存及账号切换安全

- `Common::initialize()` 增加 `Cache-Control: private, no-store`。
- 脱敏在每次输出时按当前身份和当前归属计算。
- Redis 冲突原始结果仍保存真号，仅出口脱敏。
- 未清 Redis，未改无关缓存配置。
- 已合法到达浏览器或已下载到本地的完整号码，无法通过本次代码远程撤回。

## 25. 历史越权风险复核结果

复核结论：

| 接口 | 上游登录 | 方法内记录级归属 | 本阶段处理 |
|---|---|---|---|
| `Order::details()` | `Common::initialize()` 要求登录 | 按 ID 取订单，方法内未见与列表同级的归属校验 | 已对号码脱敏；未擅自新增全局访问限制 |
| `Order::edit()` GET | 同上 | 按 ID 加载，方法内未见详情级归属校验 | 已对号码脱敏；保存仍走原有客户归属校验 |
| `HistoryOrder::detail()` | 同上 | 方法内未见权限校验 | 已对号码脱敏 |

这些属于第一阶段已记录的既有按 ID 访问风险。本次不把电话号码权限当成详情访问权限，也不重新定义原有订单访问范围。  
因号码已在输出层脱敏，该既有风险不单独构成本次“完整号码泄露”上线阻塞；但仍建议后续单独立项补齐记录级访问校验。

## 26. 实际新增和修改文件清单

新增业务文件 1 个：

- `application/admin/service/PhonePrivacyService.php`

修改业务文件 19 个：

- `application/admin/controller/Client.php`
- `application/admin/controller/Clues.php`
- `application/admin/controller/Common.php`
- `application/admin/controller/DataStatistics.php`
- `application/admin/controller/HistoryOrder.php`
- `application/admin/controller/Index.php`
- `application/admin/controller/Liberum.php`
- `application/admin/controller/Operator.php`
- `application/admin/controller/Order.php`
- `application/admin/controller/Ship.php`
- `application/admin/service/CheckOrderService.php`
- `application/admin/service/ClientFollowService.php`
- `application/admin/service/ShippingApplyService.php`
- `application/admin/view/client/edit.html`
- `application/admin/view/history_order/add.html`
- `application/admin/view/history_order/edit.html`
- `application/admin/view/order/add.html`
- `application/admin/view/order/edit.html`
- `application/admin/view/ship/create_ship.html`

新增本地测试文件：

- `runtime/phone_privacy_phase2_test.php`
- `runtime/phone_privacy_phase2_test_result.json`
- `runtime/phone_privacy_baseline.php`
- `runtime/phone_privacy_clues_check.php`

未修改：`conflict_worker.php`、数据库结构、第一阶段分析报告、角色菜单权限、合同附件权限。

## 27. 每个文件具体修改内容及方法名称

| 文件 | 类型 | 方法/位置 | 修改前 | 修改后 | 必要性 | 测试 | 风险 |
|---|---|---|---|---|---|---|---|
| `PhonePrivacyService.php` | 新增 | 见第 6 章 | 无统一服务 | 统一权限与脱敏 | 必须 | 单元测试 PASS | 测试注入方法不得用于生产请求 |
| `Client.php` | 修改 | 各列表、详情、编辑、查重、冲突、导出、日志、转移、移入公海 | 返回真号，编辑会删重插联系人 | 出口脱敏；无权限跳过号码写库 | 必须 | 源码核对；登录后 HTTP 未验证 | 编辑保护依赖事务锁 |
| `Order.php` | 修改 | 列表、详情、编辑、草稿、返单、历史缺失检查 | 真号回填；草稿可被覆盖 | 脱敏回填；保存/自动保存保护 | 必须 | 源码核对；自动保存实测未验证 | 历史按 ID 访问风险仍在 |
| `HistoryOrder.php` | 修改 | 列表、新增、编辑、详情 | URL 可带真号 | 按负责人脱敏；保存保护 | 必须 | 源码核对 | 详情原无记录级校验 |
| `Liberum.php` | 修改 | 列表、日志、超时、导出、弹窗、详情 | 返回真号 | 出口脱敏 | 必须 | 源码核对 | 公海残留负责人已按 status=2 处理 |
| `Ship.php` | 修改 | 选单详情、草稿、驳回编辑、申请详情 | 返回真号 | 按订单负责人脱敏 | 必须 | 源码核对 | 嵌套结构依赖 `order_id` |
| `ShippingApplyService.php` | 修改 | 草稿/提交/驳回保存 | 可写入前端号码 | 无权限回写原号或订单真号 | 必须 | 源码核对 | 非负责人不能另填不同收货号 |
| `CheckOrderService.php` | 修改 | `search`、受限跟进 | 返回真号 | 出口脱敏 | 必须 | 源码核对 | 无 |
| `ClientFollowService.php` | 修改 | 待办列表输出 | 返回真号 | 列表脱敏 | 必须 | 源码核对 | 无 |
| `Operator.php` | 修改 | `perSearch`、成交订单、两个询盘导出 | 返回真号 | 脱敏 | 必须 | 源码核对；数组 contact 已补测 | 导出依赖 perSearch |
| `DataStatistics.php` | 修改 | 两个询盘导出 | 导出真号 | 导出前脱敏 | 必须 | 源码核对 | 实际下载未验证 |
| `Index.php` | 修改 | 首页通知、轮询通知 | 返回完整通知行 | 输出脱敏 | 必须 | 源码核对 | 自由文本例外仍在 |
| `Common.php` | 修改 | `initialize` | 无禁止缓存头 | private no-store | 必须 | 源码核对 | 已打开页面无法撤回 |
| `Clues.php` | 修改 | 列表/编辑 | 旧逻辑或潜在 phone 字段 | 防御性脱敏与保存保护 | 菜单仍启用故纳入 | 只读确认当前无 phone 列 | 若日后恢复线索电话需再验 |
| 6 个编辑/发货模板 | 修改 | 回填与校验 | 真号可编辑 | 无权限只读并跳过 11 位校验 | 必须 | 源码核对；页面实测未登录 | 最终以服务端校验为准 |

## 28. 公共服务单元测试结果

命令：

```text
F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe runtime\phone_privacy_phase2_test.php
```

结果：`{"pass":62,"fail":0,"total":62}`

覆盖：admin、李营、本人、非本人、主管/协同人/财务/产品总监/售后/跨团队口径、空身份、停用、Session 不一致、空负责人、公海残留负责人、客户与订单分开判断、标准号、空值、多号、职位拼接、异常号、已脱敏号、+86、repeat_info、输出副本不污染原数组、改名按 ID、身份隔离、询盘未知归属、数字下标询盘行、冲突字段、保存保护辅助、数组 contact。

状态：PASS。使用虚构号码 `13812345689`。

## 29. 角色权限回归测试结果

| 场景 | 状态 | 说明 |
|---|---|---|
| admin/李营完整号码判断 | PASS | 单元测试 |
| 本人客户/订单完整号码判断 | PASS | 单元测试 + 本地库抽样 |
| 非本人、主管、协同人、财务、产品总监、售后、跨团队脱敏判断 | PASS | 单元测试 |
| 公海残留负责人脱敏 | PASS | 单元 + 本地库抽样 |
| 客户与订单独立归属 | PASS | 单元测试；本地存在 9 条负责人不一致 |
| 真实账号登录后打开页面核对 | BLOCKED | 本地测试账号密码未知，未能登录 |

未把源码检查计为浏览器 PASS。

## 30. 保存安全回归测试结果

| 场景 | 状态 | 说明 |
|---|---|---|
| 无权限时保护函数保持原号 | PASS | U36/U37 |
| 回滚事务模拟不改联系人真号 | PASS | S01 |
| 客户/订单/草稿/历史订单/发货 HTTP 手工改号 | BLOCKED | 未能用真实登录会话发保存请求 |
| 自动保存等待后核对数据库 | BLOCKED | 同上 |
| 新建发货默认真号 | NOT VERIFIED | 源码已改为后端取订单真号 |

数据库完整性：联系人 225、订单 198、历史订单 16，星号数量均为 0。

## 31. 原有业务功能回归测试结果

| 功能 | 状态 | 说明 |
|---|---|---|
| 查重/搜索算法源码 | PASS | 未改匹配条件 |
| 冲突 Worker 匹配算法 | PASS | 文件未改 |
| 新增客户、写跟进、审核、公海领取等真实页面操作 | BLOCKED | 无登录密码 |
| 合同附件权限 | N/A | 本次未改 |
| 员工扩展权限配置 | N/A | 本次未改 |

## 32. 接口响应及浏览器安全测试结果

| 项 | 状态 | 证据 |
|---|---|---|
| 登录页可达 | PASS | HTTP 与浏览器均打开登录页 |
| 未登录访问客户详情被拦截 | PASS | 跳转登录 |
| 登录后 AJAX/JSON/HTML/隐藏域检查 | BLOCKED | 无测试账号密码 |
| 浏览器 F12 登录后响应检查 | BLOCKED | 同上 |
| 源码确认编辑页不再 assign 真号 | 源码静态核对完成，不计为浏览器 PASS | |

范围例外：跟进正文、普通备注、附件中可能仍有人工写入的完整号码。

## 33. Excel实际导出及回读测试结果

| 项 | 状态 |
|---|---|
| 专项脚本生成脱敏 xlsx 并回读 | PASS |
| 检查客户/公海/询盘统计等业务导出按角色下载回读 | NOT VERIFIED |
| 电话列按文本写入 | 检查客户导出源码已用 `TYPE_STRING`；业务文件未下载验证 |

## 34. 性能测试及SQL数量对比

无修改前真实页面 SQL 基线，不能编造前后对比。

已测：

- 列表行已带 `pr_user_id`/`status` 时，脱敏过程新增 SQL 数为 0。PASS
- 缺少负责人字段时，批量补齐负责人为 1 次查询量级。PASS
- 未在循环中逐条查负责人，未循环实例化 Controller。

检查订单、全部订单、导出等页面的登录后 SQL 数量对比：NOT VERIFIED。

## 35. 数据库电话号码完整性验证

实施后只读统计：

| 对象 | 数量 | 含星号 | 摘要 |
|---|---|---|---|
| `crm_contacts.contact_value/vdigits` | 225 | 0 | `1f7acd70d1d383b4b09bf020652e44fc` |
| `crm_client_order.contact/cphone` | 198 | 0 | `714b538f0bec26dcd65dce0032cba444` |
| `crm_client_history_order.client_phone` | 16 | 0 | `1dc435a48e714ac3be549151cee789af` |
| `crm_shipping_apply` 电话字段 | 11 | 0 | 仅统计星号 |
| 发货快照 `header_json` | 4 | 0 | 仅统计星号 |

数量与第一阶段本地统计一致。未对历史号码做批量更新。

## 36. 测试数据及Redis测试键清理结果

- 未创建业务测试客户/订单。
- 保存模拟使用事务并 rollback。
- 冲突归属测试键 `waimao_conflict_owner:phase2_phone_privacy_test_*` 已删除。
- 临时 xlsx 已删除。
- 未清理其他业务 Redis 数据，未执行 `FLUSHDB`/`KEYS`。
- 本地测试脚本保留在 `runtime/`，便于复核。

## 37. PHP及前端语法检查

PHP 7.4.3 对以下文件执行 `php -l`，全部无语法错误：

`PhonePrivacyService.php`、`Client.php`、`Clues.php`、`Common.php`、`DataStatistics.php`、`HistoryOrder.php`、`Index.php`、`Liberum.php`、`Operator.php`、`Order.php`、`Ship.php`、`CheckOrderService.php`、`ClientFollowService.php`、`ShippingApplyService.php` 及 3 个测试脚本。

前端模板做了源码核对。登录后的页面运行检查 BLOCKED。  
`git diff --check` 无空白错误。

## 38. P0、P1、P2风险处理结果

| 级别 | 风险 | 处理 |
|---|---|---|
| P0 | 草稿自动保存把脱敏号写入 `contact` | 已加保存保护 |
| P0 | 客户编辑删重插导致真号被星号或假号替换 | 无权限时禁止删重插 |
| P0 | 冲突结果和 `repeat_info` 回传真号 | 出口脱敏 |
| P0 | 冲突任务仅凭 task_id 可读 | 增加归属校验 |
| P1 | 查重失败提示回显他人真号 | 已脱敏 |
| P1 | 返单接口返回全部主辅号 | 无权限时移除敏感字段 |
| P1 | 四个统计导出带出电话 | 已接入脱敏 |
| P1 | 发货详情/草稿回传收货电话 | 已脱敏并保护保存 |
| P1 | 历史订单 URL 传递完整号码 | 改为只传订单 ID |
| P2 | 运营询盘 `contact` 为数组 | 已补数组脱敏，避免显示损坏 |
| P2 | 通知/导入日志结构化号码 | 已在输出层处理 |
| 残留 | 订单详情/编辑 GET、历史订单详情按 ID 访问 | 号码已脱敏；记录级访问未重定义 |

## 39. 未完成、未验证及阻塞事项

1. BLOCKED：所有需要登录的页面、AJAX、保存、自动保存、Excel 下载、浏览器 F12 验证。原因是本地测试账号密码未知。
2. NOT VERIFIED：冲突查询真实入队、Worker 消费、结果数量与排序对比。
3. NOT VERIFIED：修改前后页面 SQL 数量与耗时对比。
4. 业务边界：非订单负责人新建发货时不能另填不同收货电话。需业务确认是否接受。
5. 既有风险：`Order::details`、`Order::edit` GET、`HistoryOrder::detail` 的记录级访问控制不足。
6. 正式上线前必须用真实账号完成本地人工验收。在登录后关键回归完成前，不具备正式上线条件。

## 40. 用户已确认的残余风险

1. 保留手机号模糊搜索，仍可能通过反复查询推断部分号码。
2. 保留查重和冲突匹配，仍可能确认某个已知号码是否存在。
3. 跟进正文和普通备注可能含人工输入的完整号码。
4. 合同附件、图片、PDF、凭证可能含完整号码。
5. 已获取或已下载到本地的数据无法自动撤回。
6. 本次不做数据库电话号码加密。
7. 本次不改内部真号缓存和 Redis 查重真源。

本次覆盖的是结构化电话号码输出与保存保护，不是全系统所有潜在号码泄露的完全消除。

## 41. 本地人工验收操作指南

请使用本地测试账号，不要使用正式生产环境。

1. 用普通员工登录，打开他人客户详情、协同人客户、检查客户，确认页面和 F12 响应均为 `138****5689` 形态，且无 hidden 真号。
2. 用该员工打开本人客户，确认完整号码。
3. 用 admin、李营分别查看权限范围内的他人客户和订单，确认完整号码。
4. 主管、财务、产品总监、售后查看非本人数据，确认脱敏。
5. 无权限员工打开客户/订单编辑页，只改名称或其他字段后保存，核对数据库真号、联系人 ID、`vdigits` 不变。
6. 无权限员工打开订单编辑页等待自动保存，核对 `contact` 不变且无星号入库。
7. 手工 POST 提交 `138****5689`、另一串 11 位数字、空值，确认受保护号码不变。
8. 做一次冲突查询：完整号、部分号、客户名称；核對结果数量与改前口径，且 `repeat_info` 不泄露；换账号拿同一 `task_id` 应失败。
9. 导出检查客户、公海记录、四个询盘统计，回读电话列。
10. 打开发货详情和新建发货，确认收货电话权限；无权限保存其他发货字段。
11. 查看通知铃铛和导入失败日志。
12. 公海未领取客户脱敏；领取后新负责人完整显示。

## 42. 上线前检查清单

1. 正式环境核实 admin ID=1、李营 ID=395 且账号启用。
2. 正式环境抽查 `pr_user_id` 完整性。
3. 正式环境只读聚合异常号码、星号号码数量。
4. 上线前做数据库备份。
5. 确认冲突任务新键 TTL 与旧任务拒绝策略可接受。
6. 确认 PHP 仍为 7.4。
7. 更新前端静态资源缓存。
8. `conflict_worker.php` 未修改，新元数据不要求重启 Worker；无需无依据重启全部 Supervisor 进程。
9. 上线后抽查：本人/他人号码、草稿自动保存、冲突查询、四个统计导出、发货详情。
10. 登录后完成本报告第 39 章未验证项。

## 43. 回滚方案

1. 恢复第 26 章列出的 19 个已修改业务文件，并删除新增的 `PhonePrivacyService.php`。
2. 本次无数据库结构变化。
3. 本次未批量修改真实电话号码。若发现个别号码异常，按保存日志和联系人 ID 定位，禁止全库覆盖。
4. 新增 Redis 键 `waimao_conflict_owner:*` 会在 360 秒内过期；回滚后旧任务无归属校验，恢复为改前行为。不要清空整个 Redis。
5. 回滚代码后，原有完整号码输出会重新出现。
6. 回滚不涉及全库恢复。

## 44. 第二阶段最终实施结论

本地代码实施已完成：统一脱敏服务、保存保护、主要输出接口、冲突出口与任务归属、查重提示、返单字段、编辑页、导出、通知、日志、发货快照均已接入。数据库真实号码未被改写，冲突 Worker 未改。

但登录后的真实页面、HTTP 响应、保存写库、冲突实测和业务 Excel 下载尚未执行。因此：

- 具备本地人工验收条件。
- 尚不具备正式上线条件。
- 未执行 Git 提交、推送或正式部署。

请审核本报告并完成第 41 章人工验收后再决定是否上线。
