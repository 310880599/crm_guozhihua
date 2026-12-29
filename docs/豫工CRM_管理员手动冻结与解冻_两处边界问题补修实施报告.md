# 豫工CRM 管理员手动冻结与解冻 两处边界问题补修实施报告

- 补修日期：2026-12-29
- 性质：针对已定位的两处边界缺陷直接修复、补测并交付。未重新开展全站分析。
- 上一轮第二阶段实施报告中的审计字节上限结论、以及“冻结原因 500 字＋解冻原因 200 字仅因字节数大于 1000 即视为超长”的测试口径，已被本轮订正。旧报告正文保持原样，未回写。
- 本轮未执行 `git add`、commit、push、部署或生产服务操作。等待本地人工验收。

## 1. 实际工作区、分支、HEAD 及原有未提交改动

| 项 | 实际值 |
|---|---|
| 工作区 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| Git 根目录 | 同上 |
| 项目确认 | 豫工内贸 CRM。`Common::ORG` 含“豫工”；提交说明与既有文档一致 |
| 分支 | `master` |
| 完整 HEAD | `991e521dc86969dbaaf777d9c12bba00d45c1ebe` |
| 最近提交 | 内贸CRM：新增发货申请回收，支持已删除草稿和审核失败申请查看与恢复，本地初步验收通过 |

开工时 `git status --short`（上一轮冻结／解冻代码、测试和文档均未提交，本轮完整保留）：

```
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/all_ship.html
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/my_ship.html
 M application/admin/view/ship/pending_ship.html
 M 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? tests/shipping_apply_freeze_test.php
?? 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第二阶段实施报告.md
?? 豫工CRM_发货管理V2_订单联动与申请回收成果同步说明.md
```

本轮未改 Controller、页面、菜单、配置、说明书、第一／第二阶段报告和订单联动说明。

## 2. 两处缺陷的核对和复现证据

依据：第一阶段只读分析报告、第二阶段实施报告、当前 `ShippingApplyService.php`、`tests/shipping_apply_freeze_test.php`，以及驳回编辑、再次提交、删除、恢复、审计的直接调用链。

`hasAbnormalFreezeMark()` 被以下入口复用：草稿编辑／保存／提交、失败列表、失败编辑／保存／再次提交、替代授权、恢复、编辑旧链接转只读、列表与详情展示。修判定函数即可覆盖这些入口，无需改 Controller。

### 2.1 问题一：历史版本号被误判为当前冻结残留

补修前 `hasAnyFreezeResidue()` 在 `freeze_seq > 0` 时直接返回 true。正常路径为：待审冻结 → 解冻（`is_frozen=0`，人／时间／原因清空，`freeze_seq` 递增保留）→ 审批驳回进入 20／40。此时记录被判异常，编辑、保存、再次提交被拒绝，软删除后恢复也被拒绝。

补修前用当前 Service 直接判定：

| 样本 | 结果 |
|---|---|
| 状态 20，已解冻，仅 `freeze_seq=2` | `hasAbnormalFreezeMark=YES` |
| 状态 40，已解冻，仅 `freeze_seq=2` | `hasAbnormalFreezeMark=YES` |
| 状态 20，从未冻结，`freeze_seq=0` | `NO` |
| 状态 20，仍 `is_frozen=1` | `YES` |
| 状态 20，残留冻结原因 | `YES` |

### 2.2 问题二：审计误用 1000 字节限制

只读核验本地业务库 `crmneimao`（仅 `SELECT`／`SHOW`，未写库）：

| 项 | 实际值 |
|---|---|
| MySQL | 5.7.26 |
| `crm_shipping_approval_log` 表校对 | `utf8mb4_general_ci` |
| `opinion` | `varchar(1000)`，`utf8mb4_general_ci` |
| `CHARACTER_MAXIMUM_LENGTH` | 1000 |
| `CHARACTER_OCTET_LENGTH` | 4000 |

隔离库 `crm_ship_recycle_iso` 同字段类型与字符集一致。字段容量按字符计，上限 1000 字符。

补修前 `encodeFreezeApplyOpinion()` 同时按 `strlen` 和 `mb_strlen` 检查 1000。构造解冻审计：冻结原因 200 个普通汉字、解冻原因 200 个普通汉字，最终 JSON 为 **718 字符 / 1518 字节**。补修前编码结果：`冻结审计信息过长`。

旧超长用例“库内原因扩到 500 字＋解冻 200 字”在当前夹具编号长度下，最终 JSON 为 **1018 字符 / 2418 字节**。它确实超过 1000 字符，但不能再把“字节数大于 1000”本身当作超长依据。本轮按最终 JSON 实际字符数分别验证可容纳与真正不可容纳。

## 3. 实际修改方法及文件

只修改：

- `application/admin/service/ShippingApplyService.php`
- `tests/shipping_apply_freeze_test.php`

新增本报告。未改其他生产文件。

### 3.1 `hasAnyFreezeResidue()`

删除“`freeze_seq > 0` 即视为残留”。当前残留仅包括：

- `is_frozen=1`
- 冻结原因非空
- `frozen_by` 有效
- `frozen_at` 非空

`freeze_seq` 继续作为并发版本号递增，不回退、不清零、不停止递增。`expected_freeze_seq`、旧页面、重复请求和版本上限保护保持原样。

### 3.2 `encodeFreezeApplyOpinion()`

按最终序列化 JSON 校验：

1. `json_encode(..., JSON_UNESCAPED_UNICODE)` 失败、空串：明确拒绝“编码失败”
2. 非法 UTF-8 或 `mb_strlen` 失败：明确拒绝“编码失败”
3. 最终 JSON 字符数大于 1000：明确拒绝“过长”
4. 另加 utf8mb4 单字符最多 4 字节的保守上限 `1000 * 4`，避免把 `VARCHAR(1000)` 误当成 1000 字节

不扩大字段，不截断原因，不丢弃解冻审计中的解除前冻结人、冻结时间、冻结原因和本次解冻原因。长度校验发生在主表更新之前；失败走原事务回滚，主表、版本、冻结信息和日志不会部分提交。

冻结／解冻原因仍分别限制为去首尾空白后的 1～200 字符。审批状态、阶段、轮次、快照、任务和数量占用规则未改。

## 4. 正常冻结历史与异常冻结信息的区分

| 情形 | 判定 |
|---|---|
| 未删除且状态 10／30／50 | 不走异常冻结；当前冻结由 `is_frozen` 独立生效 |
| 解冻后 `is_frozen=0`，人／时间／原因为空，`freeze_seq>0`，随后进入 0／20／40 或被软删除 | 正常历史版本，不判异常 |
| 草稿仅保留正版本号、无当前冻结标记 | 不判异常，可按原规则编辑 |
| 草稿、失败或其他不应冻结记录仍有 `is_frozen=1`，或残留人／时间／原因 | 继续异常保护，不自动清除 |
| 异常冻结记录删除后恢复 | 仍拒绝恢复，冻结信息保持原样 |

已核对复用入口：草稿编辑／保存／提交、失败列表 `can_edit_rejected`、失败编辑／保存／再次提交、恢复、编辑旧链接转只读。后端拦截与列表展示使用同一 `hasAbnormalFreezeMark()`。

## 5. 审计字符容量、编码和真实超长处理

| 用例 | 最终 JSON | 结果 |
|---|---|---|
| 冻结 200 汉字＋解冻 200 汉字 | 字符数 ≤1000，字节数 >1000 | 解冻成功，审计完整保存解除前冻结人、时间、原因及本次解冻原因 |
| 含引号、反斜杠、换行的合法原因 | 按转义后的最终 JSON 字符数 | 未超 1000 字符则保存 |
| 最终 JSON 恰为 1000 字符 | 1000 | 编码通过 |
| 最终 JSON 1001 字符 | 1001 | 明确失败“过长” |
| 200 个引号冻结＋200 个反斜杠解冻 | 转义后超过 1000 字符 | 解冻失败，主表仍冻结，版本不变，无解冻审计 |
| 库内原因 500 汉字＋解冻 200 汉字 | 本轮实测 1018 字符 | 按字符上限失败并整单回滚 |
| 非法 UTF-8 | 编码失败 | 拒绝 |
| 补充平面字符 `😀` | 逻辑编码通过；隔离测试连接改为 `utf8mb4` 后落库通过 | 见第 8 节环境说明 |

`config/database.php` 当前业务连接 `charset=utf8`。本轮未改该配置。业务站点若继续用 utf8 连接写入 utf8mb4 补充平面字符，可能被 MySQL 拒绝；这是既有连接字符集事实，不是本轮扩大的业务规则。

## 6. 新增测试及既有回归结果

隔离实例：`127.0.0.1:33918`，库 `crm_ship_recycle_iso`，标记 `crm_ship_recycle_iso`，数据目录位于系统临时目录，实例内无 `crmneimao`。REPEATABLE-READ。写测试只连该隔离库。

### 6.1 补修前基线

| 脚本 | 条件 | 结果 |
|---|---|---|
| `tests/shipping_apply_freeze_test.php` | 未设隔离端口 | PASS 56，FAIL 0，SKIP 1 |
| `tests/shipping_apply_freeze_test.php` | 隔离端口，连续两轮 | 均为 PASS 138，FAIL 2，SKIP 0。失败项均为 F16“审批可先成功／审批后状态异常”，冻结抢先于审批，属既有并发时序波动 |

本轮开工前未重跑回收／联动隔离全量。对照上一轮第二阶段报告：回收 PASS 627／FAIL 0，联动 PASS 305／FAIL 0。

### 6.2 补修后本专项

| 脚本 | 条件 | 结果 |
|---|---|---|
| `tests/shipping_apply_freeze_test.php` | 未设隔离端口 | PASS 71，FAIL 0，SKIP 1 |
| `tests/shipping_apply_freeze_test.php` | 隔离端口，连续两轮 | 均为 PASS 183，FAIL 0，SKIP 0。分类：S 12、L 37、M 10、T 12、D 107、C 5 |

相对补修前默认模式，新增 15 项逻辑／静态覆盖。相对补修前隔离模式，原 140 项口径上的 D／C 覆盖保留，并新增边界用例。补修后两轮 F16 均通过；该并发项仍依赖进程时序，人工验收时如再出现同类失败，应先核对待审状态与冻结先后，不宜直接判为本轮规则回退。

本轮新增／订正的关键覆盖：

- 经理阶段冻结→解冻→经理驳回→申请人编辑、保存、再次提交
- 总监阶段冻结→解冻→总监驳回→申请人编辑、保存、再次提交
- 正常驳回申请软删除→回收→恢复，恢复后保留历史 `freeze_seq`
- 恢复后管理员仍不能代编；订单回收后按原资格禁止编辑；订单恢复后可继续编辑
- 真正异常冻结的草稿／失败申请仍不能编辑、保存、提交、再次提交，恢复不能清除限制
- 残留冻结人的失败申请同样不能编辑、保存、再次提交，恢复拒绝
- 200＋200 汉字、转义字符、补充平面字符、1000／1001 字符边界、非法 UTF-8、真正超长回滚

旧断言“500＋200 超长回滚”改为先计算最终 JSON 字符数，再判定应保存还是应失败。本轮该构造为 1018 字符，因此仍失败回滚，但判定依据已改为字符容量。

### 6.3 既有回归

| 脚本 | 条件 | 本轮结果 | 对照 |
|---|---|---|---|
| `tests/shipping_apply_recycle_test.php` | 未设隔离端口 | PASS 221，FAIL 0，SKIP 1 | 与历史默认结果一致 |
| `tests/shipping_apply_recycle_test.php` | 隔离端口 33918 | PASS 627，FAIL 0，SKIP 0 | 与上一轮隔离全量 627／0 一致 |
| `tests/shipping_order_recycle_linkage_test.php` | 未设隔离端口 | PASS 98，FAIL 0，SKIP 1 | 默认模式跳过写库 |
| `tests/shipping_order_recycle_linkage_test.php` | 隔离端口 33918 | PASS 305，FAIL 0，SKIP 0 | 与上一轮 305／0 一致 |

无新增失败。补修前冻结专项的 2 项 F16 失败在补修后两轮未再出现。

### 6.4 语法与空白

- `php -l application/admin/service/ShippingApplyService.php` 通过
- `php -l tests/shipping_apply_freeze_test.php` 通过
- `git diff --check` 通过

## 7. 所有写测试是否严格隔离

是。冻结、回收、联动的写库、删除、恢复、审批和并发，均在确认标记后的 `127.0.0.1:33918`／`crm_ship_recycle_iso` 执行。脚本拒绝业务库端口 3306，并拒绝数据目录落在 `phpstudy_pro`。

未对业务库 `crmneimao` 执行写测试，包括“开启事务后回滚”的写法。

下列脚本未执行：

| 脚本 | 原因 |
|---|---|
| `tests/order_recycle_phase2_test.php` | 连接业务库，以事务回滚保护；本轮禁止业务库写测试 |
| `runtime/m4_2b_2b_2a_tests/` 下历史审批 Mock | 当前工作区未找到这些脚本 |

业务库只读复核（测试前后一致）：申请 14 条，冻结数 0，`freeze_seq` 合计 0，审批日志 38 条。未改 Redis 业务键、Session 或异步任务。本专项测试使用临时 Session／文件缓存。

## 8. 未测项和人工验收清单

未测项：

- 真实浏览器登录后的编辑、保存、再次提交、删除、恢复页面操作
- 业务站点在 `charset=utf8` 连接下写入补充平面字符
- 真实 MySQL `COMMIT` 失败注入
- 线上库结构复核
- `tests/order_recycle_phase2_test.php` 与缺失的历史审批 Mock
- 厂家清单、抄送、接单、实发、对账

建议人工验收，使用可重建测试申请，不要对重要业务单做冻结：

1. 待经理审核申请：指定管理员冻结再解冻，经理驳回。申请人应能打开编辑页、保存、再次提交。详情和失败列表不应显示“冻结异常”。
2. 待总监审核申请：冻结再解冻，总监驳回。申请人应能编辑、保存、再次提交。
3. 上述正常驳回申请由指定管理员软删除，进入申请回收后恢复。恢复后 `freeze_seq` 仍为正值，申请人可按原权限继续办理。
4. 恢复后若关联订单已回收，应仍按订单资格禁止编辑／保存／再提；订单恢复后恢复原办理资格。
5. 指定管理员仍不能代编、代存、代再提。
6. 人为构造的异常冻结草稿或失败申请，仍不能编辑、保存、提交、再次提交；删除后恢复应被拒绝，冻结信息保持原样。
7. 冻结原因 200 个普通汉字、解冻原因 200 个普通汉字，应能解冻成功；详情历史能看到原冻结原因和本次解冻原因。
8. 解冻审计超长时，页面应失败，申请仍保持冻结，版本不变。

## 9. 本轮独立差异及当前累计差异

本轮独立差异：

- `ShippingApplyService::hasAnyFreezeResidue()` 不再把 `freeze_seq > 0` 当作当前冻结残留
- `ShippingApplyService::encodeFreezeApplyOpinion()` 改为按最终 JSON 字符容量、UTF-8 合法性和 utf8mb4 最大字节保守上限校验
- `tests/shipping_apply_freeze_test.php` 保留原有效覆盖，订正超长断言，并新增本轮边界用例；隔离连接字符集改为 `utf8mb4`，以便在支持时验证补充平面字符
- 新增本报告

当前累计未提交差异仍包含上一轮冻结／解冻实现：Controller、四个模板、Service 中原冻结功能、说明书，以及第一／第二阶段报告和订单联动说明。这些文件本轮未回退、未覆盖。

补修后 `git diff --stat`（含开工前已有改动）：

```
 application/admin/controller/Ship.php              | 228 ++++++
 application/admin/service/ShippingApplyService.php | 825 ++++++++++++++++++++-
 application/admin/view/ship/all_ship.html          |  24 +
 application/admin/view/ship/apply_detail.html      | 244 +++++-
 application/admin/view/ship/my_ship.html           |  24 +
 application/admin/view/ship/pending_ship.html      |  16 +-
 豫工CRM_发货管理V2_开发执行与验收说明书.md         | 357 ++++++---
 7 files changed, 1598 insertions(+), 120 deletions(-)
```

相对开工时 Service 的 `816` 行累计插入，本轮使该文件累计插入增加到 `825` 行，差额来自本轮两处判定／编码修正及注释。

## 10. git diff --check 和 git status

`git diff --check`：通过。

撰写本报告前 `git status --short`：

```
 M application/admin/controller/Ship.php
 M application/admin/service/ShippingApplyService.php
 M application/admin/view/ship/all_ship.html
 M application/admin/view/ship/apply_detail.html
 M application/admin/view/ship/my_ship.html
 M application/admin/view/ship/pending_ship.html
 M 豫工CRM_发货管理V2_开发执行与验收说明书.md
?? tests/shipping_apply_freeze_test.php
?? 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第一阶段只读分析报告.md
?? 豫工CRM_发货管理V2_M4-2C-6-3管理员手动冻结与解冻_第二阶段实施报告.md
?? 豫工CRM_发货管理V2_订单联动与申请回收成果同步说明.md
```

本报告写入后，将新增未跟踪文件 `豫工CRM_管理员手动冻结与解冻_两处边界问题补修实施报告.md`。

## 11. 数据库、业务数据、Redis 与发布保护确认

- 未修改数据库结构，未执行 `ALTER TABLE`，未扩大 `opinion` 字段
- 未对业务库 `crmneimao` 写入、删除、恢复、冻结或解冻
- 业务库申请数、冻结数、版本合计和审批日志数与开工只读快照一致
- 未修改、删除原有 Redis 业务键、Session 或异步任务
- 未提交、未推送、未部署、未重启生产服务
- 用户已确认的冻结范围、权限、原因、独立生效和数量占用规则保持不变

补修、验证和报告已完成。停止并等待本地验收。
