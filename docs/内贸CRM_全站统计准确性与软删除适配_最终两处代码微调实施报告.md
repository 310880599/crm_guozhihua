# 内贸 CRM 全站统计准确性与软删除适配 —— 最终两处代码微调实施报告

---

## 第一章：本轮实施结论

本轮仅修复已经通过源码复核确认的两处具体缺陷，坚持最小修改原则，未重新改造统计系统。

1. **FINAL-FIX-001 已确认真实存在并完成修复**：`Operator::getTotalInquiryStats()` 向共享方法 `OperatorInquiryScopeService::summarizeLeadPortAttributions()` 传入了错误参数名 `allowed_port_set`，而共享 Service 实际只识别 `allowed_port_ids`。修改前已用真实本地 MySQL 5.7.26 复现：普通运营丁振明（`admin_id=312`，合法端口 `12,14`）面对 `port_id='12,13'` 的混合询盘时，`getTotalInquiryStats()` 同时返回了授权端口 `12` 与无权端口 `13`，端口归属次数被计为 `2`。修复后同一核心样本唯一询盘数 `= 1`，授权端口 `12` 归属 `= 1`，无权端口 `13` 不再出现。
2. **FINAL-FIX-002 已确认真实存在并完成修复**：`Operator::getYyLeadsSubQuery()` 在 `scope.mode === 'empty'` 以及 `joinConditions/matchedAdminIds` 为空时，返回仅含 `admin` 别名 `a` 的空查询。`getPanelData()` 随后继续执行 `count(DISTINCT l.id)`。修改前已真实复现 MySQL 错误：`SQLSTATE[42S22]: Column not found: 1054 Unknown column 'l.id' in 'field list'`，无端口运营账号进入控制面板统计链路时同样抛出该异常。修复后空查询具备与正常查询兼容的 `a`/`l` 双别名，`EXPLAIN` 显示 `Impossible WHERE`，人员/团队汇总返回空集，控制面板可正常返回 `0`。
3. **自动化测试全量通过**：
   - 本轮新增专项测试 `tests/stats_final_two_fixes_test.php`：**98 项通过，0 失败，0 跳过**（退出码 `0`）。
   - 原 5 份自动化回归测试脚本全量重跑（未删除或放宽任何旧断言）：
     - `tests/stats_soft_delete_regression_test.php`：**102 项通过**
     - `tests/order_recycle_phase2_test.php`：**158 项通过**
     - `tests/order_add_draft_patch_test.php`：**52 项通过**
     - `tests/stats_boundary_patch_test.php`：**160 项通过**
     - `tests/stats_final_boundary_patch_test.php`：**111 项通过**
   - 原有基线累计 **583 项通过**；叠加本轮新增专项后累计 **681 项通过，0 失败，0 跳过**。
4. **修改范围受控**：本轮仅修改 1 个生产文件 `application/admin/controller/Operator.php`；未修改 `OperatorInquiryScopeService.php`、`DataStatistics.php`、任何 HTML 模板及其他受保护生产文件。
5. **阶段结论**：两处代码缺陷已闭环，新增专项测试与原 583 项回归全部通过。本轮代码修改阶段可以结束，下一步进入本地人工页面及 Excel 验收。当前无阻断本地页面验收的代码级问题。

---

## 第二章：实际工作区及 Git 基线

开始修改前对本地工作区与 Git 基线进行了完整核验，未执行 `git pull / reset / clean / stash / checkout`，未执行 `git add / commit / push`。

| 核验项 | 实际结果 |
|---|---|
| 项目身份 | 河南豫工机械 **内贸版 CRM**（`config/database.php` 库名 `crmneimao`） |
| 实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 技术环境 | ThinkPHP 5.1 / PHP 7.4.3 / MySQL 5.7.26 / Layui / Redis 3.0.504 |
| 本地数据库 | `crmneimao`（`127.0.0.1:3306`） |
| 本地 Redis | `127.0.0.1:26739`，DB `1`，业务前缀 `crm_in_` |
| 当前 Git 分支 | `master` |
| 当前完整 HEAD | `fc29d2c27fa0a6452ada3c5fdecefebdd95decc1` |
| 最近 3 条提交 | `fc29d2c` 四类统计边界专项补修；`6cfcf90` 第二阶段实施存档；`e3f9fbf` 订单软删除与订单回收彻底完成 |
| 上一轮代码是否已提交 | **尚未提交**。HEAD 仍等于上一轮专项补修实施前基线 `fc29d2c` |
| 修改前工作区状态 | 已存在上一轮未提交改动：5 个生产文件被修改，另有上一轮测试脚本与收尾报告未跟踪 |

修改前 `git status --short`：

```
 M application/admin/controller/DataStatistics.php
 M application/admin/controller/Operator.php
 M application/admin/service/OperatorInquiryScopeService.php
 M application/admin/view/operator/get_detail.html
 M application/admin/view/operator/main_content.html
?? tests/stats_final_boundary_patch_test.php
?? 内贸CRM_全站统计准确性与软删除适配_最后三处边界问题收尾实施报告.md
```

修改前 `git diff --stat`（上一轮累计未提交差异，作为本轮基线完整保留）：

```
 application/admin/controller/DataStatistics.php    |  415 +++++---
 application/admin/controller/Operator.php          | 1004 ++++++++++++++------
 .../admin/service/OperatorInquiryScopeService.php  |  127 ++-
 application/admin/view/operator/get_detail.html    |   22 +-
 application/admin/view/operator/main_content.html  |    6 +-
 5 files changed, 1104 insertions(+), 470 deletions(-)
```

上一轮 5 个生产文件修改成果均完整存在于当前磁盘代码中，本轮以该实际代码为基线继续修改，未回退、覆盖或清理上一轮未提交成果。

本轮开始前 `Operator.php` 内容哈希：`55cdaa6c69f81a463ac5eec5ddf2c0d1ebca055e`。本轮仅在该文件上追加两处微调。

---

## 第三章：FINAL-FIX-001 缺陷根因

### 3.1 源码核实

共享 Service 的真实参数协议位于 `application/admin/service/OperatorInquiryScopeService.php`：

- 方法注释写明：`allowed_port_ids(int[]|null)`
- 实现只读取 `$options['allowed_port_ids']`：

```php
if (array_key_exists('allowed_port_ids', $options) && is_array($options['allowed_port_ids'])) {
    $allowedPortSet = [];
    foreach ($options['allowed_port_ids'] as $pid) {
        ...
    }
}
```

同一控制器内其他正确调用点（第三屏与 Excel 端口汇总）已经使用 `'allowed_port_ids' => $allowedPortIds`。唯独 `getTotalInquiryStats()` 传入了 `'allowed_port_set' => $allowedPortSet`。因此共享方法会把该权限集合视为“未传入”，内部 `$allowedPortSet` 保持 `null`，即不再追加端口级限制。

上游 `applyScopeToQuery()` 虽已按合法端口筛出“至少命中一个授权端口”的询盘，但一条询盘可以同时挂本人端口与他人端口。下游汇总若不再限定授权端口，就会把其他端口错误计入当前运营人员的端口统计。

### 3.2 `$allowedPortSet` 真实数据结构

`getTotalInquiryStats()` 中：

```php
$allowedPortSet = null;
if (is_array($scope) && ($scope['mode'] ?? '') === 'channel_ports') {
    $allowedPortSet = [];
    foreach ((array)($scope['port_ids'] ?? []) as $pid) {
        $pidInt = (int)$pid;
        if ($pidInt > 0) {
            $allowedPortSet[$pidInt] = true;
        }
    }
}
```

因此：

- 超管 / 全局权限 / 刘彪整 C 端：`$allowedPortSet === null`
- 普通运营：`$allowedPortSet` 是 **以端口 ID 为键** 的集合，例如 `[12 => true, 14 => true]`
- 若出现空权限集合：`$allowedPortSet === []`

本轮按真实结构使用 `array_keys($allowedPortSet)` 转换为共享 Service 所需的端口 ID 列表，没有盲目转换非键值结构。

### 3.3 修改前真实复现

在本地 MySQL 5.7.26 单事务内插入测试询盘 `port_id='12,13'`，切换丁振明后直接调用 `getTotalInquiryStats()`：

```
FIX001_STATS=[{"port_name":"竞价卡1-13837103643","count":1},{"port_name":"竞价卡2-18737157423","count":1}]
FIX001_SUMMARY={"unique_lead_count":1,"port_attribution_total":2,"has_multi_port":true}
FIX001_LEAK_PORT13=YES
```

即：唯一询盘数虽为 `1`，但无权端口 `13`（竞价卡2-18737157423）已被计入当前运营人员端口汇总。

---

## 第四章：FINAL-FIX-001 实际修改内容及验证结果

### 4.1 实际修改

仅修改 `application/admin/controller/Operator.php` 中 `getTotalInquiryStats()` 对共享方法的参数名，未重新设计共享 Service 接口：

```php
'allowed_port_ids' => $allowedPortSet === null
    ? null
    : array_keys($allowedPortSet),
```

三种权限状态保持严格区分：

| 传入值 | 含义 | 本轮处理 |
|---|---|---|
| `null` | 不追加端口级限制，但仍遵守渠道、组织及其他授权条件 | 超管全局、刘彪整 C 端继续传 `null` |
| `[]` | 没有任何合法端口权限，必须返回空结果 | `array_keys([])` 仍为 `[]`，绝不转换成 `null` |
| `[12, 14]` | 只允许统计授权端口 | 由键值集合 `[12 => true, 14 => true]` 转为 `[12, 14]` |

刘彪（`admin_id=317`）继续保持整 C 端（`inquiry_id=12`）特例；普通运营继续只能统计合法端口；超管继续保留全局查看范围；历史已停用端口在超管全局视角仍可按合法历史归属统计。未改变运营管理 → 成交订单的既有查看权限。

### 4.2 修改后验证结果

专项测试实际调用了 `getTotalInquiryStats()` 与控制面板 `getPanelData()`，不是只测共享 Service。

| 验证项 | 结果 |
|---|---|
| 核心样本 `port_id='12,13'`，丁振明仅有端口 12 权限 | 唯一询盘数 `= 1`；授权端口 12 归属 `= 1`；无权端口 13 不出现 |
| 单询盘关联单个授权端口 | 唯一 `1`，归属 `1` |
| 单询盘关联授权端口及他人端口 | 仅保留授权端口 12 |
| 单询盘关联同一账号多个合法端口 `12,14` | 端口 12、14 均保留，归属次数 `2` |
| 单询盘关联授权端口及未授权停用端口 | 仅保留授权端口 12 |
| 单询盘关联授权端口及未授权缺失端口 `999988` | 仅保留授权端口 12 |
| 无合法端口权限 | `getTotalInquiryStats()` 返回 `[]`，唯一询盘数 `0` |
| `channel_ports` 且 `port_ids=[]` | 返回空结果，未提升为全局权限 |
| 刘彪整 C 端 | 正常统计 C 端测试询盘 `1` 条 |
| 刘彪跨渠道 | 不得统计竞价端口 12/13 |
| 超管全局 | 同时保留端口 12 与 13，并保留历史停用/缺失端口 |
| 控制面板页面端口归属 | 丁振明唯一询盘数 `6`，端口归属次数 `7`，与合法统计范围一致，不出现端口 13 |

---

## 第五章：FINAL-FIX-002 缺陷根因

### 5.1 源码与调用链核实

`getYyLeadsSubQuery()` 仅被 `getPanelData()` 两处调用：

1. 运营人员询盘汇总：`group(...)->field('...,count(DISTINCT l.id) as yy_num')`
2. 运营团队询盘汇总：`field('a.team_name,count(DISTINCT l.id) as yy_num')`

两个空返回分支在修改前均为：

```php
return Db::table('admin')->alias('a')->where('1=0');
```

正常分支则会 `leftJoin([$subQuery => 'l'], ...)`。空分支缺少询盘表别名 `l` 后，即使 `WHERE 1=0`，MySQL 仍需解析 `l.id`。

### 5.2 修改前真实复现

修改前直接执行与 `getPanelData()` 相同的人员汇总 SQL：

```
SELECT a.username,a.team_name,a.inquiry_id,a.port_id,count(DISTINCT l.id) as yy_num
FROM `admin` `a` WHERE ( 1=0 )
GROUP BY `a`.`username`,`a`.`team_name`,`a`.`inquiry_id`,`a`.`port_id`
```

真实错误：

```
think\exception\PDOException: SQLSTATE[42S22]: Column not found: 1054 Unknown column 'l.id' in 'field list'
```

随后在事务内创建无端口运营账号并调用 `getPanelData()`，得到同一错误。本地库中当时不存在现成的空端口普通运营账号，因此该复现账号仅存在于事务内，回滚后未保留。

---

## 第六章：FINAL-FIX-002 实际修改内容及验证结果

### 6.1 实际修改

在 `Operator.php` 新增私有方法 `getEmptyYyLeadsSubQuery()`，两处空分支统一改为返回该方法。空查询同时满足：

- 具备与正常查询兼容的 `a`、`l` 别名，后续 `field` / `group` / `count(DISTINCT l.id)` 可解析
- 子查询 `crm_leads WHERE 1=0`，外层再 `WHERE 1=0`，结果始终是真正空集
- 不删除 `1=0`，不返回正常全量数据
- 不捕获 SQL 异常后假装返回正确统计
- `EXPLAIN` 为 `Impossible WHERE`，未做无意义全表扫描或笛卡尔积

修复后真实 SQL：

```
SELECT a.username,a.team_name,a.inquiry_id,a.port_id,count(DISTINCT l.id) as yy_num
FROM `admin` `a`
LEFT JOIN ( SELECT `id`,`inquiry_id`,`port_id` FROM `crm_leads` WHERE ( 1=0 ) ) `l` ON 1=0
WHERE ( 1=0 )
GROUP BY `a`.`username`,`a`.`team_name`,`a`.`inquiry_id`,`a`.`port_id`
```

### 6.2 修改后验证结果

全部通过真实本地 MySQL 5.7.26 执行最终 SQL 及 `getPanelData()` 完整统计链路。

| 场景 | 结果 |
|---|---|
| `scope.mode = empty` | 人员/团队汇总 SQL 可执行，返回空数组 |
| 普通运营 `port_id` 为空 | `getPanelData()` 正常返回；人员/团队统计为空；唯一询盘数 `0`；端口归属次数 `0` |
| 普通运营 `port_id` 为无效字符串 | `resolveScope.mode = empty`，控制面板唯一询盘数 `0` |
| 普通运营没有合法渠道配置 | `resolveScope.mode = empty`，控制面板唯一询盘数 `0` |
| `joinConditions` 为空 / `matchedAdminIds` 为空 | 使用同一空查询结构，人员/团队汇总返回空数组 |
| 有合法权限但当前时间范围没有询盘 | 控制面板正常返回，唯一询盘数 `0` |
| 普通运营有合法端口 | 控制面板、人员汇总、团队汇总正常；人员汇总仅含本人 |
| 刘彪整 C 端 | 控制面板正常统计，唯一询盘数 `1` |
| 超级管理员 | 控制面板、人员汇总、团队汇总正常，同时保留丁振明与李鹏辉 |

修改后同一空权限场景不再出现 `Unknown column 'l.id'`，也不再抛出 ThinkPHP 异常。

---

## 第七章：新增专项测试结果

脚本路径：`tests/stats_final_two_fixes_test.php`  
执行命令：`php tests/stats_final_two_fixes_test.php`  
退出码：`0`

| 测试分组 | PASS | FAIL | SKIP |
|---|---:|---:|---:|
| `ENV` | 8 | 0 | 0 |
| `FIX-001` | 44 | 0 | 0 |
| `FIX-002` | 37 | 0 | 0 |
| `SAFETY` | 9 | 0 | 0 |
| **合计** | **98** | **0** | **0** |

测试账号与样本：

- 普通运营：丁振明 `312`，渠道 `10`，端口 `12,14`
- 他人端口对照：李鹏辉 `311`，端口 `13,15`
- 刘彪：`317`，整 C 端 `inquiry_id=12`
- 超管：`admin_id=1`
- 事务内临时账号：空端口运营、无效端口运营、无渠道运营
- 隔离统计日：`2034-07-07`；空时间范围对照日：`2034-07-08`

---

## 第八章：原 583 项自动化测试回归结果

全部 5 份上一轮测试脚本在未修改、未降低断言标准的前提下全量重跑，全部通过：

| 测试脚本 | 基线 | 本轮结果 | 退出码 |
|---|---:|---:|---:|
| `tests/stats_soft_delete_regression_test.php` | 102 | 102 通过 / 0 失败 / 0 跳过 | 0 |
| `tests/order_recycle_phase2_test.php` | 158 | 158 通过 / 0 失败 / 0 跳过 | 0 |
| `tests/order_add_draft_patch_test.php` | 52 | 52 通过 / 0 失败 / 0 跳过 | 0 |
| `tests/stats_boundary_patch_test.php` | 160 | 160 通过 / 0 失败 / 0 跳过 | 0 |
| `tests/stats_final_boundary_patch_test.php` | 111 | 111 通过 / 0 失败 / 0 跳过 | 0 |
| **原有累计** | **583** | **583 通过** | **全 0** |
| 本轮新增专项 | — | 98 通过 / 0 失败 / 0 跳过 | 0 |
| **新旧累计** | — | **681 通过 / 0 失败 / 0 跳过** | **全 0** |

上一轮成果保持完整：Q1 至 Q8、正常有效订单 `check_status=2 AND is_deleted=0`、询盘 `status=1`、订单成交时间 `order_time`、软删除/回收/恢复/永久删除权限、发货关联保护、草稿物理删除、客户硬删除、来源与端口软删除、历史虚拟分组、多分隔符解析、唯一询盘数与归属次数区分、控制面板交叉表去重、普通运营端口权限、刘彪整 C 端、产品分析真实销量、协同人利润分摊、大数据分批统计、Excel 预检与上限、端口权限与脱敏、我的询盘异步导出、既有菜单及扩展权限均未被本轮两处微调破坏。

---

## 第九章：实际修改文件清单及代码位置

### 9.1 本轮实际修改的生产文件（1 个）

| 文件 | 方法 / 位置 | 修改内容 |
|---|---|---|
| `application/admin/controller/Operator.php` | 新增 `getEmptyYyLeadsSubQuery()`（约第 1256–1269 行） | 构造带 `a`/`l` 别名且 `1=0` 的空查询 |
| `application/admin/controller/Operator.php` | `getYyLeadsSubQuery()` 的 `scope.mode === 'empty'` 分支（约第 1278–1279 行） | 改为返回上述空查询 |
| `application/admin/controller/Operator.php` | `getYyLeadsSubQuery()` 的 `joinConditions/matchedAdminIds` 为空分支（约第 1380–1381 行） | 改为返回上述空查询 |
| `application/admin/controller/Operator.php` | `getTotalInquiryStats()` 调用共享汇总处（约第 2248–2250 行） | `allowed_port_set` 更正为 `allowed_port_ids`，并按 `null / [] / 端口ID列表` 正确转换 |

本轮相对修改前 `Operator.php` 的独立差异：`1 file changed, 20 insertions(+), 3 deletions(-)`。

未修改：`OperatorInquiryScopeService.php`、`DataStatistics.php`、`Products.php`、`PersonOrderService.php`、`BusinessPerformanceSplitService.php`、`Order.php`、`OrderRecycleService.php`、`PhonePrivacyService.php`、`ShippingApplyService.php`、任何 HTML 模板。

### 9.2 本轮实际新增文件（2 个）

| 文件 | 用途 |
|---|---|
| `tests/stats_final_two_fixes_test.php` | 本轮 FINAL-FIX-001 / FINAL-FIX-002 专项自动化测试 |
| `内贸CRM_全站统计准确性与软删除适配_最终两处代码微调实施报告.md` | 本轮实施报告 |

历史报告全部保留，未覆盖。

### 9.3 与上一轮未提交改动的关系

当前工作区同时包含：

1. **上一轮尚未提交的累计改动**：5 个生产文件 + 上一轮专项测试 + 上一轮收尾报告
2. **本轮新增改动**：仅继续修改 `Operator.php` 的上述 20 行量级微调，并新增本轮测试脚本与本报告

因此，当前 `git diff --stat` 显示的是“上一轮未提交差异 + 本轮微调”的累计结果，不能把它全部理解为本轮新改动。

本轮结束后：

```
 application/admin/controller/DataStatistics.php    |  415 +++++---
 application/admin/controller/Operator.php          | 1023 ++++++++++++++------
 .../admin/service/OperatorInquiryScopeService.php  |  127 ++-
 application/admin/view/operator/get_detail.html    |   22 +-
 application/admin/view/operator/main_content.html  |    6 +-
 5 files changed, 1122 insertions(+), 471 deletions(-)
```

`git diff --check` 退出码 `0`。  
`php -l application/admin/controller/Operator.php` 与 `php -l tests/stats_final_two_fixes_test.php` 均无语法错误。

---

## 第十章：本地业务数据保护验证

1. **未执行任何 DDL、索引变更或数据库迁移**；未连接线上数据库、线上 Redis 或正式服务器。
2. 全部测试样本均在本地 `crmneimao` 的 InnoDB 事务中构造，并在 `finally` 中 `rollback`。测试涉及的 `crm_leads`、`crm_contacts`、`crm_inquiry`、`crm_inquiry_port`、`admin` 均为 InnoDB。
3. 本轮专项测试前后，7 张核心业务表的行数、主键集合 SHA-256、关键字段内容 SHA-256 全部 100% 一致：

| 业务表 | 行数（前 = 后） | `data_sha256` |
|---|---:|---|
| `crm_leads` | 114 | `606f01b414a0265219631add791e08157292bd8475f4292ce45485f3c8bad9ae` |
| `crm_contacts` | 233 | `0e39e290605ccab31936761f54e289830dcdd7d61f3abec2df49e7d50999ad03` |
| `crm_inquiry` | 8 | `810a217ec945ff6edeaa57747581b2c7a457dc79c94aa766ccfb7033071a6217` |
| `crm_inquiry_port` | 73 | `7459e91c71c67664dff55147c513e80b55be0304dd0975f182ebce07a22f907c` |
| `admin` | 98 | `68dd2674116db759156fdf7c7304a4e0b4cb4d80114706e8b703f240ef5ce296` |
| `crm_client_order` | 200 | `99dadfb2abfb66f65f80f760d39a930f6d1228e1d7c33fc414facce84682df45` |
| `crm_order_item` | 413 | `a7e44fb2e9f6641d6ff81c3bea9a7885e95164eac5fd735011b61013efe0ff0b` |

全部回归测试结束后再次复核，上述指纹仍与专项测试基线一致。

4. **Redis**：未执行 `FLUSHALL` / `FLUSHDB`，未删除原有业务键、登录 Session 或导出任务。
   - 本轮专项测试开始时 Redis DB1 总键数为 `1`；该测试前后原有非本次 CLI 会话键数量与 SHA-256 保持一致。
   - 各回归脚本均在自身前后核对 Redis，未报告原有键被删除。
   - **如实记录**：连续运行多份 CLI 测试时，ThinkPHP `Session::init()` 会留下临时 Session 键；为确认本地站点可访问，曾用 Host 头请求登录页，应用在缓存为空时按既有逻辑写入了 `crm_in_System`、`crm_in_Module`、`crm_in_AuthRule` 等 `crm_in_*` 缓存键。这些键属于框架 Session / 系统缓存，不是询盘、订单等业务表数据；本轮未删除它们。

---

## 第十一章：未完成验证事项

以下事项本轮未完成，需进入本地人工验收：

1. 真实浏览器登录后打开运营管理控制面板，分别用超级管理员、丁振明、刘彪核对页面加载与统计展示。
2. 本地库当前没有现成的空端口普通运营账号；本轮仅在事务内创建临时账号验证 `getPanelData()`。若需页面验收该场景，需由用户指定或临时准备测试账号。
3. 本轮自动化浏览器未能直接打开 `http://guoneizuixinone.hnyugong.com/admin/login/index`（浏览器侧连接被重置）；使用 Host 头访问 `127.0.0.1` 时登录页可返回 HTTP 200。页面点击验收需用户在本机浏览器完成。
4. 控制面板页面导出、运营询盘 Excel 下载与 WPS/Excel 打开效果，仍待人工验收。
5. 未做正式服务器部署验证。

---

## 第十二章：是否可以进入本地人工页面验收

**可以进入本地人工页面验收。**

理由：

- 两处缺陷均已用源码和真实 MySQL 复现并修复；
- 新增 98 项专项测试与原 583 项回归全部通过；
- 未改数据库结构，未永久改动本地业务表数据；
- 当前没有已知的代码级阻断项。

建议人工验收时重点核对：

1. 丁振明登录控制面板“总询盘统计”：混合端口 `12,13` 只出现本人授权端口，不出现李鹏辉端口。
2. 无端口或无效端口运营账号进入控制面板时页面正常加载，运营人员/团队询盘统计为空或 0，无 SQL 异常页。
3. 刘彪仍只能看整 C 端，不能跨渠道。
4. 超级管理员控制面板原有统计与导出功能保持正常。

本轮未执行 Git 提交、推送及服务器部署。代码修改阶段到此停止，等待用户审核。
