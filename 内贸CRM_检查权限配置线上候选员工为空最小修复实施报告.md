# 内贸CRM——检查权限配置线上候选员工为空最小修复实施报告

## 1. 问题现象

正式服务器「客户管理 → 检查权限配置 → 新增授权员工」弹窗可以打开，员工下拉只有「请选择员工」。

接口 `Client/getCheckPermissionCandidates` 返回：

```json
{
    "code": 0,
    "msg": "获取成功",
    "data": []
}
```

前端下拉展示问题已排除。本次没有连接正式服务器复测该接口。

## 2. 本地和正式服务器节点 ID 差异

本次代码核对到的本地 `auth_rule` 实际数据：

| id | href | title |
|---:|---|---|
| 343 | Client/checkClient | 检查客户 |
| 344 | Client/checkOrder | 检查订单 |
| 341 | Order/draftindex | 订单草稿 |
| 385 | Client/checkPermissionConfig | 检查权限配置 |

本地 `Client/checkOrder` 只有一行，节点 ID 为 344。

正式服务器节点 ID 来自本次问题说明中的人工查询，本机没有再连正式库：

| 菜单 | 本地节点 ID | 正式服务器节点 ID |
|---|---:|---:|
| Client/checkClient | 343 | 340 |
| Client/checkOrder | 344 | 341 |
| Client/checkPermissionConfig | 385 | 374 |

本地数字 341 是「订单草稿」，不是检查订单。正式服务器的 341 才是检查订单。两个环境不能共用同一个写死的节点 ID。

## 3. 根本原因

`CheckUserPermissionService` 用常量 `CHECK_ORDER_RULE_ID = 344` 判断角色是否拥有检查订单菜单。

候选员工、新增授权、开启授权、运行时团队范围和列表上的「无检查订单权限」都走这个判断。正式服务器上主管等角色的 `auth_group.rules` 不包含 344，只有业绩大屏团队包含 344，所以候选查询得到空数组。员工账号、角色、团队本身没有错。

## 4. 实际修改文件及行号

只修改 1 个业务文件：

`application/admin/service/CheckUserPermissionService.php`

| 位置 | 内容 |
|---|---|
| 第 8 行 | 引入 `think\facade\Log`，用于重复节点和查询异常日志 |
| 第 18–19 行 | 删除 `CHECK_ORDER_RULE_ID = 344`，改为 `CHECK_ORDER_RULE_HREF = 'Client/checkOrder'` |
| 第 34–41 行 | 增加请求内实例缓存 `$checkOrderRuleIdCache` |
| 第 496–564 行 | 新增 `getCheckOrderRuleId()`、`resolveUniqueCheckOrderRuleId()`、`rulesContainCheckOrderId()` |
| 第 567–623 行 | `groupHasCheckOrderRule()`、`groupIdsWithCheckOrderRule()` 改为使用动态节点 |

Git diff 统计：1 file changed, 114 insertions, 11 deletions。

另外新增本报告。没有修改 Controller、Model、订单服务、页面、`Common.php` 或数据库。

## 5. 动态权限节点获取方案

`getCheckOrderRuleId()` 用 ThinkPHP 5.1 查询构造器执行：

```sql
SELECT `id`,`href` FROM `auth_rule` WHERE LOWER(href) = ?
```

绑定值为 `client/checkorder`。这是整段路由的精确等值匹配，不是 `LIKE`。

处理规则：

- `Client/checkOrder`、`client/checkorder`、`CLIENT/CHECKORDER` 视为同一菜单。
- `Client/checkOrderSearch`、`XClient/checkOrder` 不匹配。
- `auth_rule.href` 是 `CHAR`，PHP 侧只 `rtrim` 尾部空格，与 SQL 对 `CHAR` 的等值比较一致。
- 与 `Common::initialize()` 相同，只按 href 找节点，不过滤 `status`、`menustatus`、`authopen`。本地检查订单节点这三项分别是 1、1、0，代码不依赖这些值。
- 恰好一个正整数 ID 时返回该 ID。
- 找不到、ID 不是正整数、或同一路由对应多个不同 ID 时返回 0。多个 ID 时写错误日志，不挑选其中一个。
- 查询抛异常时记录日志并返回 0，不回退到 344 或 341。
- 结果缓存在当前服务实例，不写 Redis，不写 Session，不跨请求保存。

角色判断把 `auth_group.rules` 按逗号拆开并 `trim` 后，用 `in_array` 严格比较字符串。`341` 不会命中 `1341` 或 `3410`。

节点 ID 为 0、角色不存在、规则为空或角色查询异常时，返回无权限或空角色列表，不授予扩展权限。

## 6. 修改前后的代码对比

修改前：

```php
const CHECK_ORDER_RULE_ID = 344;

$matched = in_array((string)self::CHECK_ORDER_RULE_ID, $ids, true);
```

`groupIdsWithCheckOrderRule()` 同样用 `self::CHECK_ORDER_RULE_ID`。

修改后的判断入口：

```php
const CHECK_ORDER_RULE_HREF = 'Client/checkOrder';

$ruleId = $this->getCheckOrderRuleId();
if ($ruleId <= 0) {
    return false;
}
$matched = $this->rulesContainCheckOrderId($rules, $ruleId);
```

权限判断代码中已经没有 `CHECK_ORDER_RULE_ID`。注释里出现 344、341 只是说明禁止写死这两个值，不参与判断。

## 7. 候选员工、新增授权、开关及实际权限调用链验证

动态节点只有 `getCheckOrderRuleId()` 这一处来源。下面这些方法都通过 `groupIdsWithCheckOrderRule()` 或 `groupHasCheckOrderRule()` 使用它：

| 业务 | 调用位置 | 结果 |
|---|---|---|
| 候选员工 | `listCandidates()` 第 206 行 | 使用动态节点筛角色 |
| 新增授权 | `evaluateForAdd()` 第 436 行 | 没有检查订单节点则拒绝 |
| 开启授权 | `evaluateForEnable()` 第 463 行 | 同上 |
| 运行时是否生效 | `adminMeetsRuntimeGrant()` 第 404 行，由 `resolveEffectiveTeamUsernames()` 第 374 行调用 | 节点无效时扩展不生效 |
| 当前实际权限范围 | `presentConfigRow()` 第 676 行 | 同一节点判断「无检查订单权限」 |
| 检查订单可见业务员 | `CheckOrderService::getCheckOrderVisibleUsernames()` 第 763 行调用 `getEffectiveTeamUsernames()` | 未改该文件，沿用上面的运行时判断 |

本次没有改 `CheckOrderService.php`。订单列表、跟进只读仍调用原来的 `getEffectiveTeamUsernames()`，因此会自动使用动态节点。

本次权限功能涉及的 7 个业务文件中，343、344、385 不再作为菜单权限判断：

- `application/admin/service/CheckUserPermissionService.php`
- `application/admin/model/CheckUserPermission.php`
- `application/admin/controller/Client.php`
- `application/admin/service/CheckOrderService.php`
- `application/admin/view/client/check_order.html`
- `application/admin/view/client/check_permission_config.html`
- `public/static/admin/js/client_follow_dialogs.js`

## 8. 本地功能测试结果

执行环境：本机 PHP 7.4.3，数据库 `crmneimao`。标记均为实际运行结果。

| 项 | 结果 |
|---|---|
| 动态获取检查订单节点 | PASS，ID=344，href=`Client/checkOrder`，只有 1 行 |
| 查询 SQL | PASS，`LOWER(href) = 'client/checkorder'`，无 `LIKE`，SQL 中无固定 344/341 |
| 同一实例重复取节点 | PASS，第二次不再查询 `auth_rule` |
| 候选员工 | PASS，`code=0`，57 人 |
| 吴银霞不重复出现 | PASS。本地账号 admin_id=374，group_id=11，team_name=疯狂蚂蚁，org=`,豫工,`，is_open=1，已有授权记录 id=5，不在候选列表 |
| 节点无效时拒绝新增 | PASS，返回「该员工没有检查订单权限，不能新增授权」 |
| 新增授权 | PASS。事务内为候选主管卢慧贤（admin_id=365）新增，默认关闭；再次新增被拒绝 |
| 开启 | PASS。开启后 `effective=1`，实际范围「本团队审核通过订单」 |
| 关闭 | PASS。关闭后实际范围「本人负责的审核通过订单」 |
| 吴银霞关闭后的可见业务员 | PASS，只有「吴银霞」 |
| 吴银霞开启后的可见业务员 | PASS，本团队 8 人，与扩展计算的团队名单一致 |
| 审核通过订单范围 | PASS，团队负责人订单 4 条，本人订单 3 条，团队范围覆盖本人 |
| 事务回滚 | PASS，吴银霞授权行和卢慧贤新增行均恢复为测试前 |
| 其他员工 | PASS，未开启扩展的主管张春辉，可见范围与原有范围一致 |
| 浏览器页面点击 | NOT TESTED。未登录后台点击弹窗。候选结果来自页面接口所调用的 `listCandidates()` |

## 9. 正式服务器节点 341 模拟测试结果

没有修改本地 `auth_rule`、`auth_group`，也没有连接正式库。341 场景用隔离数据和「把已解析节点 ID 设为 341」两种方式验证。

| 场景 | 结果 |
|---|---|
| 实际节点 344，href=`Client/checkOrder` | PASS |
| 实际节点 341，href=`client/checkorder` | PASS |
| 其他合法节点 500，href=`CLIENT/CHECKORDER` | PASS |
| 路由大小写不同但为同一菜单 | PASS |
| 角色规则包含实际节点 341 | PASS，`1,341,20` 通过 |
| 角色只有错误节点 344，实际节点是 341 | PASS，`1,11,344,20` 拒绝 |
| `1341`、`3410` 不误匹配 341 | PASS |
| 节点不存在 | PASS，返回 0，候选角色为空，候选接口 `data=[]` |
| 同一路由两个不同 ID | PASS，返回 0，不挑选 |
| 查询异常 | PASS，连接失败时返回 0 并缓存，不授予角色 |
| 角色查询异常 | PASS，不抛到业务层，单个角色和角色列表都拒绝 |
| 本地产品经理 group_id=14，规则含 344、不含 341 | PASS。节点按 344 通过，节点按 341 拒绝 |
| 本地 group_id=17 同上 | PASS，344 通过，341 拒绝 |
| 本地 group_id=20、12，规则既无 344 也无 341 | PASS，两种节点都拒绝 |

本地 group_id=11 的规则字符串同时含有 344 和 341。这里的 341 是本地「订单草稿」节点，不是检查订单。因此把解析结果强制改成 341 时，本地主管会通过数字匹配。这只说明拆分后的精确包含判断有效，不能当成正式服务器主管权限已经核对过。正式服务器主管规则本次没有读取。

## 10. 异常节点安全处理

| 情况 | 行为 |
|---|---|
| 找不到 `Client/checkOrder` | 返回 0，候选为空，新增和开启拒绝，已开启扩展不生效 |
| 多个匹配节点 | 返回 0，并记录全部 ID，不取第一个 |
| 节点 ID 小于等于 0 | 视为无效 |
| `auth_rule` 查询异常 | 返回 0，同实例内不再重试成功 |
| `auth_group` 查询异常 | 该角色无权限；角色列表为空 |
| 角色不存在或 rules 为空 | 无权限 |

以上都不会退回固定节点 344 或 341。

## 11. 原有权限回归验证

| 项 | 结果 |
|---|---|
| 检查客户全员名单仍为 395、391、405、392、407，另有 admin_id=1 | PASS，静态核对 `Client.php`，本次未改该文件 |
| 检查订单跨团队名单仍为 1、395、391、405、407 | PASS，常量和 `CheckOrderService.php` 未改 |
| group_id=17、18 仍不作为新增扩展候选 | PASS，常量仍为 `[17, 18]`，候选 SQL 继续 `not in (17,18)` |
| 李燕慧 350、拜云梦 375、张二凤 387 | PASS，不在跨团队常量中 |
| 未开启扩展的普通主管仍是本人订单 | PASS，张春辉 |
| 扩展默认关闭、组织隔离、CSRF、超管限制 | STATIC。本次未改这些分支 |
| 检查客户查询和订单统计 | STATIC。本次未改对应文件 |

## 12. PHP 语法检查结果

```text
php -l application/admin/service/CheckUserPermissionService.php
No syntax errors detected
```

PHP 7.4.3。`git diff --check` 无空白错误，PASS。

## 13. 是否修改数据库

没有。

没有建表，没有改 `auth_rule`、`auth_group`、`admin`。新增和开关测试包在事务中，回滚后授权表与测试前一致。

## 14. 正式服务器需要覆盖的文件

只上传：

`application/admin/service/CheckUserPermissionService.php`

不要覆盖 `Common.php`、前端页面、数据库配置，也不要执行 SQL。

上传后重置 PHP OPcache 或重启 phpstudy 的 PHP，否则可能继续执行旧类。

## 15. 正式服务器验证步骤

1. 用超级管理员打开「检查权限配置 → 新增授权员工」。
2. 看 `Client/getCheckPermissionCandidates`。`code` 仍应为 0，`data` 中应出现拥有检查订单菜单、且尚未配置过的员工。
3. 吴银霞已有配置时，不应再次出现在候选列表。
4. 新增一名员工，确认默认关闭；重复新增应被拒绝。
5. 开启后，该员工检查订单应能看到本团队审核通过订单；关闭后恢复本人订单。
6. 抽查一名没有该扩展、也不属于 group_id=17/18 和跨团队名单的员工，范围仍是本人订单。
7. 检查客户页面的全员查看名单保持不变。

本次没有在正式服务器执行以上步骤。

## 16. 回滚方案

用上传前的 `CheckUserPermissionService.php` 覆盖回去，并重置 OPcache。

回滚后正式服务器会重新依赖节点 344，候选员工会再次为空。不需要回滚数据库，因为本次没有写正式库，本地测试也已回滚。

## 17. 最终 Git 状态

修复完成后的 `git status --short`：

- 已修改未暂存：`application/admin/service/CheckUserPermissionService.php`
- 未跟踪：`内贸CRM_检查权限配置线上候选员工为空最小修复实施报告.md`

没有提交，没有推送，没有部署。分支仍是 `master`，与 `github3/master` 的已提交历史一致。临时验证脚本写在 `runtime/` 下，验证后已删除，且该目录被 Git 忽略。
