# 内贸CRM：撤销 3 名员工检查客户与检查订单特殊查看权限实施报告

## 1. 本次业务需求

撤销以下 3 名产品经理在检查客户、检查订单上的特殊查看权限，并同步撤销由此派生的客户详情、跟进记录全员只读权限：

| 姓名 | admin_id | 原角色 |
|---|---|---|
| 李燕慧 | 350 | 产品经理（group_id=14） |
| 拜云梦 | 375 | 产品经理（group_id=14） |
| 张二凤 | 387 | 产品经理（group_id=14） |

撤销后恢复产品经理原有数据范围：

- 检查客户：本人负责的在库客户，以及同团队内本人作为协同人的客户。
- 检查订单：仅本人负责、且审核通过（`check_status=2`）的订单。
- 保留检查客户、检查订单菜单。
- 保留原角色、团队、账号状态，以及负责人、协同人等业务身份带来的操作权限。

其他员工的权限不改。叶诗龙（392）继续只有检查客户全员查看，不加入检查订单跨团队白名单。

## 2. 当前工作区实际路径

`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`

本地库名 `crmneimao`，只做了 SELECT。没有改表、没有改账号、没有提交 Git，也没有部署。

权限仍以代码中的硬编码数组为准。`crm_check_permission_config` 不参与现网判断，本次未使用该表。

## 3. 修改前后的权限白名单

工作区里检查客户实际是两套名单，不能合成一个数组。392 只在「全员查看开关」里，不在「可见用户名名单」里。本次保持这个结构，只删除 350、375、387。

### 3.1 检查客户全员查看开关

位置：`Client::canViewAllCheckClients()`、`ClientFollowService::isCheckClientFullViewer()`。

另外 `admin_id===1` 单独放行。登录写入的是 `gid`，不是 `group_id`，所以 `Session group_id===1` 这条在现网不生效。本地启用账号里 `group_id=1` 只有 admin。

| | 数组 | 实际全员人数 |
|---|---|---|
| 修改前 | `[395, 350, 375, 387, 391, 405, 392, 407]`，另加 admin_id=1 | 9 人 |
| 修改后 | `[395, 391, 405, 392, 407]`，另加 admin_id=1 | 6 人 |

修改后的 6 人：admin（1）、李营（395）、范文清（391）、李鹏（405）、叶诗龙（392）、乔亚锋（407）。

### 3.2 检查客户可见用户名名单

位置：`Client::getCheckClientAllowedUsernames()`、`ClientFollowService::resolveCheckClientVisibleUsernames()`。

392 修改前就不在这个数组里，全员查看靠上面的开关。本次没有把 392 补进这个数组。

| | 数组 |
|---|---|
| 修改前 | `[1, 395, 350, 375, 387, 391, 405, 407]` |
| 修改后 | `[1, 395, 391, 405, 407]` |

### 3.3 检查订单跨团队查看名单

位置：`CheckOrderService::getAllowedUsernames()`。`Client::getCheckOrderAllowedUsernames()` 只调用该方法，没有第二份订单数组。跟进里的检查订单桥接也调用该方法。

| | 数组 | 人数 |
|---|---|---|
| 修改前 | `[1, 395, 350, 375, 387, 391, 405, 407]` | 8 人 |
| 修改后 | `[1, 395, 391, 405, 407]` | 5 人 |

修改后的 5 人：admin（1）、李营（395）、范文清（391）、李鹏（405）、乔亚锋（407）。叶诗龙（392）不在其中。

以下方法的角色组范围没有改：

- 全员可见角色组：`[10, 11, 14, 17, 18, 19, 21, 22]`
- 团队可见角色组：`[17, 18]`
- 本人可见角色组：`[10, 11, 14, 19, 21, 22]`

## 4. 实际修改文件及行号

只改了 3 个业务文件，另新增本报告。

| 文件 | 行号 | 修改点 |
|---|---|---|
| `application/admin/controller/Client.php` | 616–617 | 全员查看开关去掉 350、375、387，保留 392 |
| `application/admin/controller/Client.php` | 670–671 | 检查客户可见用户名名单去掉 350、375、387，仍不含 392 |
| `application/admin/service/CheckOrderService.php` | 699–702 | 检查订单白名单改为 `[1, 395, 391, 405, 407]` |
| `application/admin/service/ClientFollowService.php` | 2031–2032 | 跟进全员只读开关与控制器对齐 |
| `application/admin/service/ClientFollowService.php` | 2071 | 跟进可见用户名名单与控制器对齐 |

`resolveAllowedUsernamesBySpecialAdminIds()`、`search()`、导出、转移、打印相关判断都没有改计算逻辑，只更换了传入的特殊员工 ID。

## 5. 每个文件的具体修改内容

### 5.1 `application/admin/controller/Client.php`

`canViewAllCheckClients()` 的特殊员工数组由

`[395, 350, 375, 387, 391, 405, 392, 407]`

改为

`[395, 391, 405, 392, 407]`。

注释中的「350李燕慧 375拜云梦 387张二凤」已删除。

`getCheckClientAllowedUsernames()` 由

`[1, 395, 350, 375, 387, 391, 405, 407]`

改为

`[1, 395, 391, 405, 407]`。

注释改为说明 392 仍靠全员开关，不写入本名单。

`canTransferCheckClient()` 仍是 `[1, 395]`。`canExportCheckClient()` 仍是 admin_id=1、Session group_id=1，或 admin_id=392。

### 5.2 `application/admin/service/CheckOrderService.php`

`getAllowedUsernames()` 的数组由

`[1, 395, 350, 375, 387, 391, 405, 407]`

改为

`[1, 395, 391, 405, 407]`。

增加了一行注释，标明不含叶诗龙（392）。公共计算方法、审核状态、时间筛选、统计字段没有改。

### 5.3 `application/admin/service/ClientFollowService.php`

`isCheckClientFullViewer()` 与控制器全员开关使用同一数组，已去掉 350、375、387，保留 392。

`resolveCheckClientVisibleUsernames()` 的特殊员工数组改为 `[1, 395, 391, 405, 407]`。角色组三个数组未改。

因此检查客户列表、客户详情里的检查客户只读、全部跟进只读，不再把这 3 人当成全员查看。检查订单跟进桥接读取的是 `CheckOrderService::getAllowedUsernames()`，也不会再按旧的 8 人名单放行。

负责人、协同人、admin_id=1 的原有读写判断没有改。

## 6. 3 名员工撤销前后对比

本地账号均为启用（`is_open=1`），角色和团队未改。

| 项目 | 李燕慧 350 | 拜云梦 375 | 张二凤 387 |
|---|---|---|---|
| 角色 / 团队 | 产品经理 / 超越队 | 产品经理 / 疯狂蚂蚁 | 产品经理 / 无畏蜜蜂 |
| 撤销前检查客户 | 全员在库客户 | 全员在库客户 | 全员在库客户 |
| 撤销后检查客户 | 仅本人可见用户名 | 仅本人可见用户名 | 仅本人可见用户名 |
| 在库客户可见条数 | 1（本人负责 1） | 1（本人负责 1） | 0（本人负责 0） |
| 全库在库客户 | 99 | 99 | 99 |
| 撤销前检查订单 | 跨团队，指定角色组审核通过订单 | 同左 | 同左 |
| 撤销后审核通过订单 | 1 条，负责人=李燕慧 | 1 条，负责人=拜云梦 | 0 条 |
| 成交金额 / 利润 | 100000.00 / 79960.00 | 1000000.00 / 909960.00 | 0 / 0 |
| 询盘数 / 成单率 | 1 / 100.00 | 1 / 100.00 | 0 / 0.00 |
| 业务员下拉 | 仅「李燕慧」 | 仅「拜云梦」 | 仅「张二凤」 |
| 检查客户菜单（节点 343） | 仍有 | 仍有 | 仍有 |
| 检查订单菜单（节点 344） | 仍有 | 仍有 | 仍有 |
| 导出 / 转移 | 原来就没有，现在仍没有 | 同左 | 同左 |

这 3 人当前都没有同团队协同客户记录，所以可见客户数等于本人负责数。`joint_person` 的协同条件还在，不是把协同规则删了。张二凤本人目前没有在库客户，也没有审核通过订单，查询可以执行，结果为空。

产品经理（group_id=14）不在团队可见角色组 17、18 里，恢复后的用户名范围是本人。客户列表再叠加同团队基础范围和协同人条件，因此是「本人负责 + 同团队协同」，不是整个团队的全部客户。

## 7. 其他 6 名特殊员工权限保留情况

启用账号中，检查客户全员查看现在正好是这 6 人，没有第 7 人。

| 员工 | 检查客户全员 | 可见在库客户 | 检查订单跨团队 | 审核通过订单 | 导出 | 转移 | 检查订单菜单 |
|---|---|---|---|---|---|---|---|
| admin（1） | 有 | 99 | 有，79 个用户名 | 152 | 有 | 有 | 有（aid=1 放行） |
| 李营（395） | 有 | 99 | 有，79 个用户名 | 152 | 无 | 有 | 有 |
| 范文清（391） | 有 | 99 | 有，79 个用户名 | 152 | 无 | 无 | 有 |
| 李鹏（405） | 有 | 99 | 有，79 个用户名 | 152 | 无 | 无 | 有 |
| 叶诗龙（392） | 有 | 99 | 无，用户名仅本人 | 0（本人无审核通过订单） | 有 | 无 | 无 |
| 乔亚锋（407） | 有 | 99 | 有，79 个用户名 | 152 | 无 | 无 | 有 |

5 名跨团队人员看到的是同一批审核通过订单：152 条，成交金额 86183000.00，利润 48666826.00，询盘 99，成单率 153.54。成单率沿用原公式（审核通过订单数 / 可见负责人名下在库客户数），本次未改。

叶诗龙的用户名名单仍然只有本人，全员客户靠 `canViewAllCheckClients()`。订单白名单和检查订单菜单都没有把他加进去。

对照样本（未改他们的代码，只确认原分支还在）：

- 产品经理安晓娜（333，追光者）：可见用户名仅本人。
- 普工加检委罗亭（339，追光者，group_id=17）：可见用户名 10 个，仍是本团队。

## 8. 客户详情及跟进只读权限同步调整

两处跟进白名单已与控制器对齐：

- `isCheckClientFullViewer()`：350、375、387 为 false；1、395、391、405、392、407 为 true。
- `resolveCheckClientVisibleUsernames()`：这 3 人只返回本人用户名。
- 检查订单跟进桥接使用 `getAllowedUsernames()`：这 3 人只返回本人用户名，不能再凭旧白名单读取其他负责人的订单跟进。

负责人、协同人、admin_id=1 的原判断未改。这 3 人导出、转移权限本来就不在对应白名单里，本次保持为无权限。

## 9. PHP 语法检查结果

使用 `F:\phpstudy_pro\Extensions\php\php7.3.4nts\php.exe`。

| 文件 | 结果 |
|---|---|
| `application/admin/controller/Client.php` | PASS，No syntax errors detected |
| `application/admin/service/CheckOrderService.php` | PASS，No syntax errors detected |
| `application/admin/service/ClientFollowService.php` | PASS，No syntax errors detected |

## 10. 本地权限验证结果

验证方式：调用当前代码里的权限方法，并对本地库做只读统计。控制器私有方法通过隔离的文件 Session 调用，Session 名 `CLIPERMCHK`，保存在系统临时目录。没有写入应用配置的 Redis Session，没有改数据库。

未调用 `canReadClientFollow()` 做整页跟进请求，也没有登录后台页面。该方法会实例化客户控制器并进入 `Common::initialize()`，可能读写 Redis 缓存。

| 检查项 | 结果 | 说明 |
|---|---|---|
| 3 人不再具备检查客户全员查看 | PASS | 控制器与跟进服务均为 false |
| 3 人不再具备检查订单跨团队查看 | PASS | 可见用户名仅本人 |
| 3 人检查客户、检查订单菜单仍在 | PASS | 产品经理角色规则含节点 343、344；菜单代码未改 |
| 3 人可按本人范围查询在库客户 | PASS | 可见条数分别为 1、1、0，等于本人负责数 |
| 同团队协同客户规则仍在 | STATIC | 条件仍在；当前库中这 3 人协同候选为 0 条 |
| 3 人只看到本人审核通过订单 | PASS | 订单数与本人订单数一致：1、1、0 |
| 订单金额、利润、询盘、成单率与可见负责人一致 | PASS | 使用 `aggregateStatsByWhere()`、`countWithAlias()`，筛选范围就是恢复后的用户名 |
| 3 人业务员下拉恢复为本人 | PASS | 控制器返回的用户名数组只有各自姓名 |
| 6 人检查客户全员查看不变 | PASS | 开关为 true，可见在库客户 99 |
| 5 人检查订单跨团队不变 | PASS | 均为 79 个用户名、152 条审核通过订单 |
| 叶诗龙仍无检查订单跨团队、无检查订单菜单、仍可导出 | PASS | 见第 7 节 |
| 客户转移仍仅 1、395 | PASS | 李燕慧、拜云梦、张二凤、范文清、李鹏、叶诗龙、乔亚锋均为 false |
| 检查客户导出仍仅 admin 与叶诗龙 | PASS | 395、391、405、407 以及被撤销的 3 人均为 false |
| 检查订单打印、前端导出仍仅 aid=1 | STATIC | `check_order.html` 未改，条件仍是 `session('aid') eq 1` |
| group_id=17 团队范围、group_id=14 本人范围 | PASS | 罗亭 10 个团队用户名；安晓娜仅本人 |
| 浏览器登录后的页面点击 | NOT TESTED | 未使用这 3 人的账号登录，避免写入正式 Session 或改密码 |
| 客户详情、跟进接口的整页请求 | NOT TESTED | 全员开关和可见用户名已实测为撤销后的值；没有打开详情页 |

页面默认「本月」时间筛选不在权限白名单里。本次订单统计按未加时间条件的审核通过订单计算，用来核对负责人范围。加上本月筛选后，同一负责人范围只会再缩小。

## 11. 是否修改数据库

没有。

未修改 `admin`、`auth_group`、`auth_rule` 及任何业务表，未改表结构，未新增表，未改员工角色、团队、账号状态和密码。

## 12. 是否修改其他业务功能

没有。

全项目里与 350、375、387 相关、但本次明确不改的代码：

| 位置 | 原因 |
|---|---|
| `application/admin/controller/Liberum.php` 约 1401 行，`[395, 350, 375, 387]` | 公海危险操作识别，不是检查客户/检查订单 |
| `application/admin/service/LiberumFirstTimeoutService.php` 约 737 行 | 首次超时的超管识别，不是本次查看权限 |
| `application/admin/data/autumn_battle_person.php` | 金秋活动历史名单 |
| `application/admin/service/AchievementConfigService.php` | 业绩团队名单 |

这些数组里的 350、375、387 保留。客户导出、客户转移、订单打印导出、`Common.php`、吴银霞相关需求、历史分析报告均未改。

## 13. 权限撤销生效机制

不需要这 3 名员工重新登录。

登录时 Session 写入的是 `username`、`aid`、`gid`、`avatar`、`team_name`、`user_info`。白名单不在 Session 里，也不在 Redis 缓存键里。

每次请求：

- 全员开关直接拿 Session 里的 `aid` 和代码数组比较。
- 可见用户名因为 Session 没有 `group_id`（实际读到 0），会按 `admin_id` 回查 `admin` 表，再决定走特殊名单、团队或本人。
- 左侧菜单每次读 `auth_rule`，再用当次查出的 `auth_group.rules` 过滤。`Index::index()` 里的菜单缓存代码是注释状态。节点 343、344 没有改。

因此新 PHP 文件一旦被执行，下一次请求就按新白名单计算。已有登录态里的 `aid` 不用变。

正式环境如果 OPcache 关闭了时间戳校验（`validate_timestamps=0`），需要重载 PHP，新文件才会被加载。这是代码缓存，不是让员工重新登录。

## 14. 正式服务器需要部署的文件清单

只需覆盖这 3 个文件：

1. `application/admin/controller/Client.php`
2. `application/admin/service/CheckOrderService.php`
3. `application/admin/service/ClientFollowService.php`

本实施报告不必上传。不需要执行 SQL，不需要改菜单、角色或清理 Session。

## 15. 正式部署后的浏览器验证建议

用现有账号刷新或重新打开页面即可，不必先退出。

被撤销的 3 人：

1. 检查客户、检查订单菜单仍在。
2. 检查客户只出现本人负责客户；若以后有同团队协同客户，应能看到，不应看到其他团队客户。
3. 业务员下拉只有本人。
4. 检查订单只有本人审核通过订单；金额、利润、询盘数、成单率随这个范围变化。
5. 打开其他员工负责、且本人不是协同人的客户详情或跟进，应无权限。
6. 本人客户的原有跟进、编辑等业务操作仍按负责人身份可用。

保留权限的人员：

1. admin、李营、范文清、李鹏、乔亚锋仍能看全部在库客户，以及跨团队审核通过订单。
2. 叶诗龙仍能看全部在库客户，仍能导出检查客户；没有检查订单菜单，也不能因此看到全部订单。
3. 客户转移按钮仍只有 admin、李营。
4. 检查订单的打印和表格导出仍只有 admin。
5. 抽一名普通产品经理和一名 group_id=17/18 的员工，确认仍分别是本人范围、本团队范围。

## 16. 回滚方案

不需要回滚数据库。把下面 5 处数组改回原值后重新上传这 3 个 PHP 文件即可。

检查客户全员开关（控制器和跟进服务各一处）：

`[395, 350, 375, 387, 391, 405, 392, 407]`

检查客户可见用户名、检查订单白名单、跟进可见用户名（三处）：

`[1, 395, 350, 375, 387, 391, 405, 407]`

若使用 Git，且尚未提交本次修改，也可以只还原这 3 个已跟踪文件：

```bash
git checkout -- application/admin/controller/Client.php application/admin/service/CheckOrderService.php application/admin/service/ClientFollowService.php
```

回滚后同样不需要员工重新登录。正式环境若开了不校验时间戳的 OPcache，回滚文件后也要重载 PHP。

## 17. 最终 Git diff 及文件修改范围

本次没有提交，没有推送。

已修改：

- `application/admin/controller/Client.php`
- `application/admin/service/CheckOrderService.php`
- `application/admin/service/ClientFollowService.php`

新增未跟踪文件：本报告。

工作区里原先已存在、本次未改动的未跟踪文件：`内贸CRM_检查客户与检查订单权限体系全面分析报告.md`。

```diff
diff --git a/application/admin/controller/Client.php b/application/admin/controller/Client.php
--- a/application/admin/controller/Client.php
+++ b/application/admin/controller/Client.php
@@ -613,8 +613,8 @@ class Client extends Common
     {
         $adminId = (int) Session::get('aid');
         $groupId = (int) Session::get('group_id');
-        // 395李营 350李燕慧 375拜云梦 387张二凤 391范文清 405李鹏 392叶诗龙 407乔亚锋
-        $specialAdminIds = [395, 350, 375, 387, 391, 405, 392, 407];
+        // 395李营 391范文清 405李鹏 392叶诗龙 407乔亚锋
+        $specialAdminIds = [395, 391, 405, 392, 407];

@@ -667,8 +667,8 @@ class Client extends Common
     private function getCheckClientAllowedUsernames(): array
     {
-        // 与历史一致，并新增 407；392 仍靠 canViewAllCheckClients / is_super_admin 全员查看
-        return $this->resolveAllowedUsernamesBySpecialAdminIds([1, 395, 350, 375, 387, 391, 405, 407]);
+        // 392 仍靠 canViewAllCheckClients / is_super_admin 全员查看，不写入本名单
+        return $this->resolveAllowedUsernamesBySpecialAdminIds([1, 395, 391, 405, 407]);
     }

diff --git a/application/admin/service/CheckOrderService.php b/application/admin/service/CheckOrderService.php
--- a/application/admin/service/CheckOrderService.php
+++ b/application/admin/service/CheckOrderService.php
@@ -696,8 +696,9 @@ class CheckOrderService
     public function getAllowedUsernames(array $adminContext = []): array
     {
+        // 1 admin、395李营、391范文清、405李鹏、407乔亚锋；不含叶诗龙(392)
         return $this->resolveAllowedUsernamesBySpecialAdminIds(
-            [1, 395, 350, 375, 387, 391, 405, 407],
+            [1, 395, 391, 405, 407],
             $adminContext
         );
     }

diff --git a/application/admin/service/ClientFollowService.php b/application/admin/service/ClientFollowService.php
--- a/application/admin/service/ClientFollowService.php
+++ b/application/admin/service/ClientFollowService.php
@@ -2028,8 +2028,8 @@ class ClientFollowService
         $adminId = (int)($adminContext['admin_id'] ?? 0);
         $groupId = (int)($adminContext['group_id'] ?? 0);
-        // 395李营 350李燕慧 375拜云梦 387张二凤 391范文清 405李鹏 392叶诗龙 407乔亚锋
-        $specialAdminIds = [395, 350, 375, 387, 391, 405, 392, 407];
+        // 395李营 391范文清 405李鹏 392叶诗龙 407乔亚锋
+        $specialAdminIds = [395, 391, 405, 392, 407];

-        $specialAdminIds = [1, 395, 350, 375, 387, 391, 405, 407];
+        $specialAdminIds = [1, 395, 391, 405, 407];
```
