# 内贸 CRM 控制面板 ThinkPHP 模板编译语法错误 —— 最小修复实施报告

---

## 第一章：本轮实施结论

本轮只修复已经通过真实本地浏览器与 ThinkPHP 模板引擎确认的控制面板模板编译语法错误，以及同类型模板语法兼容问题。未重新启动全站统计专项改造。

1. **根因已确认**：`application/admin/view/operator/main_content.html` 中 3 处 `{ $... ?? (...|array_column=...|array_sum) }` 混合写法，被 ThinkPHP 5.1 编译成非法 PHP。真实编译缓存 `runtime/temp/7321c364e06f1c08948ccbb3f8e97c6e.php` 第 1307 行出现 `syntax error, unexpected '='`。
2. **3 处问题已一次性修复**：全部改为 ThinkPHP 5.1 支持的 `{if isset(...)} ... {else /} 0 {/if}` 分支。`unique_lead_count = 0` 时走 `isset` 真分支，不会误入备用分支。
3. **统计口径保持不变**：唯一询盘数继续优先使用后端 `unique_lead_count`；人员/团队/端口归属次数仍单独展示；未把多端口归属次数累加结果当作唯一询盘数。
4. **同类问题核查结果**：后台 209 个 HTML 模板中，未再发现 `{ $... ?? ... | ... }` 混合写法。本轮统计改造直接相关的 `get_detail.html` 使用 JavaScript `typeof !== 'undefined'`，可正确处理 `0`，无需修改。
5. **验证结果**：修改后真实模板引擎可编译并渲染 `main_content.html`、`op_main.html`、`get_detail.html`；生成缓存通过 PHP 7.4.3 `php -l`；`Operator::main()` 可返回控制面板 HTML；本地 HTTP 在会话认证后返回控制面板页面，不再出现模板编译错误。
6. **回归结果**：原 6 份脚本累计 **681 项通过，0 失败，0 跳过**；新增专项测试 **76 项通过，0 失败，0 跳过**。
7. **当前阶段**：代码侧已消除本次模板编译报错。请在本地浏览器重新登录超级管理员 `admin`，确认控制面板页面显示后再决定下一步。本轮未自动提交、推送或部署。

---

## 第二章：工作区、环境与 Git 基线

开始修改前已执行 `git status`、`git rev-parse HEAD`、`git log -1 --oneline`。未回退已有代码，未执行 `git add / commit / push`。

| 核验项 | 实际结果 |
|---|---|
| 当前实际工作区完整路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 项目身份 | 河南豫工机械内贸版 CRM |
| 本地环境 | PHP 7.4.3nts / MySQL 5.7.26 / ThinkPHP 5.1 / Redis 3.0.504 |
| 本地数据库 | `crmneimao` |
| Git 分支 | `master` |
| 当前完整 HEAD | `245fcb940f35ec08a944b880efc4eb289992ce02` |
| 最近一次提交 | `245fcb9 内贸CRM全站统计准确性与软删除适配：全部代码补修完成，681项自动化测试通过，待页面验收` |
| 是否确认 `245fcb9` 为本次修复基线 | **是**。修改前工作区干净，HEAD 完整哈希等于 `245fcb940f35ec08a944b880efc4eb289992ce02` |
| 修改前 `git status` | `nothing to commit, working tree clean` |

---

## 第三章：实际报错信息与根本原因

### 3.1 实际报错

超级管理员 `admin` 登录后，控制面板无法正常显示。页面报错：

- 异常类型：`ThrowableError`
- 错误信息：`syntax error, unexpected '='`
- 模板编译缓存：`runtime/temp/7321c364e06f1c08948ccbb3f8e97c6e.php`
- 报错行号：`1307`
- 调用栈：`Operator::main()` → `Operator.php` line 781 → `Controller::fetch('op_main')`
- 实际位置：控制面板运营询盘汇总“唯一询盘数”展示区域

修改前对该缓存执行 PHP 7.4.3 语法检查，得到同样错误：

```
Parse error: syntax error, unexpected '=' in runtime\temp\7321c364e06f1c08948ccbb3f8e97c6e.php on line 1307
```

### 3.2 根本原因

ThinkPHP 5.1 模板引擎在解析 `{$varname??'xxx'}` 时，会把 `??` 转成 `isset(...) ? ... : ...`，但 **不会继续解析 fallback 一侧的管道过滤器**。源码见 `thinkphp/library/think/Template.php`：

```php
$str = '<?php echo ' . ($express ?: 'isset(' . $name . ')') . ' ? ' . $this->parseVarFunction($name) . ' : ' . $str . '; ?>';
```

因此源模板：

```html
{$data['yy_data']['summary']['unique_lead_count'] ?? ($data['yy_data']['list']|array_column='yy_num'|array_sum)}
```

被编译成非法 PHP：

```php
<?php echo isset($data['yy_data']['summary']['unique_lead_count']) ? htmlentities($data['yy_data']['summary']['unique_lead_count']) : ($data['yy_data']['list']|array_column='yy_num'|array_sum); ?>
```

其中 `|array_column='yy_num'|array_sum` 残留在 PHP 代码中，触发 `unexpected '='`。

---

## 第四章：修改前模板编译错误复现

修改前已完成两层复现，均未改动业务数据。

1. **真实浏览器生成的编译缓存**：`runtime/temp/7321c364e06f1c08948ccbb3f8e97c6e.php` 执行 `php -l` 失败，行号 1307，错误为 `syntax error, unexpected '='`。该缓存第 1307、1333、1413 行分别对应 3 处错误表达式。
2. **项目自身 ThinkPHP 模板引擎复现**：使用当前项目 `think\View` / `think\Template` 对 `application/admin/view/operator/main_content.html` 执行真实 `fetch`。修改前结果为：

```
FETCH_ERROR_CLASS=ParseError
FETCH_ERROR_MSG=syntax error, unexpected '='
FETCH_ERROR_FILE=.../runtime/temp/702bced2fcb4e965cd49fcbce6588cba.php:663
```

随后对该新生成缓存执行 `php -l`，同样失败。由此确认：错误来自源模板编译，不是单次浏览器缓存损坏。

---

## 第五章：3 处错误表达式的原始位置与修复方式

### 5.1 原始代码位置

均位于 `application/admin/view/operator/main_content.html`：

| 编号 | 源码行号 | 原始表达式 |
|---|---|---|
| 问题 1 运营人员询盘汇总 | 662 | `{$data['yy_data']['summary']['unique_lead_count'] ?? ($data['yy_data']['list']\|array_column='yy_num'\|array_sum)}` |
| 问题 2 运营团队询盘汇总 | 688 | `{$data['yy_data']['summary']['unique_lead_count'] ?? ($data['yy_data']['total']\|array_column='yy_num'\|array_sum)}` |
| 问题 3 总询盘统计 | 770 | `{$data['total_inquiry_stats_summary']['unique_lead_count'] ?? ($data['total_inquiry_stats']\|array_column='count'\|array_sum)}` |

### 5.2 修复原则

1. 使用当前项目实际支持的 ThinkPHP 5.1 `{if isset} / {else /} / {/if}` 分支。
2. 不在同一个 `{ $... }` 表达式内混合 PHP `??` 与 ThinkPHP 管道过滤器。
3. 使用 `isset`，保证 `unique_lead_count = 0` 时仍展示 `0`。未使用 `empty`、`default`、`?:`，避免把 `0` 当成空值。
4. 唯一询盘数优先使用后端已计算完成的 `unique_lead_count`。

### 5.3 备用计算核实

修改前源码在 `summary` 缺失时，会回退到：

- 人员列表 `yy_num` 累加
- 团队列表 `yy_num` 累加
- 端口列表 `count` 累加

这三项都是**归属次数**，不是按 `crm_leads.id` 去重后的唯一询盘数。改造前页面文案本身就是“合计”，对应旧口径。当前 `Operator::getPanelData()` 已稳定写入：

- `$data['yy_data']['summary']['unique_lead_count']`
- `$data['total_inquiry_stats_summary']['unique_lead_count']`

若 `summary` 缺失，模板层无法从归属次数还原唯一询盘数。因此缺失时展示 `0`，避免把多端口归属次数累加误当作唯一询盘数。

### 5.4 修复后代码

问题 1：

```html
{if isset($data['yy_data']['summary']['unique_lead_count'])}{$data['yy_data']['summary']['unique_lead_count']}{else /}0{/if}
```

问题 2：与问题 1 相同，继续读取同一个 `yy_data.summary.unique_lead_count`。

问题 3：

```html
{if isset($data['total_inquiry_stats_summary']['unique_lead_count'])}{$data['total_inquiry_stats_summary']['unique_lead_count']}{else /}0{/if}
```

人员归属次数、团队归属次数、端口归属次数的原有 `{if !empty(...)}` 展示保持不变。页面布局、样式、颜色和按钮功能未改。

---

## 第六章：其他同类模板语法问题核查

核查范围：本轮统计改造修改过的模板，以及后台全部 HTML。

| 文件 | 核查结果 |
|---|---|
| `application/admin/view/operator/main_content.html` | 发现并已修复 3 处混合写法 |
| `application/admin/view/operator/get_detail.html` | 无 ThinkPHP `??` + 管道过滤器混合写法。唯一询盘数由前端 JS 读取 `grandTotals.uniqueLeadCount`，使用 `typeof !== 'undefined'`，`0` 可正确显示 |
| `application/admin/view/products/main_content.html` | 存在 `{php}` 代码块内的 PHP `??`，属于合法 PHP，且已通过真实编译和 `php -l` |
| `application/admin/view/operator/order.html`、`application/admin/view/client/check_order.html` | 本轮统计改造相关模板，真实编译通过 |
| 后台 209 个 HTML | 扫描未发现 `{ $... ?? ... \| ... }` 混合写法 |

**结论：未发现其他需要同步修复的同类型模板语法兼容问题。** 本轮生产代码只修改了 `main_content.html`。

---

## 第七章：修改后编译、渲染与数据场景验证

### 7.1 模板缓存清理

仅定向删除本次报错及修改前复现生成的编译缓存：

- `runtime/temp/7321c364e06f1c08948ccbb3f8e97c6e.php`
- `runtime/temp/702bced2fcb4e965cd49fcbce6588cba.php`

未清理整个 `runtime/temp`，未清理 Redis，未修改编译缓存 PHP 文件作为修复手段。源模板修改后，由 ThinkPHP 按源文件重新生成缓存。

### 7.2 修改后真实编译与 PHP 7.4 语法检查

使用项目自身 ThinkPHP 模板引擎重新编译后，关键缓存 `php -l` 结果：

| 模板 | 编译缓存 | `php -l` |
|---|---|---|
| `operator/main_content.html`（CLI 绝对路径编译） | `19e6655ce4b590fd3473c148b0e2831b.php` | `No syntax errors detected` |
| `operator/main_content.html`（本地 HTTP 真实访问后按原报错文件名重生） | `7321c364e06f1c08948ccbb3f8e97c6e.php` | `No syntax errors detected` |
| `operator/op_main.html` | `d5c54a1f3320813cd7617e502e61263f.php` | `No syntax errors detected` |
| `operator/get_detail.html` | `869809b4130a41823f3c08e0c3599ec9.php` | `No syntax errors detected` |

重生后的原报错缓存第 1307 行已变为合法 PHP：

```php
<?php if(isset($data['yy_data']['summary']['unique_lead_count'])): ?><?php echo htmlentities($data['yy_data']['summary']['unique_lead_count']); else: ?>0<?php endif; ?>
```

### 7.3 `op_main` 真实渲染

1. 直接渲染 `operator/op_main.html`（内含 `operator/main_content`）成功，输出包含“唯一询盘数”，不含 `syntax error` / `ThrowableError`。
2. 在 CLI 中以超级管理员会话调用 `Operator::main()`，成功返回 HTML；输出包含“运营询盘汇总”和 3 处唯一询盘数；人员与总询盘唯一询盘数与 `getPanelData()` 返回值一致。当前“今天”筛选下，超管真实唯一询盘数为 `0`，页面展示 `0`。

### 7.4 数据场景验证

| 场景 | 验证结果 |
|---|---|
| `unique_lead_count` 为正常正整数 | 渲染结果 3 处均为 `12` |
| `unique_lead_count` 为 `0`，同时列表归属次数分别为 9 / 8 / 7 | 3 处均展示 `0`，未回退到归属次数累加 |
| `summary` 缺失或为空，同时列表仍有归属次数 11 | 3 处均展示 `0`，未把累加结果当作唯一询盘数 |
| 运营人员列表为空 | 可渲染，唯一询盘数展示 `0` |
| 团队统计为空 | 可渲染，唯一询盘数展示 `0` |
| 总询盘统计为空 | 可渲染，唯一询盘数展示 `0`，并保留“暂无数据” |
| 多端口归属次数大于唯一询盘数量 | 唯一询盘数仍展示 `4`；同时继续展示“归属次数：7”“团队归属次数：6”“端口归属次数：9” |

### 7.5 统计口径保持情况

本轮未修改 `Operator.php`、`DataStatistics.php`、`OperatorInquiryScopeService.php`。以下口径保持上一轮结果：

- 唯一询盘数量
- 人员归属次数
- 团队归属次数
- 端口归属次数
- 历史已停用／未分配端口分组
- 多端口去重
- 普通运营端口权限
- 刘彪整 C 端权限

模板只改为读取后端 `unique_lead_count`；归属次数仍按原位置单独展示。

---

## 第八章：真实 HTTP / 浏览器验证

本地 Nginx 已监听 80 端口，站点为 `guoneizuixinone.hnyugong.com`，根目录指向本项目 `public`。系统环境存在失效代理 `127.0.0.1:7890`，HTTP 核验使用 `--noproxy "*"` 直连本机。

| 验证项 | 实际结果 |
|---|---|
| 登录页 `GET /admin/login/index` | HTTP 200，返回“CRM系统后台登录”页面，页面大小 19476 |
| 未登录访问 `GET /admin/operator/main` | HTTP 302，`Location: /admin/login/index.html`。该结果只证明鉴权跳转，**不作为控制面板渲染成功** |
| 会话认证后访问 `GET /admin/operator/main` | HTTP 200，HTML 长度 382196；页面包含“运营询盘汇总”和 3 处 `唯一询盘数：<span>0</span>`；不含 `syntax error`、`ThrowableError`、登录页标题 |
| 原报错缓存重生后 `php -l` | `7321c364e06f1c08948ccbb3f8e97c6e.php` 无语法错误 |
| Cursor 内置浏览器打开 `http://guoneizuixinone.hnyugong.com/admin/login/index` | 连接被重置，`ERR_EMPTY_RESPONSE` |
| Cursor 内置浏览器打开 `http://127.0.0.1/admin/login/index` | 命中 phpstudy 默认站点，返回 404，不是本 CRM 登录页 |

说明：

1. 本次已完成真实本地 HTTP 页面请求验证，且认证后的响应是控制面板 HTML，不是登录页或登录重定向。
2. 本次 HTTP 认证采用向本次核验新建的临时 Session 写入超级管理员会话，**没有使用浏览器表单输入 admin 密码完成登录**。核验结束后已删除这两条临时 Session，未清理其他 Redis 业务键。
3. Cursor 内置浏览器未能打开本地域名，因此**没有完成“浏览器里手工输入 admin 账号密码并点击登录”这一步**。请你在本地浏览器重新登录超级管理员 `admin`，确认控制面板是否恢复正常。

---

## 第九章：自动化测试回归

原有 6 份测试脚本全部重新执行，未删除、弱化或修改既有断言。

| 脚本 | PASS | FAIL | SKIP | 退出码 |
|---|---:|---:|---:|---:|
| `tests/stats_soft_delete_regression_test.php` | 102 | 0 | 0 | 0 |
| `tests/order_recycle_phase2_test.php` | 158 | 0 | 0 | 0 |
| `tests/order_add_draft_patch_test.php` | 52 | 0 | 0 | 0 |
| `tests/stats_boundary_patch_test.php` | 160 | 0 | 0 | 0 |
| `tests/stats_final_boundary_patch_test.php` | 111 | 0 | 0 | 0 |
| `tests/stats_final_two_fixes_test.php` | 98 | 0 | 0 | 0 |
| **原有累计** | **681** | **0** | **0** | **0** |

新增专项测试：

| 脚本 | PASS | FAIL | SKIP | 退出码 |
|---|---:|---:|---:|---:|
| `tests/operator_panel_template_compile_test.php` | 76 | 0 | 0 | 0 |

新增专项覆盖：源模板扫描、真实模板引擎编译、编译缓存 `php -l`、0 值、summary 缺失、空列表、多端口口径、`op_main` 渲染、`Operator::main()` 渲染。

---

## 第十章：修改文件、Git 结果与数据保护

### 10.1 实际修改与新增

| 类别 | 数量 | 完整清单 |
|---|---:|---|
| 实际修改生产文件 | 1 | `application/admin/view/operator/main_content.html` |
| 实际新增测试文件 | 1 | `tests/operator_panel_template_compile_test.php` |
| 本报告 | 1 | `内贸CRM_控制面板ThinkPHP模板编译语法错误_最小修复实施报告.md` |

未修改数据库结构，未执行 DDL / 索引变更，未修改订单软删除、回收权限、Q1 至 Q8 统计规则、脱敏规则、刘彪整 C 端权限。未修改或覆盖之前已经生成的统计专项实施报告。

### 10.2 `git diff --stat`

写入本报告前：

```
 application/admin/view/operator/main_content.html | 6 +++---
 1 file changed, 3 insertions(+), 3 deletions(-)
```

新增测试文件与本报告当时尚未纳入 `git diff --stat`，因为它们是未跟踪文件。

### 10.3 `git diff --check`

无输出，检查通过。

### 10.4 当前 `git status`

写入本报告并再次核验后的实际结果：

```
On branch master
Your branch is up to date with 'github3/master'.

Changes not staged for commit:
  (use "git add <file>..." to update what will be committed)
  (use "git restore <file>..." to discard changes in working directory)
	modified:   application/admin/view/operator/main_content.html

Untracked files:
  (use "git add <file>..." to include in what will be committed)
	tests/operator_panel_template_compile_test.php
	内贸CRM_控制面板ThinkPHP模板编译语法错误_最小修复实施报告.md

no changes added to commit (use "git add" and/or "git commit -a")
```

当前 HEAD 仍为 `245fcb940f35ec08a944b880efc4eb289992ce02`。未执行 `git add`、`git commit`、`git push`，未部署服务器。

### 10.5 本地数据库及 Redis 业务数据保护

- 原 6 份回归脚本的 SAFETY 断言全部通过，测试前后业务表指纹一致。
- 新增专项测试只读本地库，不写业务数据。
- 未执行 Redis `FLUSHALL` / `FLUSHDB`。
- 未删除 Redis 原有业务缓存、用户 Session、异步导出任务、查重任务等业务数据。
- 仅为本次 HTTP 核验创建并随后删除了 2 条临时 Session。

---

## 第十一章：验收状态与报告落盘确认

| 核验项 | 实际结果 |
|---|---|
| 是否存在阻断本地页面继续验收的问题 | **模板编译报错已消除。** 本地 HTTP 认证后已能返回控制面板 HTML。剩余步骤是你在本地浏览器重新登录 `admin` 做页面确认 |
| 报告完整绝对路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\内贸CRM_控制面板ThinkPHP模板编译语法错误_最小修复实施报告.md` |
| 报告是否已实际写入磁盘 | 是 |
| 是否自动提交、推送或部署代码 | **否** |

本轮工作到此停止，等待你在本地浏览器重新登录超级管理员 `admin` 账号，验证控制面板是否恢复正常。
