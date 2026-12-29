# 豫工CRM 受控取消履约模块路径探测 补修实施报告

工作区：`F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm`  
分支：`master`  
HEAD：`0ce0d6d9f8aae74691facb6d47fa91d10f2eaadb`  
本轮只补修取消资格中的履约模块路径探测，不改业务规则，不提交、不推送、不部署。

## 1. 当前项目实际应用路径来源

已核实本仓库 ThinkPHP 5.1.35 的实际运行方式：

- Web 入口 `public/index.php` **未定义** `APP_PATH`，只执行 `Container::get('app')->run()`。
- `thinkphp/library/think/App.php` 构造时调用 `path()`；未传入路径时走 `getAppPath()`，默认 `Loader::getRootPath() . 'application' . DIRECTORY_SEPARATOR`。
- 根目录命令行入口 `think` 显式 `$app->path(__DIR__ . '/application/')`，同样不依赖 `APP_PATH` 常量。
- 部分 CLI / 测试脚本会自行 `define('APP_PATH', ...)`，例如 `public/cron/clear_order_drafts.php` 与既有专项测试。
- 框架 `thinkphp/base.php`、`thinkphp/convention.php` 均不定义 `APP_PATH`。

因此：**当前站点 Web 运行并不保证存在 `APP_PATH`。** 可靠服务端来源是 ThinkPHP `App::getAppPath()`，以及本服务文件所在的确定源码目录 `application/`。路径解析不读取 HTTP 参数、表单字段或客户端指定路径。

## 2. 原缺口及修复方式

原实现：

```php
$base = defined('APP_PATH') ? APP_PATH : '';
if ($base === '') {
    return [];
}
```

`APP_PATH` 未定义时返回空数组。`probeCancelFulfillmentStructure()` 随后把空清单当成“没有规划履约模块文件”，在规划表也不存在时可能放行首期受控取消。这是条件性源码缺口；本轮已证实 Web 入口本身不定义该常量。

修复后：

1. `APP_PATH` 已定义时，只使用该常量；空值、非法值、无法 `realpath` 或根目录不存在，一律探测失败。
2. `APP_PATH` 未定义时，依次使用 ThinkPHP `App::getAppPath()` 与当前服务源码目录；任一可靠来源解析成功即可继续检查。
3. 所有可靠来源都无法确定路径时，返回探测失败并拒绝取消。
4. 规范化 Windows / Linux 分隔符和尾部分隔符后再拼接。
5. 必须核实应用根目录以及 `admin/service`、`admin/controller` 存在、可读且可 `opendir`。
6. 仅在上述目录检查成功、且规划文件确实不存在时，才判定“未发现规划模块”。
7. 路径清单方法在失败时抛错，不再用空数组掩盖失败。
8. 诊断日志仍只记事件名和申请标识，不写完整服务器路径，也不向普通前端返回路径。

规划表名探测、完整履约检查尚未接入时的阻断、事务前与锁内资格复核均保持原样。

## 3. 实际修改文件

本轮独立修改：

- `application/admin/service/ShippingApplyService.php`
- `tests/shipping_apply_cancel_test.php`
- 新增本报告 `豫工CRM_受控取消履约模块路径探测_补修实施报告.md`

未改 Controller、模板、数据库、菜单、配置、旧报告和主说明书。未新增可通过 HTTP 直接调用的 public 辅助接口；路径解析与检查方法均为 `protected`。

## 4. 探测成功、模块存在和探测失败的区分

| 结果 | 条件 | 取消处理 |
|---|---|---|
| 探测成功且未发现规划模块 | 应用目录已可靠解析，必要目录可检查，规划文件均不存在，规划表也不存在 | 路径探测通过；取消仍须通过其余资格校验 |
| 发现规划模块或规划表 | 任一规划文件或规划表已存在 | 按现有规则拒绝，`phase1_allowed=false` |
| 探测失败 | 路径无法解析、目录无效/不存在/不可检查、权限不足、检查异常 | `ok=false`，`reason=probe_failed`，拒绝取消 |

空数组只表示“已成功检查且未发现模块”，不能表示探测失败。

## 5. 新增测试、回归结果及未测项

补修前基线（隔离库 `127.0.0.1:33918` / `crm_ship_recycle_iso`）：

- `php tests/shipping_apply_cancel_test.php`：`PASS=153 FAIL=0 SKIP=0`

补修后：

- 无隔离端口：`PASS=110 FAIL=0 SKIP=1`（跳过隔离库集成与并发）
- 隔离端口 `33918`：`PASS=189 FAIL=0 SKIP=0`
- 相对基线新增 36 项，全部通过；未见新增失败。

新增覆盖：

1. `APP_PATH` 未定义时，子进程按 Web 入口初始化，可靠来源可解析并检查实际目录。
2. 应用路径完全无法解析：探测失败；Mock 与隔离库取消均拒绝；状态、冻结字段、版本、占量、审计不变。
3. 路径为空、含非法字符、根目录不存在：探测失败，不返回“模块不存在”。
4. `service` / `controller` 目录缺失、目录不可检查、文件检查异常：探测失败。权限不足使用故障注入，**不是**真实 Windows ACL 拒绝测试。
5. 临时有效目录下规划模块全部不存在：路径探测通过；取消仍校验人工确认等原资格。
6. 临时目录出现任一规划模块：可识别并关闭首期范围。未向真实业务应用目录创建厂家模块文件。
7. Windows / Linux 风格路径、混合分隔符、尾部分隔符拼接；不检查旁边错误目录。
8. 探测失败后不写成功取消审计，不自动重试，不改变业务数据。

执行检查：

- `php -l application/admin/service/ShippingApplyService.php`：通过
- `php -l tests/shipping_apply_cancel_test.php`：通过
- `git diff --check`：无输出，通过

未测项：

- 未在 Linux 实机跑路径探测；Windows 上覆盖了分隔符规范化与混合拼接。
- 未做真实目录 ACL 拒绝；当前 Windows 管理员环境用故障注入覆盖，不宣称真实权限测试通过。
- 未对 phpstudy 站点做浏览器点选取消；本轮未改页面。
- 未连接业务库 `crmneimao` 做写测试。

## 6. 本轮独立差异与之前未提交差异

开始时工作区已有未提交改动，本轮全部保留，包括：

- 既有受控取消实现：`Ship.php`、`ShippingApplyService.php`、`apply_detail.html`
- 文档搬迁 / 主说明书既有修改
- 未跟踪的取消专项测试、第二阶段报告及其他 `docs/` 报告

本轮只在上述已有取消实现上追加路径探测修复与测试，并新增本报告。`Ship.php`、`apply_detail.html`、主说明书和旧报告内容未因本轮再改。

当前 `git diff --stat` 中 `ShippingApplyService.php` 相对 HEAD 为累计未提交差异（含此前受控取消实现与本轮路径探测），不是本轮单独 diff。

## 7. git diff --check 及 git status

`git diff --check`：退出码 0，无空白错误。

`git status` 摘要（本轮结束后）：

- 仍位于 `master`，HEAD `0ce0d6d9f8aae74691facb6d47fa91d10f2eaadb`
- 已修改：`application/admin/controller/Ship.php`、`application/admin/service/ShippingApplyService.php`、`application/admin/view/ship/apply_detail.html`、主说明书，以及若干根目录报告删除（此前未提交）
- 未跟踪：`tests/shipping_apply_cancel_test.php`、取消第一/第二阶段报告、`docs/` 下既有报告，以及本轮新增补修报告
- 无已暂存变更

## 8. 范围确认

本轮未修改数据库结构、业务库数据、Redis、配置、菜单或既有文档。隔离库写测试仅在已校验标记的 `127.0.0.1:33918` / `crm_ship_recycle_iso` 执行。未提交、未推送、未部署。

补修、测试和本报告已完成，等待本地人工验收。
