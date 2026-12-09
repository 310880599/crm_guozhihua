# 内贸CRM——供应商排行榜 Excel 导出 P1 资源清理及响应安全修复报告

> **报告日期**：2026-12-09  
> **性质**：P1/P2 最小修复（不重做导出业务）  
> **结论先行**：**exit 导致外层 finally 不执行的问题已在成功路径用「输出后主动 unlink 再 exit」修复**；fopen 先于响应头、敏感数据禁缓存、输出缓冲轮次保护、前端空 if 清理均已落地。真实浏览器下载验收仍待用户本地完成。

---

## 1. exit 导致 finally 不执行的根本原因

`exportSupplierRank()` 在 `try/finally` 中调用 `outputSupplierRankXlsxFile()`；后者成功输出后执行 `exit`。

本机独立 PHP 脚本实测（PHP 7.4.3）：

| 场景 | 结果 |
|---|---|
| 嵌套函数内 `exit(0)` | **外层 `finally` 未执行**（marker 文件未写出） |
| 成功路径在 `exit` 前主动 `@unlink($tmp)` | 临时文件确认删除 |
| 失败路径抛异常、不 `exit` | 外层 `finally` 正常清理 |

因此：**不能依赖「exit 后 finally 仍会跑」**。成功路径必须在 `exit` 前明确删除本次临时文件；外层 `finally` 仅作异常/未退出时的兜底。

---

## 2. 实际修改文件及函数

| 文件 | 函数 / 区域 | 变更类型 |
|---|---|---|
| `application/admin/controller/SupplyChain.php` | `exportSupplierRank()` | 调整：`headers_sent()` 后禁止再返回 JSON |
| 同上 | `outputSupplierRankXlsxFile()` | 重写：先校验/fopen → 再响应头 → 输出 → unlink → exit |
| 同上 | `clearOutputBuffersSafely()` | **新增**：缓冲清理轮次保护 |
| 同上 | `registerSupplierRankTempFileCleanup()` | **新增**：仅针对本次临时文件的 shutdown 兜底 |
| `application/admin/view/supply_chain/index.html` | `exportSupplierRankExcel()` | 最小修复：去掉空 if；补强 JSON Content-Type / 错误文案识别 |

**未修改**：`SupplyChainService.php`、`Common.php`、库表/权限、Composer/vendor、公共 JS/CSS、其它业务模块。

---

## 3. 修改前后关键代码差异

### 3.1 成功路径清理（核心）

**修改前：**

```php
// 先发响应头，再 fopen
header('Content-Type: ...');
header('Content-Length: ' . filesize($tmpFile));
$fp = fopen($tmpFile, 'rb');
// ...
// 临时文件由 exportSupplierRank() 的 finally 统一清理
exit;
```

**修改后：**

```php
// 1) 存在/可读/非空校验
// 2) 先 fopen 成功
// 3) 注册仅针对该路径的 shutdown 清理
// 4) 安全清缓冲 + headers_sent 检查
// 5) 再发下载头（含禁缓存）
// 6) fpassthru
// finally: fclose + @unlink($tmpFile)
// 7) exit
```

### 3.2 异常后不再污染文件流

`exportSupplierRank()` 的 `catch` 增加：

```php
if (headers_sent()) {
    exit;
}
return json([...]);
```

### 3.3 前端空 if

删除无操作的 Content-Type 空分支；保留 blob + ZIP 基础签名 + JSON/HTML 文本识别；对 `application/json` blob type 增加显式错误 `msg` 解析。

---

## 4. 成功路径临时文件清理方案

1. `createSecureTempFilePath('scsr_')` 生成系统临时目录文件  
2. Writer 保存成功后进入 `outputSupplierRankXlsxFile()`  
3. 打开句柄并注册 `register_shutdown_function`（仅该路径）  
4. 流式输出完成后，在方法内 `finally` 中 `@unlink($tmpFile)`  
5. 再 `exit`，避免 ThinkPHP 后续输出污染  
6. 若因故未 `exit`，外层 `exportSupplierRank()` 的 `finally` 仍会兜底 unlink  

**保证**：正常导出成功后，本次临时 XLSX 文件被删除。

---

## 5. 异常路径临时文件清理方案

| 场景 | 清理方式 |
|---|---|
| 权限/依赖/无数据等早期 `return json`（尚未创建临时文件） | 无需清理 |
| 临时文件已创建但生成空文件 / 构建异常 | 外层 `finally` `@unlink` |
| 可读性检查 / fopen 失败（尚未发下载头） | 抛异常 → 外层 `finally`；可返回 JSON |
| 输出过程中用户中断连接 | 方法内 unlink + shutdown 兜底（仅本路径） |
| 已开始输出后异常 | `headers_sent()` 则 `exit`，不拼 JSON；仍尽量 unlink |

**保证**：不删除系统临时目录中其它文件（仅操作本次 `$tmpFile` 路径）。

---

## 6. 下载响应头调整说明（P2）

| 项 | 修改前 | 修改后 |
|---|---|---|
| Cache-Control | `max-age=0` | `private, no-store, no-cache, must-revalidate, max-age=0` |
| Pragma | `public` | `no-cache` |
| Expires | （无） | `0` |

适用于含供应商/销售额/利润等敏感经营数据的下载响应；仍使用 `attachment` + `Content-Length`，不改变浏览器下载语义。

响应头仅在「文件存在、可读、非空、fopen 成功、缓冲可清理、`headers_sent()===false`」之后发送。

---

## 7. 输出缓冲保护说明（P2）

新增 `clearOutputBuffersSafely()`：

- 最多 32 轮 `ob_end_clean()`  
- 若某轮清理失败且 `ob_get_level()` 未下降 → 立即返回 `false`  
- 无法安全清缓冲时抛异常，**在发送下载头之前失败**，避免死循环与损坏 XLSX  

未改 PHP 全局配置。

---

## 8. 前端响应类型保护说明

保留：HTTP 状态、JSON Content-Type、HTML 登录页识别、非空 Blob、ZIP（`PK\x03\x04`）基础签名、AbortController 超时、`finally` 按钮恢复。

本次最小调整：

- 去掉无操作空 `if`  
- 明确注释：允许正式 XLSX / `application/octet-stream` / `application/zip`；其它类型不直接失败，靠后续校验  
- 强调 ZIP 签名仅为**基础**检查，不把任意 ZIP 当作完整验证过的 XLSX  
- blob type 为 JSON 时优先解析后端 `msg`（无权限、无数据等）  
- 文本兜底识别中放宽业务错误关键字（`导出` / `权限` / `暂无`）

未重构整个导出方法。

---

## 9. 权限查询结构核对结果

`canExportSupplierRank()` 中：

```php
->join(config('database.prefix') . 'auth_group ag', 'a.group_id = ag.group_id', 'left')
->where('a.admin_id', $adminId)
```

与以下现有实现一致：

- `Common.php`（`initialize` / 规则加载）  
- `Liberum.php` 权限判断  

使用 `config('database.prefix')`，兼容不同环境表前缀；节点 ID 仍动态查 `SupplyChain/index`，未写死。

**结论：现有 P2 实现正确，本次不修改权限逻辑，不新增权限节点，不改权限记录。**

---

## 10. 实际测试结果

必须区分静态 / 模拟 / 真实运行。

### 10.1 静态检查

| 项 | 结果 |
|---|---|
| `php -l SupplyChain.php` | **通过**（No syntax errors） |
| 抽取 `index.html` 内 `<script>` 后 `node --check` | **通过** |

### 10.2 模拟测试（系统临时目录独立脚本，未写入业务目录）

| 项 | 结果 |
|---|---|
| 嵌套 `exit` 与外层 `finally` 关系 | **通过观测**：finally **不执行** |
| 成功路径 exit 前 unlink | **通过**：临时文件不存在 |
| 生成/读取失败后 finally 清理 | **通过** |
| shutdown 只删指定临时文件 | **通过**：其它临时文件仍在 |
| 缓冲清理不死循环 | **通过** |
| fopen/预检失败不发下载头 | **通过** |
| 成功流式输出后再删文件，字节完整 | **通过** |
| PhpSpreadsheet 重新读取捕获字节 | **通过**（标题/表头/供应商名/销售额） |
| 失败路径纯 JSON、不与 XLSX 混合 | **通过** |

### 10.3 真实运行测试

| 项 | 结果 |
|---|---|
| 本地登录后真实浏览器下载 | **未执行**（当前无可用已登录浏览器会话；与前阶段一致，待用户验收） |
| 真实权限账号矩阵 | **未执行** |
| 正式大单量导出 | **未执行** |

---

## 11. 未验证项目

- 真实浏览器点击「导出Excel」端到端下载  
- WPS / Microsoft Excel 人工打开验收  
- 代理/网关改写 Content-Type 的线上兼容  
- 用户强制断开下载中途的 OS 级句柄行为（已有 unlink + shutdown，但未做真实断连压测）  
- 不可移除的特殊 output_buffering 运行时配置场景（代码已防护，未在特殊 php.ini 下实测）

---

## 12. Git Diff 范围

```text
application/admin/controller/SupplyChain.php
application/admin/view/supply_chain/index.html
```

工作区另有既有未跟踪报告文件（分析报告 / 前阶段实施报告 / 本修复报告），**无** Service / Common / vendor / 权限库表等越界修改。

**未执行** Git 提交 / 推送 / 正式部署。

相对 HEAD 的 `--stat`（含此前未提交的导出功能整体改动）：

```text
application/admin/controller/SupplyChain.php   | +436
application/admin/view/supply_chain/index.html | +279 / -2
2 files changed, 713 insertions(+), 2 deletions(-)
```

---

## 13. 是否具备本地浏览器验收条件

**具备代码侧验收条件**，建议用户本地登录后验证：

1. 供应商排行模式导出可下载 `.xlsx`，可打开且六列正确  
2. 导出成功后系统临时目录无残留 `scsr_*` 临时文件  
3. 无数据 / 无权限仍提示 JSON `msg`，不会下到坏 Excel  
4. 产品排行、中间产品、右侧联动、筛选排序等原功能无回归  

当前会话**不具备**已登录浏览器自动验收条件；请用户本地完成下载与 Excel 打开验收。

---

## 14. 修复完成声明

P1（exit 前清理、fopen 先于响应头）与 P2（禁缓存、缓冲保护）及前端响应类型最小修复已完成。

**停止执行。等待用户进行本地浏览器及 Excel 文件验收。**  
不得提交 Git，不得推送，不得部署正式服务器。
