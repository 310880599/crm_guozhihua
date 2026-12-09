# 内贸CRM——产品排行榜全部分页数据Excel导出功能最小修改实施报告

> **报告日期**：2026-12-09  
> **实施阶段**：第二阶段（最小修改实施与本地非破坏性验证）  
> **功能位置**：供应链管理 → 供应链分析 → 产品排行  
> **修改范围**：严格收敛在 2 个授权业务文件（`application/admin/controller/SupplyChain.php`、`application/admin/view/supply_chain/index.html`），零越界修改。

---

## 一、本次实施目标

在「供应链管理 → 供应链分析」页面中，将已上线的供应商排行全量 Excel 导出能力扩展至「产品排行」模式：

1. 产品排行与供应商排行共用左侧标题栏右上角的同一个绿色「导出Excel」按钮（保留原有 DOM ID `scExportSupplierExcelBtn`）。
2. 新增独立后端接口 `SupplyChain::exportProductRank()`，直接复用 `SupplyChainService::getProductRank()`，服务端强制 `page=1, limit=0` 获取全部分页数据。
3. 严格导出产品排行榜 **5 列**（排名、产品名称、销量、销售额、利润）为真正 `.xlsx` 文件（复用 PhpSpreadsheet 1.29.11），不导出中间排行、右侧详情、顶部汇总卡片、订单明细或产品主档。
4. 完整继承 P2 页面访问权限校验、P1/P2 安全输出与临时文件清理机制，并将两个导出接口的 `shutdown` 临时文件清理注册时机前置至临时文件创建成功之后。
5. 前端共用导出状态 `state.exporting`、固定导出发起时的模式/接口/参数/备用文件名快照，确保模式切换不串内容、不串文件名，并严格保护已上线的供应商排行导出及供应链分析现有全部功能。

---

## 二、实际修改文件清单

| 文件路径 | 操作类型 | 修改摘要 |
|---|---|---|
| `application/admin/controller/SupplyChain.php` | 修改 | 新增 `exportProductRank()`、`buildProductRankSpreadsheet()`；将 `outputSupplierRankXlsxFile()` 通用化为 `outputRankXlsxFile()`；将产品与供应商导出的 `shutdown` 临时文件清理注册前置至 `createSecureTempFilePath()` 之后，移除输出方法内重复注册；增加 `clearstatcache` 与 `fpassthru` 不完整输出日志 |
| `application/admin/view/supply_chain/index.html` | 修改 | 导出按钮取消 `display:none` 并默认带 `disabled`；`API` 新增 `exportProductRank`；`syncExportButtonState()` 取消产品模式隐藏；`loadLeftRank()` 放开产品模式 `state.leftReady = true` 并校验 `reqMode === state.mode`；局部通用化参数/文件名/下载/导出方法并固化发起时快照 |
| `内贸CRM_产品排行榜全部分页数据Excel导出功能最小修改实施报告.md` | 新增 | 本次第二阶段实施报告 |

**未修改清单确认**：`SupplyChainService.php`、`Common.php`、其他控制器与 Service、公共 JS/CSS/头尾模板、`composer.json`、`composer.lock`、`vendor/`、MySQL 表结构与业务数据、`auth_rule`、`auth_group`、Redis、Supervisor、Nginx、PHP 全局配置均未修改。

---

## 三、Git Diff 修改范围

执行 `git status -s` 与 `git diff --stat` 结果：

```text
 M application/admin/controller/SupplyChain.php
 M application/admin/view/supply_chain/index.html
?? 内贸CRM_产品排行榜全部分页数据Excel导出功能分析报告.md
?? 内贸CRM_产品排行榜全部分页数据Excel导出功能最小修改实施报告.md

 application/admin/controller/SupplyChain.php   | 287 +++++++++++++++++++++++--
 application/admin/view/supply_chain/index.html |  63 +++---
 2 files changed, 302 insertions(+), 48 deletions(-)
```

确认业务代码变更仅包含授权的两个文件，未执行 Git 提交、推送、回滚或正式部署。

---

## 四、共用导出按钮实现说明

位置：`application/admin/view/supply_chain/index.html`（L218-L224、L545-L557）。

- 保留原有 DOM ID `scExportSupplierExcelBtn`、绿色样式 `btn btn-success btn-sm`、图标 `<i class="bi bi-file-earmark-excel"></i> 导出Excel`、左侧标题栏右上角位置及 CSS 布局（L112 `#scExportSupplierExcelBtn { flex-shrink: 0; white-space: nowrap; }`）。
- 移除 `style="display:none;"` 并增加初始 `disabled` 属性，防止首屏加载完成前误点击：

```html
<button type="button"
        class="btn btn-success btn-sm"
        id="scExportSupplierExcelBtn"
        disabled>
    <i class="bi bi-file-earmark-excel"></i> 导出Excel
</button>
```

- `syncExportButtonState()` 取消 `var show = !isProductMode()` 隐藏逻辑，统一按 `state.exporting`、`state.leftLoading`、`state.leftReady`、`state.leftTotal > 0` 控制禁用与文案。未新增第二个导出按钮，三栏 `36% / 34% / 30%` 布局与左侧分页区域不受影响。

---

## 五、前端 `leftReady` 限制解除说明

位置：`application/admin/view/supply_chain/index.html` `loadLeftRank()`（L671-L721）。

- 在请求发起时记录 `var seq = ++state.requestSeq.left;` 与 `var reqMode = state.mode;`，立即置 `state.leftLoading = true; state.leftReady = false; syncExportButtonState();`。
- 回调中同时校验 `if (seq !== state.requestSeq.left || reqMode !== state.mode) return null;`，确保旧请求回调或已切换模式的回调无法污染当前状态。
- 仅当最新有效请求、当前模式一致且后端返回 `res && res.code === 0` 时设置 `state.leftReady = true;`，失败分支与网络错误分支均保持 `state.leftReady = false` 并由 `syncExportButtonState()` 统一控制按钮状态。

---

## 六、新增产品导出接口

位置：`application/admin/controller/SupplyChain.php` `exportProductRank()`（L215-L347）。

前端 `API` 常量（`application/admin/view/supply_chain/index.html` L288-L295）同步新增：

```javascript
exportProductRank: '{:url("SupplyChain/exportProductRank")}',
exportSupplierRank: '{:url("SupplyChain/exportSupplierRank")}'
```

`exportProductRank()` 完整执行链路：
1. 调用 `$this->canExportSupplierRank()` 进行 P2 页面访问权限校验（失败返回 403 JSON）。
2. 检查 `\PhpOffice\PhpSpreadsheet\Spreadsheet` 与 `\PhpOffice\PhpSpreadsheet\Writer\Xlsx` 类存在性。
3. 调用 `$this->collectCommonParams()` 收集参数，服务端强制 `$params['page'] = 1; $params['limit'] = 0;`。
4. 调用 `(new SupplyChainService())->getProductRank($params)` 获取完整 `$list` 与 `$total`。
5. 校验无数据（`$total <= 0 || empty($list)` 返回 404 JSON「当前筛选条件下暂无可导出的数据。」）。
6. 校验全量结果完整性（`count($list) !== $total` 记录错误日志并返回 500 JSON，禁止静默漏行）。
7. 校验 XLSX 最大行数上限（`($total + 1) > self::SUPPLIER_RANK_XLSX_MAX_ROWS` 返回 500 JSON）。
8. 调用 `$this->buildProductRankSpreadsheet($list)` 生成 5 列工作表。
9. 调用 `$this->createSecureTempFilePath('scpr_')` 创建系统临时文件并立即注册 `shutdown` 清理。
10. `Writer\Xlsx::save($tmpFile)` 写入文件，在 `try ... finally` 中立即执行 `$spreadsheet->disconnectWorksheets(); unset($spreadsheet, $writer);`。
11. `clearstatcache(true, $tmpFile)` 后校验文件可读且 `filesize > 0`，记录 `[SupplyChain] exportProductRank ok` 运行指标日志。
12. 调用 `$this->outputRankXlsxFile($tmpFile, '产品排行', 'product_rank')` 安全输出并清理。

原有分页与下钻接口 `getProductRankData()`、`getSupplierRankData()`、`getProductSupplierDetailData()`、`getSupplierProducts()` 均未改动。

---

## 七、全量产品排行数据获取实现

位置：`application/admin/controller/SupplyChain.php` `exportProductRank()`（L244-L280）。

```php
$params = $this->collectCommonParams();
// 服务端强制取消分页，导出完整排序结果
$params['page'] = 1;
$params['limit'] = 0;

$statStartedAt = microtime(true);
$service = new SupplyChainService();
$result = $service->getProductRank($params);
```

- 直接复用 `SupplyChainService::getProductRank()` 与 `sortAndPaginate()`（`limit=0` 不执行 `array_slice()`）。
- 以完整 `$result['list']` 和 `$result['total']` 为准，包含「未分类产品」分组（若存在），不以顶部 `summary.product_count` 截断，且通过 `count($list) !== $total` 校验防止不完整结果静默导出。

---

## 八、已生效筛选参数复用

位置：`application/admin/view/supply_chain/index.html` `buildRankExportParams()`（L537-L543）。

```javascript
function buildRankExportParams() {
    return $.extend({}, buildTimeParams(), {
        keyword: state.keyword || '',
        sort_field: state.sortField || 'qty',
        sort_order: state.sortOrder || 'desc'
    });
}
```

- 严格只读取顶部已生效的 `state`（`timebucket`、`at_time`、`month_keys`、`keyword`、`sort_field`、`sort_order`），不读取未点击「查询」的输入框草稿。
- 不传入 `page`、`limit`、当前选中产品/供应商 ID 或中间独立排序参数。
- 产品排行支持顶部全部 4 种排序字段（`qty`、`total_price`、`purchase_price`、`profit`）的升序/降序；供应商排行保留原有 5 种排序字段。

---

## 九、产品 Excel 五列及数值类型

位置：`application/admin/controller/SupplyChain.php` `buildProductRankSpreadsheet(array $list)`（L563-L654）。

严格输出单工作表「产品排行」与 5 列（`A:E`）：

| 列 | 表头 | 数据来源 | 写入类型 | 数字格式 | 对齐 | 列宽 |
|---|---|---|---|---|---|---|
| A | 排名 | `1..N` 连续整数 | `DataType::TYPE_NUMERIC` | 默认整数 | 右对齐 | 8 |
| B | 产品名称 | `product_name`（空值兜底 `SupplyChainService::UNCLASSIFIED_PRODUCT_NAME`） | `DataType::TYPE_STRING` | 文本 | 左对齐 | 30 |
| C | 销量 | `toExportFloat($item['qty'] ?? 0)` | `DataType::TYPE_NUMERIC` | `#,##0.####` | 右对齐 | 14 |
| D | 销售额 | `toExportFloat($item['total_price'] ?? 0)` | `DataType::TYPE_NUMERIC` | `#,##0.00` | 右对齐 | 16 |
| E | 利润 | `toExportFloat($item['profit'] ?? 0)` | `DataType::TYPE_NUMERIC` | `#,##0.00` | 右对齐 | 16 |

不输出产品 ID、供应商名称、供应商数量、采购成本、订单明细、汇总卡片、合计行或额外工作表。

---

## 十、产品名称公式注入及前导零保护

位置：`application/admin/controller/SupplyChain.php` `buildProductRankSpreadsheet()`（L591-L610）。

```php
$productName = trim((string)($item['product_name'] ?? ''));
if ($productName === '') {
    $productName = SupplyChainService::UNCLASSIFIED_PRODUCT_NAME;
}
...
$sheet->setCellValueExplicit(
    'B' . $rowIndex,
    $productName,
    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
);
```

使用 `DataType::TYPE_STRING` 显式写入，使 `=1+1`、`+ABC`、`-ABC`、`@ABC` 均以纯文本保存不被 Excel/WPS 当作公式执行，使 `00123` 保留完整前导零，且不附加多余单引号或制表符。

---

## 十一、Excel 基础样式及文件名

- **样式**（L577-L652）：`A1:E1` 表头加粗、浅灰底 `#F2F2F2`、水平与垂直居中；冻结首行 `$sheet->freezePane('A2')`；自动筛选 `$sheet->setAutoFilter('A1:E' . $lastDataRow)`；未混用供应商 6 列（`A1:F`）的范围。
- **文件名**（`outputRankXlsxFile()` L846-L850）：单次 `$timestamp = date('Ymd_His')` 生成，产品排行中文名 `产品排行_YYYYMMDD_HHmmss.xlsx`、ASCII 备用名 `product_rank_YYYYMMDD_HHmmss.xlsx`；供应商排行保持 `供应商排行_YYYYMMDD_HHmmss.xlsx` 与 `supplier_rank_YYYYMMDD_HHmmss.xlsx`。

---

## 十二、P2 权限复用

位置：`application/admin/controller/SupplyChain.php` `exportProductRank()`（L221-L227）、`canExportSupplierRank()`（L501-L535）、`resolveSupplyChainIndexRuleId()`（L540-L555）。

- 直接复用 `canExportSupplierRank()` 与 `resolveSupplyChainIndexRuleId()`，在全量统计与建表之前校验 `SupplyChain/index` 页面访问权限。
- 超级管理员 `aid=1` 允许；拥有 `SupplyChain/index` 权限的账号允许；未登录、无权限、节点缺失或权限数据异常均返回 403 JSON 拒绝。未写死节点 ID，未修改 `Common.php` 或权限表。

---

## 十三、前端下载机制通用化

位置：`application/admin/view/supply_chain/index.html`（L1090-L1292）。

- 将原有私有函数局部通用化为：`buildRankExportParams()`、`buildRankExportFallbackName(mode)`、`parseRankExportFilename(disposition, fallbackName)`、`triggerRankExcelDownload(blob, filename)`、`exportRankExcel()`。
- 完整复用原有单套下载链路：`fetch POST`、`credentials: 'same-origin'`、120 秒 `AbortController` 超时保护、HTTP 状态检查、JSON 业务错误识别、HTML 登录页识别、非空 Blob 检查、ZIP `PK\x03\x04` 基础签名检查（仅作为基础检查，非完整 XLSX 格式校验）、`Content-Disposition` 文件名解析、Object URL 创建与释放、`a` 标签下载及 `finally` 状态恢复。
- 未复制第二套下载代码。

---

## 十四、导出模式和参数快照

位置：`application/admin/view/supply_chain/index.html` `exportRankExcel()`（L1150-L1172）。

```javascript
var exportMode = state.mode;
if (exportMode !== 'product' && exportMode !== 'supplier') {
    layer.msg('当前排行模式无效，无法导出', {icon: 2});
    return;
}
...
var exportUrl = exportMode === 'product'
    ? API.exportProductRank
    : API.exportSupplierRank;
var postData = buildRankExportParams();
var fallbackName = buildRankExportFallbackName(exportMode);
```

- 入口严格校验 `exportMode` 必须为 `'product'` 或 `'supplier'`，拒绝未知模式错误降级。
- 发起瞬间固化 `exportMode`、`exportUrl`、`postData`、`fallbackName`，后续模式切换或筛选条件变更不影响已发出的导出请求。

---

## 十五、两种模式共用导出状态

位置：`application/admin/view/supply_chain/index.html`（L545-L557、L1175-L1176、L1287-L1290）。

- 产品排行与供应商排行共用页面级状态 `state.exporting`（同一页面同一时刻仅允许 1 个进行中的导出任务；非服务端跨用户分布式锁）。
- 导出期间无论停留在原模式还是切换至另一模式，`syncExportButtonState()` 优先判断 `state.exporting`，持续禁用按钮并显示「导出中...」。
- 导出结束进入 `finally` 后置 `state.exporting = false; syncExportButtonState();`，严格依据当前页面最新的 `state.leftLoading`、`state.leftReady`、`state.leftTotal` 重新计算按钮可用性，不直接写 `disabled = false`。

---

## 十六、模式切换期间的文件名保护

位置：`application/admin/view/supply_chain/index.html`（L1171、L1272-L1273）。

- `parseRankExportFilename(result.disposition, fallbackName)` 传入的是发起时固化的快照 `fallbackName`。
- 即使下载完成时用户已切换至另一模式，响应头解析正常时使用服务端对应接口返回的 `Content-Disposition` 文件名，解析失败或缺失响应头时使用发起时固定的 `fallbackName`，杜绝产品内容命名为供应商或供应商内容命名为产品。

---

## 十七、后端安全文件输出方法通用化

位置：`application/admin/controller/SupplyChain.php` `outputRankXlsxFile()`（L811-L883）。

```php
private function outputRankXlsxFile(string $tmpFile, string $cnPrefix, string $asciiPrefix): void
```

- 产品排行调用：`$this->outputRankXlsxFile($tmpFile, '产品排行', 'product_rank');`（L328）。
- 供应商排行调用：`$this->outputRankXlsxFile($tmpFile, '供应商排行', 'supplier_rank');`（L454）。
- 文件名前缀均由服务端固定常量传入，不接受任何前端文件名或路径参数；时间戳由单次 `date('Ymd_His')` 生成，消除跨秒边界中文名与 ASCII 名时间戳不一致的隐患。

---

## 十八、shutdown 清理前置实现

位置：`application/admin/controller/SupplyChain.php`：
- `exportProductRank()` L294：`$this->registerSupplierRankTempFileCleanup($tmpFile);`（紧跟 `createSecureTempFilePath('scpr_')` 成功后）。
- `exportSupplierRank()` L420：`$this->registerSupplierRankTempFileCleanup($tmpFile);`（紧跟 `createSecureTempFilePath('scsr_')` 成功后）。
- `outputRankXlsxFile()`：移除了原 L583 处的重复注册调用，避免同一临时文件被重复注册 shutdown 回调。

两个导出接口均已满足：创建临时文件 → 确认创建成功 → 立即注册本次临时文件 shutdown 清理 → `Writer::save()` → 文件检查 → 安全输出 → 主动删除 → `exit`。注：shutdown 属尽力清理机制，不能保证操作系统强制强杀进程或断电等极端场景必然执行。

---

## 十九、产品及供应商临时文件清理验证

- **临时文件前缀**：产品排行使用 `scpr_`，供应商排行保持 `scsr_`，均创建在 `sys_get_temp_dir()`（非 Web 公开目录）。
- **清理路径**：
  1. 正常输出：`outputRankXlsxFile()` 内 `finally` 在 `exit` 前关闭句柄并 `@unlink($tmpFile)`；若 `@unlink` 失败且文件仍存在则记录 warning 日志。
  2. 异常路径：`exportProductRank()` / `exportSupplierRank()` 外层 `finally` 删除残留的空文件或半成品文件。
  3. 提前终止/中断连接：前置注册的 `registerSupplierRankTempFileCleanup($tmpFile)` 仅删除本次 `$tmpFile` 路径，不触碰其他请求创建的临时文件。
- **独立 PHP CLI 子进程验证**：已通过模拟注册 shutdown 后立即 `exit(0)` 的测试，目标 `scpr_*` 文件被自动删除，同目录其他 `scpr_*` 文件完整保留。

---

## 二十、P1/P2 安全机制保护情况

`outputRankXlsxFile()` 完整继承此前 P1/P2 修复后的全部安全防护：
1. `clearstatcache(true, $tmpFile)` + `is_file` + `is_readable` + `filesize > 0` 检查。
2. 先成功 `@fopen($tmpFile, 'rb')` 再发送响应头。
3. `clearOutputBuffersSafely()` 有限轮次输出缓冲清理 + `headers_sent()` 检查。
4. 禁缓存响应头：`Cache-Control: private, no-store, no-cache, must-revalidate, max-age=0`、`Pragma: no-cache`、`Expires: 0`。
5. `fpassthru($fp)` 监控返回字节数，失败或不完整时记录错误日志且不向响应流拼接任何其他文本。
6. `fclose($fp)` 与 `@unlink($tmpFile)` 位于 `exit` 之前执行；外层 `catch` 在 `headers_sent()` 时直接 `exit` 不输出 JSON。

---

## 二十一、产品统计口径不变的代码依据

- `application/admin/service/SupplyChainService.php` **零修改**。
- `exportProductRank()`（L248-L250）唯一统计入口为 `(new SupplyChainService())->getProductRank($params)`，100% 沿用 `o.check_status = 2`、`o.order_time`、`month_keys > at_time > timebucket` 优先级、`oi.product_name LIKE` 关键字筛选、`trim` 名称规范化、未分类产品归组、`allocateProfitToRows()` 正式利润分摊及 `sortAndPaginate()` 现有排序行为。

---

## 二十二、原供应商导出功能回归情况

- `exportSupplierRank()` 保留原有接口地址、P2 权限校验、`getSupplierRank($params)` 全量调用、`buildSupplierRankSpreadsheet()` 6 列建表逻辑（零修改）、工作表名「供应商排行」、中文/ASCII 文件名规则、临时文件前缀 `scsr_`。
- 仅做了两项批准的微调：shutdown 清理注册前置至临时文件创建后、输出方法改调共用 `outputRankXlsxFile($tmpFile, '供应商排行', 'supplier_rank')`。
- 已通过独立 PHP 脚本对 `buildSupplierRankSpreadsheet()` 生成与 `IOFactory::load()` 回读进行回归验证（6 列 `A:F`、表名、冻结首行、自动筛选 `A1:F3` 均正常）。

---

## 二十三、实际测试结果

严格区分测试真实性类别：

| 测试类别 | 测试项 | 结果 | 实测详情 |
|---|---|---|---|
| 静态代码检查 | `php -l application/admin/controller/SupplyChain.php` | **通过** | `No syntax errors detected` |
| 静态代码检查 | `index.html` `<script>` 块 JS 语法检查（Node `new Function`） | **通过** | `JS syntax OK, length=48211` |
| 静态代码检查 | 跨文件/范围核查（`git status -s`、`git diff --stat`） | **通过** | 仅修改 2 个授权业务文件，无残留测试脚本 |
| 实际 XLSX 生成及回读测试（模拟数据） | 产品 5 列建表 + `Writer\Xlsx` 写入 + ZIP 签名 + `IOFactory::load` 回读（6 行含特殊字符） | **通过** | 文件 `6965` 字节；表名「产品排行」；列数 `A:E`；`=1+1`/`+ABC`/`-ABC`/`@ABC`/`00123`/空名→`未分类产品` 均为 `TYPE_STRING` 且原值无损；小数销量 `12.3456`、零利润 `0`、负利润 `-88.55` 均为 `TYPE_NUMERIC`；数字格式 `#,##0.####` 与 `#,##0.00`、冻结 `A2`、筛选 `A1:E7` 全部一致 |
| 实际 XLSX 生成及回读测试（模拟数据） | 574 行产品规模建表写入与回读（模拟 12 页全量规模） | **通过** | 文件 `27804` 字节；575 行（含表头）；列 `A:E`；末行排名 574；筛选 `A1:E575`；生成耗时 `994 ms`，CLI 峰值内存 `12,582,912` 字节（约 12 MB） |
| 实际 XLSX 生成及回读测试（模拟数据） | 供应商 6 列建表回归 + `IOFactory::load` 回读 | **通过** | 表名「供应商排行」；列 `A:F`；冻结 `A2`；筛选 `A1:F3` 全部正常 |
| 模拟子进程测试 | shutdown 清理前置（注册后立即 `exit(0)`） | **通过** | 目标 `scpr_*` 文件被自动删除（`Exists=False`），另一未注册临时文件保留（`Exists=True`） |
| 真实浏览器端到端测试 | A~H 组浏览器交互、真实下载、Excel/WPS 打开、模式切换并发 | **尚未测试** | 需在已启动的本地 Web 服务及已登录浏览器环境中验收 |
| 真实后端 + 真实业务库测试 | 真实订单数据统计导出、多账号 P2 权限矩阵、真实 HTTP 流输出 | **尚未测试** | 未连接真实已登录 Web 会话与真实数据库执行 HTTP 请求 |

---

## 二十四、静态检查及模拟测试结果

- **已通过项（静态检查 / 模拟数据 + 真实 PhpSpreadsheet 读写）**：D01~D09、D11~D15、G01~G03、G08~G09、H01~H02、H14~H16。
- **独立测试脚本清理**：验证脚本均创建在系统 `$env:TEMP` 目录并在 `finally` 中自动删除，正式业务目录零残留。

---

## 二十五、尚未验证事项及阻塞原因

以下事项在当前 CLI 环境中**尚未验证**（阻塞原因：未启动/未登录本地 Web CRM 会话，且禁止修改真实业务数据构造测试账号）：

1. **真实浏览器下载与 UI 验收（A01~A08）**：按钮渲染与三栏对齐、Excel/WPS 桌面软件真实打开、SUM 求和与透视表交互（D10）。
2. **真实全部分页与筛选排序一致性（B01~B11、C01~C14）**：含 574 条真实产品在不同分页导出一致性、8 种排序组合、各时间筛选及关键字匹配与页面数值核对。
3. **真实多账号 P2 权限矩阵与网络异常（E01~E13）**：超管、有权限普通账号、无权限普通账号、未登录账号的真实 HTTP 请求响应，以及真实网络断开/120 秒超时恢复。
4. **真实浏览器模式切换与并发交互（F01~F10）**：导出期间切换模式、快速连点、左栏加载中禁用与完成恢复。
5. **真实 Web 进程下正常/异常导出临时文件清理（G04~G07、G10）** 及 **供应链分析全模块浏览器回归（H03~H13）**。

---

## 二十六、性能测试结果或尚未验证说明

- **真实业务库导出性能（`stat_ms`、`build_ms`、`total_ms`、`size`、`peak_mem`）**：**尚未验证**（不得虚构生产/真实库性能数据）。
- **本地模拟 574 行建表参考数据（不含 DB 统计）**：本地 PHP 7.4.3 CLI 生成 574 行 5 列 XLSX 耗时 `994 ms`，文件大小 `27,804` 字节，峰值内存约 `12 MB`。
- 本地验收时可在 ThinkPHP 运行日志中检索 `[SupplyChain] exportProductRank ok` 查看真实业务库指标。

---

## 二十七、已知风险及遗留问题

1. **并列排序次序**：与供应商排行一致，排序字段值相同时 `usort` 相对顺序可能偶发差异（沿用现有共用排序算法，本次未修改）。
2. **页面级防重限制**：`state.exporting` 为当前浏览器标签页级别的防重复机制，非服务端跨用户或跨标签页互斥锁；前端 120 秒超时中断连接后，不能保证服务端 PHP 统计任务必然立即终止。
3. **shutdown 极端场景限制**：`register_shutdown_function` 属于尽力清理机制，极端操作系统强杀或断电场景无法保证必然执行。

---

## 二十八、是否具备交付用户本地浏览器验收的条件

**具备。**

修改严格收敛在授权的 2 个业务文件内，PHP 与 JS 语法检查、真实 PhpSpreadsheet 5 列/6 列建表与 `IOFactory::load` 回读、公式注入与前导零保护、shutdown 前置清理验证均已通过，代码整洁可审阅，可直接进入本地浏览器与 Excel/WPS 验收。

---

## 二十九、正式服务器预计部署文件清单

审核并完成本地浏览器验收后，正式服务器仅需覆盖部署以下 **2 个文件**（无需执行 SQL、Composer 或权限变更）：

1. `application/admin/controller/SupplyChain.php`
2. `application/admin/view/supply_chain/index.html`
