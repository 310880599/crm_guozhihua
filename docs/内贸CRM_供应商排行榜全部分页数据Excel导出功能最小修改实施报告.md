# 内贸CRM——供应商排行榜全部分页数据 Excel 导出功能最小修改实施报告

> **报告日期**：2026-12-09  
> **阶段**：第二阶段（实际代码修改 + 可执行测试）  
> **权限方案**：P2（复用供应链分析页面访问权限）  
> **结论先行**：**业务代码已按最小范围落地，具备交付用户本地浏览器 / Excel 验收的条件**。真实浏览器联调、真实权限账号矩阵、正式环境大单量性能耗时尚未在本机完成，须由用户验收补齐。

---

## 1. 本次实施目标

在「供应链管理 → 供应链分析 → 供应商排行」左侧标题右侧增加绿色「导出Excel」按钮。

点击后，按顶部**已生效**筛选与排序条件，导出左侧供应商排行榜**全部分页**聚合结果（`limit=0`），生成可被 Microsoft Excel / WPS 正常打开、编辑、求和、筛选、透视的真正 `.xlsx` 文件。

明确不导出：产品排行、中间产品排行、右侧摘要、顶部汇总卡片、订单明细。

技术决策落实情况：

| 决策 | 落实 |
|---|---|
| P2 权限 | ✅ `canExportSupplierRank()` 动态查 `SupplyChain/index` |
| 方法名 `exportSupplierRank()` | ✅ |
| 不改共用排序算法 | ✅ 未改 Service |
| 不设业务硬上限，禁止静默截断 | ✅；仅拦截 XLSX 格式行上限并明确失败 |
| 复用 PhpSpreadsheet 1.29.11 | ✅ 未改 Composer/vendor |
| 后端 XLSX + fetch Blob | ✅ |
| 不改 Service 统计 | ✅ |
| 不改库表 / 权限数据 | ✅ |
| 不引入新依赖 / Redis / Supervisor | ✅ |

---

## 2. 实际修改文件清单

| 文件 | 操作 | 说明 |
|---|---|---|
| `application/admin/controller/SupplyChain.php` | 修改 | 新增导出接口及私有辅助方法 |
| `application/admin/view/supply_chain/index.html` | 修改 | 导出按钮、状态机、fetch Blob 下载 |
| `内贸CRM_供应商排行榜全部分页数据Excel导出功能最小修改实施报告.md` | 新增 | 本报告 |

**未修改**（抽查确认）：

- `application/admin/service/SupplyChainService.php`
- `application/admin/controller/Common.php`
- `composer.json` / `vendor/`
- 公共 JS/CSS/头尾模板
- MySQL 结构 / 业务数据 / `auth_rule` / `auth_group`

---

## 3. Git Diff 修改范围

```text
application/admin/controller/SupplyChain.php   | +364
application/admin/view/supply_chain/index.html | +265 / -2
2 files changed, 627 insertions(+), 2 deletions(-)
```

工作区另有第一阶段分析报告未跟踪文件（`内贸CRM_供应商排行榜全部分页数据Excel导出功能分析报告.md`），与本次实施无关，未改动其他业务文件。

**未执行** Git 提交 / 推送 / 正式部署。

---

## 4. 导出按钮及界面说明

位置：左栏 `.sc-col-header` 内标题右侧。

```html
<button type="button"
        class="btn btn-success btn-sm"
        id="scExportSupplierExcelBtn"
        style="display:none;">
    <i class="bi bi-file-earmark-excel"></i> 导出Excel
</button>
```

局部样式（仅本页）：

- `.sc-col-left .sc-col-header { align-items: center; }`：标题与按钮垂直居中
- `#scExportSupplierExcelBtn { flex-shrink: 0; white-space: nowrap; }`：避免挤压换行

显隐：`syncExportButtonState()` —— 仅供应商排行模式显示；产品排行模式 `display:none`。

---

## 5. 新增接口及请求方式

| 项 | 值 |
|---|---|
| 控制器 | `app\admin\controller\SupplyChain` |
| 方法 | `exportSupplierRank()`（约 L215） |
| 请求 | **POST** |
| URL 生成 | 前端 `API.exportSupplierRank = '{:url("SupplyChain/exportSupplierRank")}'` |
| 成功 | XLSX 二进制流 |
| 失败 | JSON（`code` + `msg`） |

原 `getSupplierRankData()` **未改**，继续负责分页 JSON。

---

## 6. P2 权限校验的实际实现

入口顺序（`exportSupplierRank`）：

1. `canExportSupplierRank()` —— **先于** `getSupplierRank()` 与 Excel 生成  
2. 依赖检测  
3. `collectCommonParams()` + 强制 `page=1, limit=0`  
4. Service 全量统计  
5. 生成临时 XLSX → 下载响应  

```349:383:application/admin/controller/SupplyChain.php
    private function canExportSupplierRank(): bool
    {
        $adminId = (int)session('aid');
        if ($adminId === 1) {
            return true;
        }
        if ($adminId <= 0) {
            return false;
        }
        // ... 动态查规则 ID，比对 auth_group.rules ...
    }
```

拒绝时返回：

```json
{"code":403,"msg":"您没有供应链分析导出权限。"}
```

严格遵守：

- ❌ 未写死 `auth_rule.id=371`
- ❌ 未仅检查登录
- ❌ 未复制 Client 检查客户导出白名单
- ❌ 未改 `Common.php` / 未新增权限数据
- ❌ 未信任前端传入的用户/角色 ID（仅用 Session `aid`）

节点不存在、权限组为空、查询异常 → **拒绝导出**（不降级放行）。

说明：`Common::initialize()` 对无独立 `auth_rule` 的动作仍可能只校验登录；因此导出方法内主动 P2 校验是必需的。本次**不**扩大修复其他供应链 Ajax 的历史权限问题。

---

## 7. 权限节点动态查询依据

```388:404:application/admin/controller/SupplyChain.php
    private function resolveSupplyChainIndexRuleId(): int
    {
        $hrefCandidates = [
            'SupplyChain/index',
            'supplychain/index',
        ];
        foreach ($hrefCandidates as $href) {
            $ruleId = (int)db('auth_rule')->where('href', $href)->value('id');
            if ($ruleId > 0) {
                return $ruleId;
            }
        }
        return 0;
    }
```

正式库节点 ID 若与本地不同，只要 `href` 与授权规则一致即可工作。

---

## 8. 已生效筛选参数快照设计

前端：

```javascript
function buildSupplierExportParams() {
    return $.extend({}, buildTimeParams(), {
        keyword: state.keyword || '',
        sort_field: state.sortField || 'qty',
        sort_order: state.sortOrder || 'desc'
    });
}
```

- 使用 `state.*` 已生效值，不读未点查询的输入框草稿  
- 不含 `page` / `limit`  
- 不含 `midSort*`、`selectedId`、中间/右侧数据  
- `exportSupplierRankExcel()` 发起时把 `postData` 固定为局部变量快照；之后改筛选不影响已发出请求  

支持排序字段：`qty` / `product_count` / `total_price` / `purchase_price` / `profit`（含升降序）。采购成本可排序但不出现在 Excel 列中。

---

## 9. 全部分页数据获取实现

```php
$params = $this->collectCommonParams();
$params['page'] = 1;
$params['limit'] = 0;
$result = (new SupplyChainService())->getSupplierRank($params);
```

依据 Service `sortAndPaginate()`：仅 `limit > 0` 时 `array_slice`；`limit=0` 返回完整排序列表。

导出行数以 `total` / `list` 为准，**不以**顶部「供应商数」截断；未分类供应商按页面规则导出（名称为空时写「未分类供应商」）。

无数据：

```json
{"code":404,"msg":"当前筛选条件下暂无可导出的数据。"}
```

不生成空白 Excel。

---

## 10. PhpSpreadsheet 实际调用方式

- 组件：`phpoffice/phpspreadsheet` **1.29.11**（`vendor/composer/installed.json`）  
- 类：`\PhpOffice\PhpSpreadsheet\Spreadsheet` + `Writer\Xlsx`  
- 参考风格：`Operator::exportInquirySummary()` / `outputSpreadsheet()`、`Client::exportCheckClientExcel()`  
- **未**执行 `composer require` / `update`，**未**改 vendor  

---

## 11. Excel 六个字段及数值类型

| 列 | 表头 | 写入 | 格式 |
|---|---|---|---|
| A | 排名 | `TYPE_NUMERIC` int 1..N | 右对齐 |
| B | 供应商名称 | `TYPE_STRING` | 左对齐，列宽 28 |
| C | 产品数 | `TYPE_NUMERIC` int | 右对齐 |
| D | 销量 | `TYPE_NUMERIC` float | `#,##0.####` |
| E | 销售额 | `TYPE_NUMERIC` float | `#,##0.00` |
| F | 利润 | `TYPE_NUMERIC` float | `#,##0.00` |

- 工作表名：`供应商排行`  
- 文件名：`供应商排行_YYYYMMDD_HHmmss.xlsx`（服务器 `date()`）  
- 表头加粗 + 浅灰底 + 居中  
- `freezePane('A2')`  
- `setAutoFilter('A1:F最后一行')`  
- 无合计行、无额外列/工作表  
- 金额/销量写原始数值，**不用** `formatMoney()` 字符串  

实现函数：`buildSupplierRankSpreadsheet()`（约 L411）。

---

## 12. 公式注入保护实际实现

```php
$sheet->setCellValueExplicit(
    'B' . $rowIndex,
    $supplierName,
    \PhpOffice\PhpSpreadsheet\Cell\DataType::TYPE_STRING
);
```

- 不额外添加单引号 / 制表符 / 全角前缀  
- 不改变供应商原始名称  

模拟回读验证（见第 23 节）：`=1+1`、`+ABC`、`-ABC`、`@ABC` 均为字符串类型、`isFormula=false`、值与原文一致。

---

## 13. Excel 文件生成与响应处理

安全流程：

1. 内存构建 Spreadsheet  
2. `tempnam(sys_get_temp_dir(), 'scsr_')` 写入临时文件（非 public）  
3. 确认 `filesize > 0` 后再发 header  
4. `fpassthru` 输出  
5. `exit`；`finally` 清理临时文件  

避免「已输出部分 XLSX 后再返回 JSON」。异常统一 JSON：`导出失败，请稍后重试。`（不回传 SQL/路径）。

成功日志字段：`rows / total / stat_ms / build_ms / total_ms / size / peak_mem`。

超出 XLSX 最大行（含表头 > 1048576）→ 明确 JSON 失败，禁止静默截断。

---

## 14. 中文文件名处理

与 Operator 一致的双写：

```text
Content-Disposition: attachment; filename="supplier_rank_YYYYMMDD_HHmmss.xlsx"; filename*=UTF-8''%E4%BE%9B...xlsx
```

前端优先解析 `filename*` UTF-8。

---

## 15. fetch 及 Blob 下载实现

函数：`exportSupplierRankExcel()`（约 L1157）

流程要点：

1. 校验供应商模式 / 左栏就绪 / 有数据 / 未在导出  
2. 参数快照 + 禁用按钮 + layer loading  
3. `fetch` POST，`credentials: 'same-origin'`，`application/x-www-form-urlencoded`（`$.param`）  
4. 区分 JSON / HTML / 非 OK / Blob  
5. ZIP 签名 `PK\x03\x04` 基础校验  
6. `<a download>` + `revokeObjectURL`  
7. `finally` → `state.exporting=false` + `syncExportButtonState()`  

**超时**：`EXPORT_FETCH_TIMEOUT_MS = 120000`（120 秒）  
依据：普通左栏 Ajax 为 30 秒；全量统计 + 生成 XLSX 可能更久，故单独加长，并用 `AbortController` 主动中止。

成功提示文案：`Excel已生成，下载已开始`（不声称已确认写入用户磁盘）。

---

## 16. 导出状态及防重复请求机制

```javascript
state.exporting / state.leftLoading / state.leftReady
```

- `state.exporting === true` 时直接 return，按钮禁用且文案「导出中...」  
- 不占用 `requestSeq.mid`  
- 禁止固定 `setTimeout` 假装成功  

---

## 17. 左栏加载期间的按钮保护

`loadLeftRank()` 开头：

- `leftLoading=true`，`leftReady=false`，同步禁用导出  

仅当 **当前 seq** 成功回调时：

- `leftLoading=false`  
- `leftReady = !isProductMode()`  
- 再 `syncExportButtonState()`  

失败 / 被覆盖的旧请求：不会错误恢复导出按钮。  
无数据：`leftTotal=0` → 按钮禁用；后端仍有无数据防护。

---

## 18. 无数据、无权限、超时和异常处理

| 场景 | 后端 | 前端 |
|---|---|---|
| 无数据 | JSON 404 | 提示文案，不下载 |
| 无权限 | JSON 403 | 提示，不下载 |
| 未登录 HTML | Common 跳转登录页 | 识别 `text/html` / `<html`，不存为 xlsx |
| 超时 | — | AbortError → 超时提示 |
| 生成失败 | JSON 500 | 提示并恢复按钮 |
| 空 Blob / 非 ZIP | — | 拒绝保存 |

---

## 19. 临时资源释放情况

| 资源 | 释放 |
|---|---|
| Spreadsheet | `disconnectWorksheets()` + unset |
| 临时文件 | `exportSupplierRank()` 的 `finally` `@unlink` |
| Object URL | `setTimeout` 内 `revokeObjectURL` + 移除 `<a>` |
| Abort timeout | `finally` 中 `clearTimeout` |

---

## 20. 统计口径不变的代码依据

导出仅调用：

```php
$service->getSupplierRank($params);
```

利润字段取返回的 `profit`（正式分摊），**未**使用 `sub_profit`。  
未改 Service 内审核条件、时间字段、月份逻辑、产品名规范化、supplier_id 分组、未分类规则、keyword 两阶段、销量/销售额/采购成本/利润分摊算法。

---

## 21. 此前中间排序及右侧联动功能保护情况

| 能力 | 保护方式 |
|---|---|
| `midSortField/Order` 及 Draft | 导出不读写 |
| `getMidTopProductsMeta` / `renderRightPane` | 未改 |
| `buildDrillDownParams` / 中间查询重置 | 未改 |
| `requestSeq.left/mid` | 导出独立；仅在 left 加载钩子追加按钮状态 |
| `switchMode` | 仅追加 `leftReady=false` + `syncExportButtonState()` |
| `getSupplierRankData` | 未改 |

未对已有业务函数做整段重构。

---

## 22. 实际运行测试结果

### 22.1 真实浏览器测试

| 状态 | 说明 |
|---|---|
| **尚未测试** | 本阶段未启动本地站点浏览器联调（历史环境曾出现 502；本次禁止为导出功能修复无关全局配置） |

用户需在本地登录 CRM 后完成 A/B/C/E/F/G 组浏览器验收。

### 22.2 真实后端接口联调

| 状态 | 说明 |
|---|---|
| **尚未测试** | 未带 Session 调用 `SupplyChain/exportSupplierRank` 全链路 |

### 22.3 实际 XLSX 生成及回读（模拟数据，非 CRM 业务库）

| 状态 | 结果 |
|---|---|
| **通过** | 独立 PSR-4 加载 PhpSpreadsheet 1.29.11，生成真正 XLSX 并 `IOFactory::load` 回读 |

关键断言：

- `zip_ok=true`（签名 `504b0304`）  
- 工作表名 `供应商排行`  
- `freeze=A2`，`autofilter=A1:F6`  
- 公式注入名称全部 `type=s` 且非公式  
- 负利润 `-12.34`、零利润 `0`、小数销量 `1.5` 正确  
- 中文名称保留  
- 排名列为数值类型 `n`  

说明：CLI PHP 7.4.3 下完整 `vendor/autoload.php` 仍可能触发 think-queue / Console 依赖问题；本次测试采用与第一阶段一致的**非破坏性独立加载**。Web 运行时由 ThinkPHP 引导，与现网 Operator/Client 导出路径一致。

---

## 23. 静态检查和模拟测试结果

| 项 | 结果 |
|---|---|
| `php -l SupplyChain.php` | ✅ No syntax errors |
| Git diff 仅 2 业务文件 | ✅ |
| 代码中无硬编码 371 | ✅ |
| 未复制检查客户导出白名单 | ✅ |
| 未改 Service | ✅ |
| 模拟 XLSX 生成/回读 | ✅ 通过（见上） |
| JS 语法 | 静态审阅通过；**未**在浏览器 Console 实跑 |

---

## 24. 未验证项目及阻塞原因

| 编号 | 项目 | 原因 |
|---|---|---|
| A01–A08 | 浏览器按钮/下载/中文名/WPS | 未做真实浏览器测试 |
| B01–B12 | 全量分页一致性 | 需真实数据 + 接口联调 |
| C01–C15 | 筛选排序矩阵 | 需真实浏览器 |
| D10–D12 等部分 | Excel/WPS 人工操作 | 模拟回读已覆盖类型/冻结/筛选字段；SUM/WPS 需人工 |
| E01–E10 | 权限账号矩阵 | 需多账号 Session；本地 auth_group 是否已授 370/371 需环境核对 |
| F02–F13 等 | 网络/并发/大单量 | 需真实站点 |
| G01–G12 | 回归 | 需浏览器；代码层面未改相关逻辑 |

**禁止虚构**上述未测项为通过。

---

## 25. 性能测试结果或尚未测试的说明

| 项 | 状态 |
|---|---|
| 真实 CRM 全量统计耗时 | **尚未测试** |
| 真实 XLSX 生成耗时 / 文件大小 / 峰值内存 | **尚未测试**（代码已打日志，验收时可查 runtime 日志） |
| 模拟 5 行文件大小 | 实测约 6763 bytes（仅模拟，不可外推正式数据） |

数百～数千供应商同步导出可行性需在正式/准生产数据量下确认。本次未改 `memory_limit` / `max_execution_time` / Nginx。

---

## 26. 本地及正式服务器依赖兼容性检查

| 项 | 本地 |
|---|---|
| PHP CLI | 7.4.3 |
| 扩展 | zip / mbstring / xml* / gd 已存在 |
| PhpSpreadsheet | 1.29.11 已安装 |
| 完整 vendor/autoload CLI | 仍有 think-queue 历史问题（**未**为本需求修复） |
| 正式服务器 | 以现网已能跑 Operator/Client 导出为准；部署前再确认 PhpSpreadsheet 与扩展 |

---

## 27. 已知风险及遗留问题

1. **并列排序次序**：相同排序值时 `usort` 相对顺序可能与页面偶发不一致（已接受，未改算法）。  
2. **导出额外全量统计**：与列表同量级再算一次，大促期多用户并发可能叠乘内存。  
3. **Ajax 历史权限**：其他供应链 JSON 接口仍可能仅登录可访问；本次只加固导出接口。  
4. **本地 auth_group**：第一阶段曾见本地未必已授权 371；无页面权限用户无法导出属预期，但需确认业务账号已正确授权。  
5. **CLI Stringable**：PHP 7.4 CLI 独立加载时需 Stringable polyfill；Web ThinkPHP 路径依赖现网已验证的导出链路。  

---

## 28. 是否具备交付用户本地浏览器验收的条件

**是。**

理由：

- 两个业务文件已按需求落地  
- P2 / 全量 `limit=0` / 真 XLSX / fetch Blob / 状态机均已实现  
- 模拟 XLSX 回读通过  
- 未越界改 Service / 库 / Composer  

待用户验收：真实登录下载、权限矩阵、大分页数据一致性、原功能回归。

---

## 29. 正式服务器预计部署文件清单

1. `application/admin/controller/SupplyChain.php`  
2. `application/admin/view/supply_chain/index.html`  

无需：Composer 安装、SQL、权限数据脚本、Redis、Supervisor、Nginx 变更。

---

## 30. 正式部署前权限及环境检查清单

- [ ] 确认 `auth_rule` 存在 `SupplyChain/index`（或小写等价 href）  
- [ ] 确认业务角色 `auth_group.rules` 已包含该节点（需要导出的账号）  
- [ ] 超管 `aid=1` 可导出  
- [ ] 无页面权限的已登录账号直接 POST 导出接口应 403 JSON  
- [ ] 未登录访问应进登录页，前端不误存为 xlsx  
- [ ] PhpSpreadsheet 类可加载；zip/mbstring/xml 扩展正常  
- [ ] 抽样导出 >50 / >300 条，行数与 `getSupplierRankData` 在 `limit=0` 时的 count 一致  
- [ ] Excel/WPS 打开、SUM、筛选、冻结首行  
- [ ] 公式注入样例供应商名（若有）为文本  
- [ ] 产品排行模式按钮隐藏；中间排序变更不影响导出  
- [ ] 查看日志中 `exportSupplierRank ok` 的耗时与峰值内存是否可接受  
- [ ] 回归：左栏分页、顶部筛选、中间排序、右侧联动、模式切换  

---

## 附录：关键代码锚点

| 功能 | 位置 |
|---|---|
| 导出入口 | `SupplyChain::exportSupplierRank` L215 |
| P2 权限 | `canExportSupplierRank` L349 / `resolveSupplyChainIndexRuleId` L388 |
| 建表 | `buildSupplierRankSpreadsheet` L411 |
| 下载响应 | `outputSupplierRankXlsxFile` L559 |
| 导出按钮 DOM | `index.html` `#scExportSupplierExcelBtn` |
| 参数快照 | `buildSupplierExportParams` L536 |
| 按钮状态 | `syncExportButtonState` L544 |
| fetch 下载 | `exportSupplierRankExcel` L1157 |
| 左栏状态挂钩 | `loadLeftRank` L680 |

---

**实施完成。等待用户审核本报告，并进行真实浏览器与 Excel 文件验收。**
