# 内贸CRM_客户详情跟进内容换行显示最小修复实施报告

## 1. 问题根本原因

客户详情页「客户跟进记录」表格中，跟进内容单元格使用了：

```css
white-space: normal;
```

`white-space: normal` 会折叠原始文本中的换行符（`\n` / `\r\n`），导致业务员手动回车换行后的多行内容被合并成一段显示。

对比：待审核订单页「全部跟进」弹窗中，跟进内容容器 `.af-reply-msg-cell` 使用的是 `white-space: pre-wrap`，因此同一批数据在「全部跟进」中可正常保留手动换行。

数据链路本身正常：接口返回的 `reply_msg` 保留原始换行；前端 `escapeFollowText()` 仅做 HTML 转义，不会去掉中间换行符。问题仅出现在客户详情页跟进内容单元格的 CSS 空白符处理上。

## 2. 实际代码执行链路

1. **入口**：`application/admin/view/order/pendingindex.html`  
   点击客户名称（`.client-detail`）→ `layer.open` → `Client/details?id=...`

2. **页面渲染**：`Client::details()`（`application/admin/controller/Client.php`）  
   → `return $this->fetch('client/details');`  
   → 模板：`application/admin/view/client/details.html`

3. **跟进列表数据**：页面 JS `renderClientFollowTable()`  
   → POST `Client/getClientCommentsPage`  
   → 查询 `crm_comment`，字段含 `com.*`（含 `reply_msg`）  
   → 未对 `reply_msg` 做去换行处理，原样 JSON 返回

4. **单元格渲染**：  
   `templet` 中 `escapeFollowText(txt)` 转义后包入  
   `<div class="client-follow-reply-cell">...</div>`  
   → 由页面内 CSS 控制换行展示

## 3. 修改文件及具体行号

| 文件 | 行号 | 变更 |
|------|------|------|
| `application/admin/view/client/details.html` | 第 302 行 | `white-space: normal;` → `white-space: pre-wrap;` |

## 4. 修改前后代码对比

**修改前：**

```css
.client-follow-card td[data-field="reply_msg"] .layui-table-cell,
.client-follow-card .client-follow-reply-cell {
    white-space: normal;
    height: auto;
    line-height: 20px;
    overflow: visible;
    text-overflow: clip;
    word-break: break-word;
}
```

**修改后：**

```css
.client-follow-card td[data-field="reply_msg"] .layui-table-cell,
.client-follow-card .client-follow-reply-cell {
    white-space: pre-wrap;
    height: auto;
    line-height: 20px;
    overflow: visible;
    text-overflow: clip;
    word-break: break-word;
}
```

说明：

- `pre-wrap`：保留手动换行与连续空行，同时允许超长文本按容器宽度自动换行。
- 原有 `height: auto`、`overflow: visible`、`word-break: break-word` 保持不变，用于行高自适应与防横向溢出。
- `escapeFollowText()` 未改动，用户输入仍经 HTML 转义后输出。

## 5. 实际修改文件数量和代码行数

- **修改文件数**：1
- **变更代码行数**：1（仅 `white-space` 属性值）
- **新增/删除文件**：无

## 6. 是否涉及 PHP 后端或数据库修改

| 项 | 是否修改 |
|----|----------|
| PHP 控制器 / Service / Model | 否 |
| 跟进保存逻辑 | 否 |
| `getClientCommentsPage` 接口 | 否 |
| 数据库结构 / 历史数据 | 否 |
| 公共全部跟进弹窗 / 全局 CSS / Layui 源码 | 否 |

核实结论（未改后端，仅确认）：

- `getClientCommentsPage` 返回 `com.*`，`reply_msg` 保留原始换行。
- `escapeFollowText()` 使用 `layui.util.escape` 或 `& < > "` 替换，**不删除**文本中间真实换行符。

## 7. 测试结果及待人工验证项目

### 静态核实（已完成）

| 核实项 | 结果 |
|--------|------|
| 待审核订单点客户名打开 `Client/details` | 通过（`pendingindex.html` → `Client/details`） |
| `getClientCommentsPage` 保留 `reply_msg` 换行 | 通过（原样 `com.*`，无去换行） |
| `escapeFollowText()` 保留中间换行 | 通过（仅 HTML 转义） |
| CSS `white-space: normal` 为根因 | 通过（与全部跟进 `pre-wrap` 对照） |
| 同页其他 CSS 是否覆盖跟进内容 | 通过（跟进区无更高优先级覆盖；第 375 行 `nowrap` 仅用于手机职位标签） |
| 行高自适应相关样式已存在 | 通过（`height: auto` + `overflow: visible`） |

### 浏览器端到端验收（待人工验证）

本地尝试打开 `http://127.0.0.1/guoneizuixinone/final-version-of-crm/admin.php` 返回 **403 Forbidden（phpstudy）**，当前环境无可用登录态与业务菜单访问路径，**不得标记为浏览器测试通过**。

请人工按下列场景验收：

1. 单行跟进内容正常显示  
2. 四行跟进内容保留四行手动换行  
3. 连续回车产生的空行正常显示  
4. 超长文本自动换行，无横向溢出  
5. 手动换行与自动换行同时生效  
6. 表格行高随内容增高，无截断/遮挡/重叠  
7. 历史多行跟进无需重新保存即可正确显示  
8. 客户历史成交订单表格不受影响  
9. 全部跟进弹窗原有功能不受影响  
10. HTML 特殊字符正常转义显示，无 XSS  
11. 客户详情折叠/展开、分页、弹窗缩放正常  
12. 其他菜单进入同一客户详情时换行同样正常  

## 8. 对其他客户详情入口的影响

客户详情统一走 `Client/details` → `client/details.html`。凡通过该模板打开的入口（待审核订单、成交客户、个人客户、联合跟进客户等）都会同步获得本次换行修复。

影响范围仅限该页「客户跟进记录」表格中 `reply_msg` / `.client-follow-reply-cell` 的空白符处理；历史成交订单表及其他字段布局不受影响。

## 9. 风险评估

| 风险 | 评估 |
|------|------|
| XSS | 低。仍走 `escapeFollowText()`，未改为裸输出 |
| 布局溢出 | 低。`pre-wrap` + 原有 `word-break: break-word` 允许自动换行 |
| 行高不足 | 低～中。页面已设 `height: auto` / `overflow: visible`；若个别 Layui 版本仍固定行高，再做**仅限本页跟进表**的补充 CSS（本次未扩大修改） |
| 影响全部跟进/其他列表 | 无。未改公共组件与全局样式 |
| 数据一致性 | 无。未改库与历史数据 |

## 10. 是否具备本地人工验收条件

- **代码修改**：已完成，可直接刷新客户详情页验证。  
- **完整业务路径验收**：当前本机 `127.0.0.1` 访问该站点返回 403，需在 phpstudy 正确站点/域名配置下登录后台后人工验收。  
- **建议验收路径**：业绩订单 → 待审核订单 → 写多行跟进并保存 → 全部跟进确认换行正常 → 点客户名打开客户详情 → 核对「客户跟进记录」换行与行高。

---

**结论**：本次坚持最小修改，仅将客户详情跟进内容 CSS 的 `white-space` 从 `normal` 改为 `pre-wrap`（1 个文件、1 行），与「全部跟进」已验证有效的展示策略对齐；未改 PHP、数据库及公共组件。浏览器端到端验收标记为**待人工验证**。
