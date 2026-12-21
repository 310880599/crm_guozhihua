# 内贸CRM电话号码脱敏格式不一致问题最小修复与回归测试报告

> 报告生成时间：2026-12-18  
> 实施阶段：第二阶段（方案 B 最小修改 + 专项与历史回归测试 + 只读数据一致性核对）  
> 执行范围：仅修改 1 个业务文件（`application/admin/service/PhonePrivacyService.php`），未执行 Git 提交/推送/部署，未修改数据库/Redis/Worker/原有权限体系及历史报告

---

## 一、项目环境及 Git 状态

| 核对项 | 实际结果 |
|---|---|
| 实际工作区路径 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm` |
| 项目确认 | 河南豫工机械内贸版 CRM（ThinkPHP 5.1 + PHP 7.4.3nts + MySQL + Redis + Layui + jQuery） |
| Git 分支 | `master` |
| Git HEAD | `66ea3181b6d6f0eb210b35a2002524e4c59e3c71` |
| 本地数据库 | `crmneimao`（`127.0.0.1`） |
| PHP 实际执行版本 | `F:\phpstudy_pro\Extensions\php\php7.4.3nts\php.exe`（PHP 7.4.3） |
| 原脱敏 1 个新增业务文件 | 完整保留：`application/admin/service/PhonePrivacyService.php` |
| 原脱敏 19 个修改业务文件 | 完整保留且本次零改动（`git status --short` 确认 19 个 `M` 文件完整存在） |
| 原 5 份分析及实施报告 | 完整保留，未修改或覆盖 |
| 第一阶段专项分析报告 | 完整保留：`内贸CRM_电话号码脱敏格式不一致问题专项分析报告.md` |
| 人工验收手册及 Excel 记录表 | 完整保留：`内贸CRM_电话号码脱敏真实登录态人工验收操作手册.md`、`内贸CRM_电话号码脱敏真实登录态人工验收记录表.xlsx`（未修改任何验收状态） |
| Git 提交/推送/部署 | 未执行（等待用户审核并在本地浏览器完成真实登录态回归验收） |

---

## 二、第一阶段分析报告核对

修改前已完整读取 `内贸CRM_电话号码脱敏格式不一致问题专项分析报告.md` 全部 17 个章节，并逐项复核：

1. 根因确认：`PhonePrivacyService.php` 中 `maskPhone()`、`looksLikePhoneToken()`、`maskPurePhoneSegment()` 的正则表达式强制限制 11 位号码首位必须为 `1`（`^1\d{10}$`），导致非 `1` 开头的 11 位纯数字号码落入 `SAFE_MASK`（11 个星号）。
2. 数据现状核对：本地 `crm_contacts` 存在 131 条、`crm_client_order` 存在 58 条非 `1` 开头的 11 位纯数字号码；原始电话号码含星号记录数均为 `0`。
3. 方案确认：用户已正式确认采用**方案 B**（统一修改 `PhonePrivacyService.php` 相关方法，仅修改 1 个业务文件），并正式确认第一阶段 T16b（`484 1234 6151`）与 T17b（`484-1234-6151`）继续保持原有 11 个星号安全兜底。
4. 修改前基线留存：
   - 修改前 `PhonePrivacyService.php` SHA256：`8C7FE105B55DE64C7F7DA2A02F0C0DD68D786DB3EC7975531007B9B6C93A27CC`
   - 修改前完整基线副本：`runtime/phone_privacy_service_mask_format_baseline.php.bak`
   - 修改后 `PhonePrivacyService.php` SHA256：`4A9BC711200BF5FC8907B1417C26FBC85213ED14F36AF0F1F78F02DB7158F5D9`

---

## 三、用户最终确认的脱敏规则

1. **任意 11 位纯数字电话号码**（无完整查看权限时）：
   - 第 1 至 3 位数字原样保留；
   - 第 4 至 7 位数字替换为 `****`（4 个星号）；
   - 第 8 至 11 位数字原样保留；
   - 脱敏后总长度仍为 11 位；
   - 不限制首位数字（0–9 均可），不限制中国大陆运营商号段，保留前导 `0`（纯字符串 `substr()` 处理，严禁转整型）。
2. **正式确认的两个边界（T16b / T17b）**：
   - `484 1234 6151`（非 1 开头带空格）：保持原有 `***********`（11 个星号安全兜底）。
   - `484-1234-6151`（非 1 开头带横杠）：保持原有 `***********`（11 个星号安全兜底）。
3. **保持原有规则及安全兜底不变的场景**：
   - `NULL`、空字符串、纯空白、10 位/12 位/13 位及以上非 11 位号码、座机、国际号码、带区号号码、原有带空格/横杠/`+86` 的 1 开头标准手机号、已脱敏号码、已全星号号码、异常字符号码。
4. **适用范围边界**：仅针对结构化电话号码字段及其中明确的电话号码片段，不修改电话号码合法性校验规则，不扩大自由文本 `replacePhoneTokens()` 对普通 11 位数字的识别范围。

---

## 四、实际修改文件及修改范围

| 类别 | 数量 | 文件完整路径 |
|---|---|---|
| 本次新增业务文件 | 0 | 无 |
| 本次修改业务文件 | **1** | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\application\admin\service\PhonePrivacyService.php` |
| 其他 19 个历史修改业务文件 | 0（未改动） | 完整保留 |
| 新增专项测试脚本 | 1 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\runtime\phone_privacy_mask_format_test.php` |
| 新增专项测试结果 | 1 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\runtime\phone_privacy_mask_format_test_result.json` |
| 新增辅助基线与回归结果文件 | 6 | `runtime/phone_privacy_service_mask_format_baseline.php.bak`、`runtime/phone_privacy_mask_format_db_before.json`、`runtime/phone_privacy_mask_format_db_after.json`、`runtime/phone_privacy_mask_format_reg_62_result.json`、`runtime/phone_privacy_mask_format_reg_41_result.json`、`runtime/phone_privacy_mask_format_reg_14_result.json` |
| 新增第二阶段实施报告 | 1 | `F:\phpstudy_pro\WWW\guoneizuixinone\final-version-of-crm\内贸CRM_电话号码脱敏格式不一致问题最小修复与回归测试报告.md` |

---

## 五、修改前后代码差异

基于修改前基线文件 `runtime/phone_privacy_service_mask_format_baseline.php.bak` 与修改后 `application/admin/service/PhonePrivacyService.php` 执行 `git diff --no-index` 的完整差异如下：

```diff
--- a/runtime/phone_privacy_service_mask_format_baseline.php.bak
+++ b/application/admin/service/PhonePrivacyService.php
@@ -249,6 +249,10 @@ class PhonePrivacyService
             return $raw;
         }
 
+        if (preg_match('/\A[0-9]{11}\z/', $trimmed)) {
+            return substr($trimmed, 0, 3) . '****' . substr($trimmed, 7, 4);
+        }
+
         $digits = preg_replace('/\D+/', '', $trimmed);
         if ($digits === null) {
             $digits = '';
@@ -347,24 +351,31 @@ class PhonePrivacyService
 
         // 3) 号码（含格式化/多号/已脱敏/固话）+ 分隔符 + 职位说明（非纯数字）
         //    左侧贪婪匹配号码字符，保证 138-1234-5689-经理 / +86 138 1234 5689-经理 正确切分；
-        //    右侧再做一次结构化号码替换，防止右侧夹带第二个真实号码。
+        //    右侧再做一次结构化号码替换，防止右侧夹带第二个真实号码或异常数字片段。
         if (preg_match('/^([\d\+\-\s\(\)\*]+)(-|：|:|\s+)(\D.*)$/u', $core, $m)) {
             $leftMasked = self::maskPurePhoneSegment($m[1]);
-            $rightMasked = self::replacePhoneTokens($m[3]);
+            $rightMasked = self::replaceStructuredPhoneTokens($m[3]);
+            if (self::hasUnmaskedLongDigits($rightMasked)) {
+                return $leadWs . self::SAFE_MASK . $trailWs;
+            }
             return $leadWs . $leftMasked . $m[2] . $rightMasked . $trailWs;
         }
 
         // 4) 异常字母数字混合号码 + 分隔符 + 职位说明，如 12345abc-财务
         if (preg_match('/^([^\-:：\s]*\d[^\-:：\s]*)(-|：|:|\s+)(\D.*)$/u', $core, $m)) {
             $leftMasked = self::maskPhone($m[1]);
-            $rightMasked = self::replacePhoneTokens($m[3]);
+            $rightMasked = self::replaceStructuredPhoneTokens($m[3]);
+            if (self::hasUnmaskedLongDigits($rightMasked)) {
+                return $leadWs . self::SAFE_MASK . $trailWs;
+            }
             return $leadWs . $leftMasked . $m[2] . $rightMasked . $trailWs;
         }
 
-        // 5) 其余含数字的非标准号码文本（如 12345abc）：禁止回传原文，统一安全掩码
+        // 5) 其余含数字的结构化号码与职位混合文本（如 48412346151（老板） / 0371-12345678（财务））：
+        //    在结构化字段范围内识别并脱敏明确号码；若无法识别或仍残留长数字则统一安全掩码。
         if (preg_match('/\d/', $core)) {
-            $replaced = self::replacePhoneTokens($core);
-            if ($replaced !== $core && !self::hasUnmaskedLongDigits($replaced)) {
+            $replaced = self::replaceStructuredPhoneTokens($core);
+            if (($replaced !== $core || self::containsMaskedToken($core)) && !self::hasUnmaskedLongDigits($replaced)) {
                 return $leadWs . $replaced . $trailWs;
             }
             return $leadWs . self::SAFE_MASK . $trailWs;
@@ -887,12 +898,15 @@ class PhonePrivacyService
         return array_keys($row) === range(0, count($row) - 1);
     }
 
-    private static function looksLikePhoneToken($text)
+    private static function looksLikePhoneToken($text, $allowAny11Digits = false)
     {
         $trimmed = trim((string)$text);
         if ($trimmed === '' || !preg_match('/^[\d\+\-\s\(\)]+$/', $trimmed)) {
             return false;
         }
+        if ($allowAny11Digits && preg_match('/\A[0-9]{11}\z/', $trimmed)) {
+            return true;
+        }
         $digits = preg_replace('/\D+/', '', $trimmed);
         if ($digits === null) {
             return false;
@@ -912,13 +926,13 @@ class PhonePrivacyService
         if (self::isAlreadyMaskedValue($core)) {
             return $core;
         }
-        if (self::looksLikePhoneToken($core)) {
+        if (self::looksLikePhoneToken($core, true)) {
             return (string)self::maskPhone($core);
         }
 
-        // 多号码或混合格式段：先保留已脱敏占位，再逐个替换 11 位手机（含 +86 / 空格 / 横杠）
+        // 多号码或混合格式段：先保留已脱敏占位，再逐个替换 11 位手机（含 +86 / 空格 / 横杠）或任意 11 位纯数字
         $step1 = preg_replace_callback(
-            '/\d{3}\*{4}\d{4}|\*{11}|(?<![\d\*])(?:\+?86[\s\-]?)?1\d{2}[\s\-]?\d{4}[\s\-]?\d{4}(?![\d\*])/',
+            '/\d{3}\*{4}\d{4}|\*{11}|(?<![\d\*])(?:\+?86[\s\-]?)?1\d{2}[\s\-]?\d{4}[\s\-]?\d{4}(?![\d\*])|(?<!\+86 )(?<!\+86-)(?<![\d\*])[0-9]{11}(?![\d\*])/',
             function ($m) {
                 if (self::isAlreadyMaskedValue($m[0])) {
                     return $m[0];
@@ -959,6 +973,30 @@ class PhonePrivacyService
         return $out;
     }
 
+    private static function containsMaskedToken($text)
+    {
+        return (bool)preg_match('/\d{3}\*{4}\d{4}|\*{11}/', (string)$text);
+    }
+
+    private static function replaceStructuredPhoneTokens($text)
+    {
+        $masked = self::replacePhoneTokens($text);
+        $masked = preg_replace_callback(
+            '/\d{3}\*{4}\d{4}|\*{11}|(?<!\+86 )(?<!\+86-)(?<![\d\*])[0-9]{11}(?![\d\*])/',
+            function ($m) {
+                if (self::isAlreadyMaskedValue($m[0])) {
+                    return $m[0];
+                }
+                return (string)self::maskPhone($m[0]);
+            },
+            $masked
+        );
+        if (!is_string($masked)) {
+            return self::SAFE_MASK;
+        }
+        return $masked;
+    }
+
     private static function hasUnmaskedLongDigits($text)
     {
         $stripped = preg_replace('/\d{3}\*{4}\d{4}|\*{11}/', '', (string)$text);
```

---

## 六、各公共及私有方法的具体修改说明

本次实际修改 4 个已有方法并新增 2 个私有辅助方法（均位于 `PhonePrivacyService.php`）：

1. **`maskPhone($phone)`**（修改）：
   - 在 `null`/空值/空白/已脱敏判断之后、数字清洗之前，增加 `if (preg_match('/\A[0-9]{11}\z/', $trimmed))` 直接返回 `substr($trimmed, 0, 3) . '****' . substr($trimmed, 7, 4)`。
   - 不做整型转换，完整保留前导 `0`；不放宽数字清洗后的 `^1\d{10}$` 分支，确保 `484 1234 6151`、`484-1234-6151`、`+86 48412346151` 及非 11 位异常号码继续走 `SAFE_MASK`。
2. **`looksLikePhoneToken($text, $allowAny11Digits = false)`**（修改）：
   - 增加默认值为 `false` 的上下文参数 `$allowAny11Digits`。
   - `maskClientPhoneFields()` 中的 `whatsapp` 字段调用 `looksLikePhoneToken($row['whatsapp'])` 时默认 `false`，保持原有仅识别 1 开头标准手机号的业务边界，不误伤非电话号码字段。
   - `maskPurePhoneSegment()` 显式传 `true`，在结构化号码段中支持任意 11 位纯数字。
3. **`maskPurePhoneSegment($core)`**（修改）：
   - 调用 `looksLikePhoneToken($core, true)` 处理单号码段；
   - 在多号码混合段正则末尾增加 `|(?<!\+86 )(?<!\+86-)(?<![\d\*])[0-9]{11}(?![\d\*])`，既支持多号码组合中的任意 11 位纯数字，又通过前后负向断言避免截取 12+ 位长数字或拆解 `+86 48412346151`。
4. **`maskPhoneWithPosition($value)`**（修改）：
   - 分支 3、4、5 改用结构化专用私有辅助方法 `replaceStructuredPhoneTokens()` 替代 `replacePhoneTokens()`，并在分支 3、4 增加 `hasUnmaskedLongDigits()` 检查，防止职位说明右侧夹带第二个非 1 开头 11 位号码或异常数字片段时发生泄露。
   - 分支 5 结合 `containsMaskedToken()` 保证 `484****6151（老板）` 二次脱敏的幂等性。
5. **`replaceStructuredPhoneTokens($text)` 与 `containsMaskedToken($text)`**（新增私有辅助方法）：
   - 仅服务于结构化号码与职位组合字段，不改变自由文本 `replacePhoneTokens()` 的原有行为。
6. **`maskPhoneListValue($value)`**（复核，无需重写）：
   - 完整复用 `maskPhoneWithPosition()`，原生覆盖 `/`、`,`、`，`、`、`、`;`、`；`、`\r\n`/`\r`/`\n`、`<br>`/`<br/>` 及数组递归。

---

## 七、多号码及职位身份组合处理

- 斜杠/逗号/中文逗号/顿号/分号/换行/`<br>` 分隔的多号码组合：`13812346395 / 48412346151` -> `138****6395 / 484****6151`；`78412345215,98812344513` -> `784****5215,988****4513`。
- 横杠/中文括号/斜杠职位组合：`48412346151-总经理 / 15112341511-采购` -> `484****6151-总经理 / 151****1511-采购`；`48412346151（老板），78412345215/经理` -> `484****6151（老板），784****5215/经理`。
- 职位说明右侧夹带第二个明确 11 位号码：`48412346151-总经理(备用78412345215)` -> `484****6151-总经理(备用784****5215)`；`48412346151（老板，备用98812344513）` -> `484****6151（老板，备用988****4513）`。
- 职位说明右侧夹带异常数字片段：`48412346151-总经理(分机12345678)`、`48412346151（老板，异常1234567890）` -> 均安全兜底为 `***********`，不泄露受保护号码。
- `main_phone_position_titles`、`aux_phone_position_titles` 均统一经由 `maskPhoneListValue()` 正确脱敏，连续调用两次保持幂等。

---

## 八、自由文本及异常号码安全边界

- **自由文本 `replacePhoneTokens()` 零改动**：普通自由文本中的非 1 开头 11 位业务流水号（如 `订单流水号48412346151已确认，合同编号98812344513已归档`）保持原样不误伤；自由文本中的 1 开头标准手机号（`13812346395` -> `138****6395`）和带区号分隔符固话（`0371-12345678` -> `***********`）保持原有脱敏行为。
- **结构化日志与通知**：`maskStructuredText()` 对已知结构化前缀（如 `主电话：48412346151`、`客户电话：78412345215`）及 JSON 中的电话字段键（`main_phone` 等）正确执行 `3+4*+4` 脱敏，而 JSON 中的普通备注字段（`remark: "流水号98812344513"`）保持自由文本边界不被误伤。
- **异常号码安全兜底**：10 位、12 位、13 位、20 位连续数字串、非 1 开头带空格/横杠/`+86`、座机号、字母数字混合串均保持 `***********` 兜底，不截取、不拆分、不泄露。

---

## 九、原有 30 个专项测试结果（T01–T24）

执行脚本：`runtime/phone_privacy_mask_format_test.php`  
结果文件：`runtime/phone_privacy_mask_format_test_result.json`  
汇总：**30 PASS / 0 FAIL / 0 BLOCKED**（原第一阶段为 14 PASS / 14 FAIL / 2 待确认，原 14 个 FAIL 全部修复，2 个待确认用例按正式确认规则通过）。

| 编号 | 类别 | 模拟输入 | 预期输出 | 实际输出 | 结果 |
|---|---|---|---|---|---|
| T01 | 1开头11位 | `13812346395` | `138****6395` | `138****6395` | PASS |
| T02 | 2开头11位 | `23812346395` | `238****6395` | `238****6395` | PASS |
| T03 | 3开头11位 | `31212341233` | `312****1233` | `312****1233` | PASS |
| T04 | 4开头11位 | `48412346151` | `484****6151` | `484****6151` | PASS |
| T05 | 5开头11位 | `51512345611` | `515****5611` | `515****5611` | PASS |
| T06 | 6开头11位 | `61212345678` | `612****5678` | `612****5678` | PASS |
| T07 | 7开头11位 | `78412345215` | `784****5215` | `784****5215` | PASS |
| T08 | 8开头11位 | `88412345215` | `884****5215` | `884****5215` | PASS |
| T09 | 9开头11位 | `98812344513` | `988****4513` | `988****4513` | PASS |
| T10 | 0开头11位 | `01234567890` | `012****7890` | `012****7890` | PASS |
| T11 | 已正确脱敏号码 | `484****6151` | `484****6151` | `484****6151` | PASS |
| T12 | 已全部隐藏号码 | `***********` | `***********` | `***********` | PASS |
| T13a | 空字符串 | `""` | `""` | `""` | PASS |
| T13b | NULL | `null` | `null` | `null` | PASS |
| T14 | 10位数字 | `1381234567` | `***********` | `***********` | PASS |
| T15 | 12位数字 | `138123456789` | `***********` | `***********` | PASS |
| T16a | 带空格(1开头) | `138 1234 6395` | `138****6395` | `138****6395` | PASS |
| T16b | 带空格(非1开头，正式确认兜底) | `484 1234 6151` | `***********` | `***********` | PASS |
| T17a | 带横杠(1开头) | `138-1234-6395` | `138****6395` | `138****6395` | PASS |
| T17b | 带横杠(非1开头，正式确认兜底) | `484-1234-6151` | `***********` | `***********` | PASS |
| T18 | 多主电话组合 | `13812346395 / 48412346151` | `138****6395 / 484****6151` | `138****6395 / 484****6151` | PASS |
| T19 | 多辅助电话组合 | `78412345215,98812344513` | `784****5215,988****4513` | `784****5215,988****4513` | PASS |
| T20 | 号码+职位组合 | `48412346151-总经理 / 15112341511-采购` | `484****6151-总经理 / 151****1511-采购` | `484****6151-总经理 / 151****1511-采购` | PASS |
| T21 | 号码+中文括号/斜杠/逗号 | `48412346151（老板），78412345215/经理` | `484****6151（老板），784****5215/经理` | `484****6151（老板），784****5215/经理` | PASS |
| T22a | 座机号码 | `0371-12345678` | `***********` | `***********` | PASS |
| T22b | 国际号码(+86) | `+86 13812346395` | `138****6395` | `138****6395` | PASS |
| T23 | 异常字符号码 | `12345abc` | `***********` | `***********` | PASS |
| T24a | 重复调用(1开头) | `13812346395` | `138****6395` | `138****6395` | PASS |
| T24b | 重复调用(非1开头) | `48412346151` | `484****6151` | `484****6151` | PASS |
| T24c | 重复调用含职位列表 | `13812346395-总经理 / 15112341511-采购` | `138****6395-总经理 / 151****1511-采购` | `138****6395-总经理 / 151****1511-采购` | PASS |

---

## 十、新增安全边界测试与公共方法调用链回归结果

### 10.1 新增 20 项结构化字段安全边界测试（S01–S20）

汇总：**20 PASS / 0 FAIL / 0 BLOCKED**（区分 `pure_function` 与 `public_method` 实际调用）。

- `S01`–`S02`：0 开头（`01234567890` -> `012****7890`）与全 0（`00000000000` -> `000****0000`）均保留前导 0，PASS。
- `S03`–`S05`：12 位、13 位、20 位、22 位连续数字串均返回 `***********`，无截取或部分泄露，PASS。
- `S06`–`S08`：非 1 开头带空格、带横杠、带 `+86` 均保持 `***********`；标准 1 开头带 `+86` 保持 `138****6395`，PASS。
- `S09`–`S13`：中文括号职位、多分隔符多职位组合、已脱敏与未脱敏混合、非 1 开头号码及多号码职位组合连续两次脱敏幂等，全部 PASS。
- `S14`–`S15`：普通自由文本非 1 开头 11 位流水号不误伤，标准手机号与固话脱敏行为不变，PASS。
- `S16`–`S17`：职位组合右侧第二个明确号码正确脱敏，异常长数字片段统一兜底为 `***********`，PASS。
- `S18`–`S20`：`whatsapp` 保持原 `looksLikePhoneToken()` 边界（仅 1 开头标准手机号脱敏）；主/辅电话与职位字段脱敏一致；`maskOrderList()` 连续调用两次幂等一致，PASS。

### 10.2 13 项公共方法调用链回归（C01–C13）

汇总：**13 PASS / 0 FAIL / 0 BLOCKED**（均为 `public_method` 真实调用，非真实登录态 HTTP）：

覆盖客户主电话（C01）、客户辅助电话（C02）、主电话职位身份（C03）、辅助电话职位身份（C04）、正式订单联系方式（C05）、历史订单联系方式（C06）、公海客户号码保护（C07）、发货客户电话（C08）、发货收货电话（C09）、Redis 查重结果结构化号码（C10）、返单/跟进及详情结构化号码（C11）、Excel 导出相关号码字段（C12）、结构化通知及操作日志受保护号码（C13），全部 PASS。

---

## 十一、原有自动化测试回归结果

在不修改旧测试脚本、不覆盖旧历史结果文件的前提下，将三套原有自动化测试输出分别保存至独立文件并逐项核对：

| 测试套件 | 原脚本路径 | 本次独立结果文件 | 本次结果 | 历史基准结果 | 差异定性 |
|---|---|---|---|---|---|
| 原 62 项自动化测试 | `runtime/phone_privacy_phase2_test.php` | `runtime/phone_privacy_mask_format_reg_62_result.json` | **59 PASS / 3 FAIL** | 61 PASS / 1 FAIL | **0 项新增代码回归失败**（见下方逐项说明） |
| 原 41 项补充安全测试 | `runtime/phone_privacy_phase2_audit_test.php` | `runtime/phone_privacy_mask_format_reg_41_result.json` | **40 PASS / 1 FAIL** | 41 PASS / 0 FAIL | **0 项新增代码回归失败**（见下方说明） |
| 原 14 项遗留问题回归测试 | `runtime/phone_privacy_phase2_v2_test.php` | `runtime/phone_privacy_mask_format_reg_14_result.json` | **14 PASS / 0 FAIL** | 14 PASS / 0 FAIL | **全部 PASS，零回归** |

**非 PASS 项逐项核实说明（均未修改旧测试断言）**：

1. **62 项测试 `C01-conflict-owner`（已知历史断言差异）**：旧脚本断言 `$ttl <= 360`，而 `CONFLICT_OWNER_TTL` 在历史遗留问题修复时已调整为 `900`（本次未改动 TTL，且 14 项测试 `T10`–`T14` 确认 `TTL=900` 全通过）。
2. **62 项测试 `D01-contacts-count` 与 `D03-orders-count`（本地环境数据基数变化）**：旧脚本于 2026-12-17 硬编码断言 `crm_contacts=225`、`crm_client_order=198`，而在本次实施之前用户本地测试已自然新增记录至 `227` 和 `199`（与第一阶段报告及本次修改前基线完全一致，且 `D02`/`D04` 含星号数仍为 0）。
3. **41 项测试 `A36`（旧脚本样本选取命中已停用账号 `is_open=0`）**：旧脚本执行 `Db::name('crm_client_order')->where('pr_user_id', '>', 0)->find()` 未过滤负责人 `is_open=1`，本次 MySQL 返回 `order_id=147`（负责人 `admin_id=318` 的 `is_open=0` 已停用）。`PhonePrivacyService` 正确拒绝停用账号查看完整号码，导致 `ownerShip` 也被脱敏，非本次脱敏格式修改导致；其中非负责人 `maskedShip` 各嵌套节点脱敏全部正确。

**结论**：三套原有自动化测试共 **113 PASS / 4 历史或样本环境差异 / 0 新增代码回归失败**。

---

## 十二、数据库 5 张核心表只读一致性核对

修改前后均使用 `runtime/phone_privacy_phase2_audit_baseline.php` 按主键 `id ASC` 逐行流式计算全量 SHA-256（无 `GROUP_CONCAT` 截断），对比 `runtime/phone_privacy_mask_format_db_before.json` 与 `runtime/phone_privacy_mask_format_db_after.json`：

| 数据表 | 记录数（前 / 后） | 含星号数（前 / 后） | 字节数（前 / 后） | 修改前后 SHA-256 一致性 |
|---|---|---|---|---|
| `crm_contacts` | 227 / 227 | 0 / 0 | 24026 / 24026 | 一致：`99c410de33266d72d1ec0bb5d85a1755eed8cf63c8c2645e962e28333e60ee54` |
| `crm_client_order` | 199 / 199 | 0 / 0 | 8480 / 8480 | 一致：`91f22269170f41816444261e7301ebd2472758e6cb49d35b8ca7a5b06bbcc01f` |
| `crm_client_history_order` | 16 / 16 | 0 / 0 | 567 / 567 | 一致：`0f34348605321434c6217ce2291c3f630d4ba2fcdc4af06ae44d13c6f2664a64` |
| `crm_shipping_apply` | 11 / 11 | 0 / 0 | 739 / 739 | 一致：`7de5062f2a5d8956df4302ae40e091749ff4076d55ecbdab19a826b4fe9a9557` |
| `crm_shipping_apply_round_snapshot` | 4 / 4 | 0 / 0 | 3655 / 3655 | 一致：`61cbf3d7b8935e81e7dfb22bd0383375f4407285a9f346b28257914d6052537b` |

5 张核心表修改前后记录数、含星号数（全为 0）、字节数及全量流式 SHA-256 **100% 完全一致**。

---

## 十三、魏红岩、何文可相关数据回归结果

在 CLI 环境下通过只读查询本地 `crmneimao` 数据库真实记录并调用 `PhonePrivacyService::maskClientList()` / `maskOrderList()` 验证（**13 PASS / 0 FAIL**，未伪造浏览器 Session、未修改密码、未修改菜单权限，报告中不输出任何真实完整号码）：

| 用例 | 视角账号 | 数据记录 | 验证结果（预览） | 状态 |
|---|---|---|---|---|
| WH01 | 魏红岩(341) / 何文可(347) | `admin` / `auth_group` / `auth_rule` | 魏红岩 `group_id=11`，何文可 `group_id=18` 且仍无客户列表菜单权限 | PASS |
| WH02 | 魏红岩(341) | 本人客户 `lead_id=12` | 保持完整号码（长度 11，脱敏预览 `151****6152`） | PASS |
| WH03 | 魏红岩(341) | 他人客户 `lead_id=35`（申振宇，1 开头） | 主 `156****5154`、辅 `178****4654`、职位组合正确保留 | PASS |
| WH04 | 魏红岩(341) | 他人客户 `lead_id=33`（王亚丽，非 1 开头） | 主 `414****1515`、辅 `786****4512`、职位组合正确保留（已从 11 星修复） | PASS |
| WH05 | 魏红岩(341) | 本人订单 `ord_id=23` | 保持完整号码（长度 11，脱敏预览 `151****5151`） | PASS |
| WH06 | 魏红岩(341) | 他人订单 `ord_id=135`（申振宇，1 开头） | 连续两次 `maskOrderList()` 均返回 `156****5154` | PASS |
| WH07 | 魏红岩(341) | 他人订单 `ord_id=137`（王亚丽，非 1 开头） | 连续两次 `maskOrderList()` 均返回 `414****1515`（已从 11 星修复） | PASS |
| WH08 | 何文可(347) | 本人客户 `lead_id=34`（非 1 开头） | 保持完整号码（长度 11，脱敏预览 `456****5611`） | PASS |
| WH09 | 何文可(347) | 他人客户 `lead_id=35`（申振宇，1 开头） | 主 `156****5154`、辅 `178****4654`、职位组合正确保留 | PASS |
| WH10 | 何文可(347) | 他人客户 `lead_id=33`（王亚丽，非 1 开头） | 主 `414****1515`、辅 `786****4512`、职位组合正确保留（已从 11 星修复） | PASS |
| WH11 | 何文可(347) | 本人订单 `ord_id=139`（非 1 开头） | 保持完整号码（长度 11，脱敏预览 `456****5611`） | PASS |
| WH12 | 何文可(347) | 他人订单 `ord_id=135`（申振宇，1 开头） | 连续两次 `maskOrderList()` 均返回 `156****5154` | PASS |
| WH13 | 何文可(347) | 他人订单 `ord_id=137`（王亚丽，非 1 开头） | 连续两次 `maskOrderList()` 均返回 `414****1515`（已从 11 星修复） | PASS |

> **真实登录态限制说明**：本次未通过真实浏览器登录员工账号发送 HTTP 请求，上述 WH01–WH13 为 CLI 公共方法 + 只读数据库核对；浏览器真实页面及 F12 Network Response 验收标记为**待用户在本地浏览器执行**。

---

## 十四、PHP 语法及 Git 差异检查

- `php -l application/admin/service/PhonePrivacyService.php`（PHP 7.4.3）：`No syntax errors detected`（PASS）。
- `php -l runtime/phone_privacy_mask_format_test.php`（PHP 7.4.3）：`No syntax errors detected`（PASS）。
- `git diff --check`：退出码 `0`，无空白/行尾格式告警（PASS）。
- PHP 8+ 专用语法检查：未引入任何 PHP 8+ 专用语法，完全兼容 PHP 7.4。
- 额外开销检查：未新增任何数据库查询、Redis 查询或外部依赖。

---

## 十五、原有权限及业务规则保护情况

- `FULL_PHONE_ACCESS_ADMIN_IDS = [1, 395]`、`canViewFullClientPhone()`、`canViewFullOrderPhone()`、`canViewFullHistoryOrderPhone()`、`canViewFullShippingPhone()`、`canEdit*Phone()`、`CONFLICT_OWNER_TTL = 900`、`bindConflictTaskOwner()`、`assertConflictTaskOwner()` 等全部核心权限与保护方法 **0 行改动**。
- 原有 19 项业务规则完整保留，数据库、Redis、Worker、Supervisor、表单合法性校验及查重逻辑均未改动。

---

## 十六、M01 至 M05 人工回归操作清单

### 第一部分：M01 至 M04 快速冒烟检查（各抽查 1 条即可）

1. **M01（超级管理员 `admin`，ID=1）**：登录进入客户列表/检查订单，抽查 1 条他人非 1 开头号码记录（如 `lead_id=33` 或 `ord_id=137`），确认仍显示完整号码。
2. **M02（李营，ID=395）**：登录进入客户列表/检查订单，抽查 1 条他人记录，确认仍显示完整号码。
3. **M03（普通员工本人客户）**：登录原 M03 测试账号进入“我的客户”，抽查 1 条本人客户，确认仍显示完整号码。
4. **M04（普通员工本人订单）**：登录原 M04 测试账号进入“我的订单”，抽查 1 条本人订单，确认仍显示完整号码。

### 第二部分：魏红岩账号（`admin_id=341`，主管，扬帆队）回归

依次检查 **客户列表**、**检查客户**、**检查订单** 三个页面及浏览器 F12 Network Response：

- 本人客户 `lead_id=12`、本人订单 `ord_id=23`：页面与 Network Response 均显示完整号码。
- 他人 1 开头客户 `lead_id=35`（申振宇）、订单 `ord_id=135`：主电话 `156****5154`、辅助电话 `178****4654`、订单联系方式 `156****5154`。
- 他人非 1 开头客户 `lead_id=33`（王亚丽）、订单 `ord_id=137`：主电话显示 `414****1515`、辅助电话显示 `786****4512`、订单联系方式显示 `414****1515`（不再显示 11 个星号）。
- 核对主电话职位身份、辅助电话职位身份字段均按 `前3+4星+后4` 展示且保留职位文字与分隔符。

### 第三部分：何文可账号（`admin_id=347`，产经加检委，扬帆队）回归

依次检查 **检查客户**、**检查订单** 两个页面及 F12 Network Response（不涉及无权限的客户列表菜单）：

- 本人客户 `lead_id=34`、本人订单 `ord_id=139`：页面与 Network Response 均显示完整号码。
- 他人 1 开头客户 `lead_id=35`、订单 `ord_id=135`：显示 `156****5154` / `178****4654`。
- 他人非 1 开头客户 `lead_id=33`、订单 `ord_id=137`：显示 `414****1515` / `786****4512`（不再显示 11 个星号）。

### 第四部分：正式恢复 M05 验收

- 完成上述魏红岩与何文可扩展回归确认无误后，**继续使用原人工验收手册规定的韩利敏账号完成 M05 全部检查**，随后按手册推进 M06–M48、B01–B08 验收，并由用户在 Excel 中手工更新验收状态。魏红岩与何文可的扩展回归不能直接替代韩利敏的正式 M05 验收。

---

## 十七、尚存风险、测试限制及阻塞事项

1. **真实登录态浏览器验收待执行**：受限于禁止伪造 Session 或修改员工密码的纪律，本次尚未执行真实员工浏览器登录态 HTTP 验收，需用户亲自在本地浏览器完成 M01–M04 冒烟、魏红岩/何文可回归及韩利敏正式 M05 验收。
2. **原有自动化测试脚本的历史断言/样本限制**：62 项旧脚本存在 `C01` TTL<=360 历史断言差异及 `D01`/`D03` 硬编码记录数差异；41 项旧脚本 `A36` 选取首个订单命中已停用账号 `admin_id=318`。按纪律未修改旧脚本断言，均已核实与本次修改无关。
3. **未提交与未部署**：当前工作区仍保留原脱敏功能的 19 个修改文件、1 个新增文件及本次报告，待用户完成人工验收后再统一决策提交与部署。

---

## 十八、最终实施结论

本次严格按照用户确认的**方案 B**，仅对 `application/admin/service/PhonePrivacyService.php` 1 个业务文件实施最小修改，使任意 0–9 开头的 11 位纯数字结构化电话号码统一脱敏为“前 3 位 + 4 个星号 + 后 4 位”，同时完整保留前导 `0`、多号码及职位身份组合、T16b/T17b 安全兜底、自由文本原有边界、`whatsapp` 字段原有边界、重复脱敏幂等性及全部原有权限规则。

- 第一阶段 30 个专项测试用例：**30 PASS / 0 FAIL / 0 BLOCKED**；
- 新增 20 项安全边界测试：**20 PASS / 0 FAIL / 0 BLOCKED**；
- 13 项公共方法调用链回归：**13 PASS / 0 FAIL / 0 BLOCKED**；
- 魏红岩/何文可只读数据回归：**13 PASS / 0 FAIL / 0 BLOCKED**；
- 5 张核心表修改前后流式 SHA-256 **100% 一致**，原始含星号数均为 `0`；
- PHP 7.4 语法检查与 `git diff --check` 全部通过。

**已完全具备恢复本地真实登录态人工验收的条件。**
