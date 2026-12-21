<?php

namespace app\admin\service;

/**
 * 原生 XMLWriter + ZipArchive 流式 XLSX 写入器（PHP 7.4 兼容）。
 *
 * 设计要点：
 * 1. 按行流式写入磁盘临时 sheet1.xml，每 500 行 flush 一次，PHP 内存保持 O(1) 基本恒定；
 * 2. 全部数据单元格采用 t="inlineStr" + 文本格式(@, numFmtId=49)，
 *    首字符命中 =/+/-/@/\t/\r 时追加 quotePrefix="1" 样式，防止手机号转科学计数法与 Excel 公式注入；
 * 3. 固定合理列宽，完全取消 setAutoSize 全表宽度重算；
 * 4. 先写入实例隔离的临时文件（*.sheet.tmp / *.zip.tmp），校验 ZIP 完整性后直接 rename 至目标路径
 *    （绝不先 unlink 已存在的目标文件，默认禁止覆盖已有目标文件），异常时自动清理本实例半成品；
 *    在异步导出流程中，不同尝试使用独立目标路径，真正的原子可见性发布由 Redis Lua completeTask() 提交指针完成。
 */
class StreamingXlsxWriter
{
    const MAX_EXCEL_ROWS = 1048576;
    const FLUSH_INTERVAL = 500;

    /** @var string */
    private $targetPath;

    /** @var bool */
    private $allowOverwrite = false;

    /** @var string */
    private $sheetTmpPath;

    /** @var string */
    private $zipTmpPath;

    /** @var string */
    private $sheetName;

    /** @var \XMLWriter|null */
    private $xml = null;

    /** @var int */
    private $rowCount = 0;

    /** @var int */
    private $columnCount = 0;

    /** @var string[] */
    private $colLetters = [];

    /** @var bool */
    private $opened = false;

    /** @var bool */
    private $finished = false;

    /**
     * @param string $targetPath     目标 .xlsx 路径（须位于 Web 根目录外，并发场景下应为单次尝试独立路径）
     * @param string $sheetName      工作表名称
     * @param bool   $allowOverwrite 是否允许通过直接 rename 覆盖已存在目标文件（默认 false，绝不执行先 unlink 再 rename）
     */
    public function __construct(string $targetPath, string $sheetName = 'Sheet1', bool $allowOverwrite = false)
    {
        if (!class_exists('\XMLWriter')) {
            throw new \RuntimeException('XMLWriter extension is required for streaming XLSX export');
        }
        if (!class_exists('\ZipArchive')) {
            throw new \RuntimeException('ZipArchive extension is required for streaming XLSX export');
        }

        $targetPath = trim($targetPath);
        if ($targetPath === '') {
            throw new \InvalidArgumentException('Target XLSX path cannot be empty');
        }

        $this->targetPath = $targetPath;
        $this->allowOverwrite = $allowOverwrite;
        $uniqueSuffix = bin2hex(random_bytes(4));
        $this->sheetTmpPath = $targetPath . '.' . $uniqueSuffix . '.sheet.tmp';
        $this->zipTmpPath = $targetPath . '.' . $uniqueSuffix . '.zip.tmp';
        $this->sheetName = self::sanitizeSheetName($sheetName);
    }

    public function __destruct()
    {
        if ($this->opened && !$this->finished) {
            $this->abort();
        }
    }

    /**
     * 初始化并写入表头与固定列宽。
     *
     * @param string[]    $headers      表头文字数组
     * @param float[]     $columnWidths 每列固定宽度（缺省时使用默认宽度 18）
     * @return void
     */
    public function open(array $headers, array $columnWidths = []): void
    {
        if ($this->opened) {
            throw new \RuntimeException('StreamingXlsxWriter is already opened');
        }

        $dir = dirname($this->targetPath);
        if (!is_dir($dir)) {
            if (!@mkdir($dir, 0750, true) && !is_dir($dir)) {
                throw new \RuntimeException('Export directory cannot be created');
            }
        }
        if (!is_writable($dir)) {
            throw new \RuntimeException('Export directory is not writable');
        }

        $this->columnCount = count($headers);
        if ($this->columnCount <= 0) {
            throw new \InvalidArgumentException('Headers cannot be empty');
        }

        for ($i = 0; $i < $this->columnCount; $i++) {
            $this->colLetters[$i] = self::indexToColumnLetter($i);
        }

        $xml = new \XMLWriter();
        if (!$xml->openURI($this->sheetTmpPath)) {
            throw new \RuntimeException('Unable to open temporary worksheet XML file');
        }

        $this->xml = $xml;
        $this->opened = true;

        $xml->startDocument('1.0', 'UTF-8', 'yes');
        $xml->startElement('worksheet');
        $xml->writeAttribute('xmlns', 'http://schemas.openxmlformats.org/spreadsheetml/2006/main');

        // 冻结首行表头
        $xml->startElement('sheetViews');
        $xml->startElement('sheetView');
        $xml->writeAttribute('tabSelected', '1');
        $xml->writeAttribute('workbookViewId', '0');
        $xml->startElement('pane');
        $xml->writeAttribute('ySplit', '1');
        $xml->writeAttribute('topLeftCell', 'A2');
        $xml->writeAttribute('activePane', 'bottomLeft');
        $xml->writeAttribute('state', 'frozen');
        $xml->endElement(); // pane
        $xml->endElement(); // sheetView
        $xml->endElement(); // sheetViews

        $xml->startElement('sheetFormatPr');
        $xml->writeAttribute('defaultRowHeight', '18');
        $xml->endElement();

        // 固定列宽（彻底取消 setAutoSize 全表遍历）
        $xml->startElement('cols');
        for ($i = 0; $i < $this->columnCount; $i++) {
            $width = isset($columnWidths[$i]) && is_numeric($columnWidths[$i]) && (float)$columnWidths[$i] > 0
                ? (float)$columnWidths[$i]
                : 18.0;
            $colNum = (string)($i + 1);
            $xml->startElement('col');
            $xml->writeAttribute('min', $colNum);
            $xml->writeAttribute('max', $colNum);
            $xml->writeAttribute('width', number_format($width, 2, '.', ''));
            $xml->writeAttribute('customWidth', '1');
            $xml->endElement();
        }
        $xml->endElement(); // cols

        $xml->startElement('sheetData');

        // 写入第 1 行表头
        $this->writeRowInternal($headers, true);
    }

    /**
     * 写入一行数据（全部作为文本单元格，防止公式注入及手机号转科学计数法）。
     *
     * @param array $values
     * @return void
     */
    public function writeRow(array $values): void
    {
        if (!$this->opened || $this->finished || $this->xml === null) {
            throw new \RuntimeException('StreamingXlsxWriter is not open');
        }
        if ($this->rowCount >= self::MAX_EXCEL_ROWS) {
            throw new \RuntimeException('Exceeded maximum Excel worksheet row limit');
        }
        $this->writeRowInternal($values, false);
    }

    /**
     * 获取已写入总行数（含表头）。
     */
    public function getTotalRowCount(): int
    {
        return $this->rowCount;
    }

    /**
     * 获取已写入数据行数（不含表头）。
     */
    public function getDataRowCount(): int
    {
        return max(0, $this->rowCount - 1);
    }

    /**
     * 完成写入、打包 ZIP、校验完整性并直接 rename 到目标路径（不执行先 unlink 再 rename）。
     *
     * @param callable|null $onBeforeZip  ZIP 打包前回调（可用于校验/续约任务租约；抛异常将中止并清理临时文件）
     * @param callable|null $onBeforeMove ZIP 打包校验完成、rename 之前回调（可用于再次校验租约，防止打包期间丢失租约后落盘）
     * @return array{path:string,file_size:int,data_rows:int}
     */
    public function finish(?callable $onBeforeZip = null, ?callable $onBeforeMove = null): array
    {
        if (!$this->opened || $this->finished || $this->xml === null) {
            throw new \RuntimeException('StreamingXlsxWriter cannot be finished in current state');
        }

        try {
            $this->xml->endElement(); // sheetData
            $this->xml->endElement(); // worksheet
            $this->xml->endDocument();
            $this->xml->flush(true);
            $this->xml = null;

            if (!is_file($this->sheetTmpPath) || (int)@filesize($this->sheetTmpPath) <= 0) {
                throw new \RuntimeException('Temporary worksheet XML is empty');
            }

            if ($onBeforeZip !== null) {
                $onBeforeZip();
            }

            $zip = new \ZipArchive();
            $openCode = $zip->open($this->zipTmpPath, \ZipArchive::CREATE | \ZipArchive::OVERWRITE);
            if ($openCode !== true) {
                throw new \RuntimeException('Unable to create temporary XLSX archive (code=' . (string)$openCode . ')');
            }

            $ok = true;
            $ok = $ok && $zip->addFromString('[Content_Types].xml', $this->buildContentTypesXml());
            $ok = $ok && $zip->addFromString('_rels/.rels', $this->buildRootRelsXml());
            $ok = $ok && $zip->addFromString('docProps/app.xml', $this->buildAppPropsXml());
            $ok = $ok && $zip->addFromString('docProps/core.xml', $this->buildCorePropsXml());
            $ok = $ok && $zip->addFromString('xl/workbook.xml', $this->buildWorkbookXml());
            $ok = $ok && $zip->addFromString('xl/_rels/workbook.xml.rels', $this->buildWorkbookRelsXml());
            $ok = $ok && $zip->addFromString('xl/styles.xml', $this->buildStylesXml());
            // 使用 addFile 直接从磁盘流式压缩，不把 sheet1.xml 读入 PHP 内存
            $ok = $ok && $zip->addFile($this->sheetTmpPath, 'xl/worksheets/sheet1.xml');

            if (!$ok) {
                $zip->close();
                throw new \RuntimeException('Failed to add entries to XLSX archive');
            }

            if (!$zip->close()) {
                throw new \RuntimeException('Failed to finalize XLSX archive');
            }

            // 临时 XML 已打入 ZIP，可立即释放磁盘空间
            @unlink($this->sheetTmpPath);

            // 验证生成的 ZIP 包完整可读
            clearstatcache(true, $this->zipTmpPath);
            $fileSize = (int)@filesize($this->zipTmpPath);
            if (!is_file($this->zipTmpPath) || $fileSize <= 0) {
                throw new \RuntimeException('Generated XLSX archive is empty');
            }

            $verifyZip = new \ZipArchive();
            if ($verifyZip->open($this->zipTmpPath) !== true) {
                throw new \RuntimeException('Generated XLSX archive failed integrity verification');
            }
            $hasSheet = ($verifyZip->locateName('xl/worksheets/sheet1.xml') !== false);
            $hasWorkbook = ($verifyZip->locateName('xl/workbook.xml') !== false);
            $verifyZip->close();
            if (!$hasSheet || !$hasWorkbook) {
                throw new \RuntimeException('Generated XLSX archive is missing required OOXML parts');
            }

            if ($onBeforeMove !== null) {
                $onBeforeMove();
            }

            // 严禁先 unlink 再 rename（非原子且会在并发或 rename 失败时导致既有可下载文件消失）
            clearstatcache(true, $this->targetPath);
            if (!$this->allowOverwrite && file_exists($this->targetPath)) {
                throw new \RuntimeException('Target XLSX file already exists');
            }
            if (!@rename($this->zipTmpPath, $this->targetPath)) {
                throw new \RuntimeException('Failed to move temporary XLSX file to target path');
            }

            $this->finished = true;

            return [
                'path' => $this->targetPath,
                'file_size' => $fileSize,
                'data_rows' => $this->getDataRowCount(),
            ];
        } catch (\Throwable $e) {
            $this->abort();
            throw $e;
        }
    }

    /**
     * 中止并清理全部半成品临时文件。
     */
    public function abort(): void
    {
        if ($this->xml !== null) {
            try {
                $this->xml->flush(true);
            } catch (\Throwable $ignore) {
            }
            $this->xml = null;
        }
        foreach ([$this->sheetTmpPath, $this->zipTmpPath] as $tmp) {
            if (is_string($tmp) && $tmp !== '' && is_file($tmp)) {
                @unlink($tmp);
            }
        }
        $this->finished = true;
    }

    /**
     * 写入单行 XML。
     *
     * @param array $values
     * @param bool  $isHeader
     * @return void
     */
    private function writeRowInternal(array $values, bool $isHeader): void
    {
        $this->rowCount++;
        $rowNumStr = (string)$this->rowCount;
        $xml = $this->xml;

        $xml->startElement('row');
        $xml->writeAttribute('r', $rowNumStr);
        if ($isHeader) {
            $xml->writeAttribute('ht', '22');
            $xml->writeAttribute('customHeight', '1');
        }

        $idx = 0;
        foreach ($values as $rawVal) {
            if ($idx >= $this->columnCount) {
                break;
            }
            $text = self::sanitizeXmlString($rawVal);
            $cellRef = $this->colLetters[$idx] . $rowNumStr;

            $styleIndex = '1';
            if ($isHeader) {
                $styleIndex = '3';
            } elseif (self::needsFormulaNeutralization($text)) {
                // quotePrefix="1" + numFmtId=49(@) + t="inlineStr" 双重防护 Excel 公式执行
                $styleIndex = '2';
            }

            $xml->startElement('c');
            $xml->writeAttribute('r', $cellRef);
            $xml->writeAttribute('t', 'inlineStr');
            $xml->writeAttribute('s', $styleIndex);
            $xml->startElement('is');
            $xml->startElement('t');
            $xml->writeAttribute('xml:space', 'preserve');
            $xml->text($text);
            $xml->endElement(); // t
            $xml->endElement(); // is
            $xml->endElement(); // c

            $idx++;
        }

        $xml->endElement(); // row

        if (($this->rowCount % self::FLUSH_INTERVAL) === 0) {
            $xml->flush(true);
        }
    }

    /**
     * 判断文本是否可能被电子表格软件解析为公式（首非空字符或首字符为 =/+/-/@/\t/\r）。
     */
    public static function needsFormulaNeutralization(string $text): bool
    {
        if ($text === '') {
            return false;
        }
        $first = $text[0];
        if ($first === '=' || $first === '+' || $first === '-' || $first === '@' || $first === "\t" || $first === "\r") {
            return true;
        }
        $trimmed = ltrim($text, " \t\r\n");
        if ($trimmed !== '') {
            $tf = $trimmed[0];
            if ($tf === '=' || $tf === '+' || $tf === '-' || $tf === '@') {
                return true;
            }
        }
        return false;
    }

    /**
     * 清洗字符串以满足 XML 1.0 合法字符集并统一换行符，确保中文、换行、特殊符号正常输出。
     *
     * @param mixed $value
     * @return string
     */
    public static function sanitizeXmlString($value): string
    {
        if ($value === null) {
            return '';
        }
        if (is_bool($value)) {
            return $value ? '1' : '0';
        }
        $text = (string)$value;
        if ($text === '') {
            return '';
        }

        // 确保有效 UTF-8，防止畸形字节导致 XMLWriter 写入损坏的 XML
        if (function_exists('mb_check_encoding') && !mb_check_encoding($text, 'UTF-8')) {
            $text = @mb_convert_encoding($text, 'UTF-8', 'UTF-8');
            if (!is_string($text)) {
                $text = '';
            }
        }

        // 统一换行符为 \n
        $text = str_replace(["\r\n", "\r"], "\n", $text);

        // 移除 XML 1.0 非法控制字符（保留 \x09 \t 和 \x0A \n）
        $cleaned = @preg_replace('/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/u', '', $text);
        if (!is_string($cleaned)) {
            $cleaned = preg_replace('/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/', '', $text);
        }

        // 移除 Unicode 非字符 U+FFFE / U+FFFF（XML 1.0 禁止）
        $cleaned = str_replace(["\xEF\xBF\xBE", "\xEF\xBF\xBF"], '', (string)$cleaned);

        // Excel 单单元格最大 32,767 字符
        if (function_exists('mb_strlen') && mb_strlen($cleaned, 'UTF-8') > 32767) {
            $cleaned = mb_substr($cleaned, 0, 32767, 'UTF-8');
        }

        return $cleaned;
    }

    /**
     * 0-based 列索引转 Excel 列字母（0->A, 25->Z, 26->AA）。
     */
    public static function indexToColumnLetter(int $index): string
    {
        $letter = '';
        $num = $index + 1;
        while ($num > 0) {
            $mod = ($num - 1) % 26;
            $letter = chr(65 + $mod) . $letter;
            $num = intdiv($num - $mod, 26);
        }
        return $letter;
    }

    /**
     * 清洗工作表名（Excel 限制 <= 31 字符且禁用 []:*?/\）。
     */
    private static function sanitizeSheetName(string $name): string
    {
        $name = self::sanitizeXmlString($name);
        $name = str_replace(['\\', '/', '?', '*', '[', ']', ':'], '', $name);
        $name = trim($name);
        if ($name === '') {
            return 'Sheet1';
        }
        if (function_exists('mb_strlen') && mb_strlen($name, 'UTF-8') > 31) {
            $name = mb_substr($name, 0, 31, 'UTF-8');
        }
        return $name;
    }

    private function buildContentTypesXml(): string
    {
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            . '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            . '<Default Extension="xml" ContentType="application/xml"/>'
            . '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            . '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            . '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
            . '<Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-package.core-properties+xml"/>'
            . '<Override PartName="/docProps/app.xml" ContentType="application/vnd.openxmlformats-officedocument.extended-properties+xml"/>'
            . '</Types>';
    }

    private function buildRootRelsXml(): string
    {
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            . '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            . '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/>'
            . '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/extended-properties" Target="docProps/app.xml"/>'
            . '</Relationships>';
    }

    private function buildAppPropsXml(): string
    {
        $escapedSheet = htmlspecialchars($this->sheetName, ENT_XML1 | ENT_QUOTES, 'UTF-8');
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<Properties xmlns="http://schemas.openxmlformats.org/officeDocument/2006/extended-properties" xmlns:vt="http://schemas.openxmlformats.org/officeDocument/2006/docPropsVTypes">'
            . '<Application>CRM Streaming Exporter</Application>'
            . '<TitlesOfParts><vt:vector size="1" baseType="lpstr"><vt:lpstr>' . $escapedSheet . '</vt:lpstr></vt:vector></TitlesOfParts>'
            . '</Properties>';
    }

    private function buildCorePropsXml(): string
    {
        $nowIso = gmdate('Y-m-d\TH:i:s\Z');
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties"'
            . ' xmlns:dc="http://purl.org/dc/elements/1.1/"'
            . ' xmlns:dcterms="http://purl.org/dc/terms/"'
            . ' xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
            . '<dc:creator>CRM</dc:creator>'
            . '<dcterms:created xsi:type="dcterms:W3CDTF">' . $nowIso . '</dcterms:created>'
            . '<dcterms:modified xsi:type="dcterms:W3CDTF">' . $nowIso . '</dcterms:modified>'
            . '</cp:coreProperties>';
    }

    private function buildWorkbookXml(): string
    {
        $escapedSheet = htmlspecialchars($this->sheetName, ENT_XML1 | ENT_QUOTES, 'UTF-8');
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            . '<sheets><sheet name="' . $escapedSheet . '" sheetId="1" r:id="rId1"/></sheets>'
            . '</workbook>';
    }

    private function buildWorkbookRelsXml(): string
    {
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            . '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
            . '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
            . '</Relationships>';
    }

    private function buildStylesXml(): string
    {
        return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            . '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            . '<fonts count="2">'
            . '<font><sz val="11"/><name val="Microsoft YaHei"/></font>'
            . '<font><b/><sz val="11"/><name val="Microsoft YaHei"/></font>'
            . '</fonts>'
            . '<fills count="3">'
            . '<fill><patternFill patternType="none"/></fill>'
            . '<fill><patternFill patternType="gray125"/></fill>'
            . '<fill><patternFill patternType="solid"><fgColor rgb="FFF2F4F8"/><bgColor indexed="64"/></patternFill></fill>'
            . '</fills>'
            . '<borders count="2">'
            . '<border><left/><right/><top/><bottom/><diagonal/></border>'
            . '<border><left/><right/><top/><bottom style="thin"><color rgb="FFD9D9D9"/></bottom><diagonal/></border>'
            . '</borders>'
            . '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
            . '<cellXfs count="4">'
            // 0: default
            . '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
            // 1: plain text cell (@ = numFmtId 49)
            . '<xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1" applyAlignment="1"><alignment vertical="center"/></xf>'
            // 2: formula-safe text cell (@ = numFmtId 49, quotePrefix="1")
            . '<xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" quotePrefix="1" applyNumberFormat="1" applyAlignment="1"><alignment vertical="center"/></xf>'
            // 3: header cell
            . '<xf numFmtId="49" fontId="1" fillId="2" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1" applyNumberFormat="1" applyAlignment="1"><alignment horizontal="left" vertical="center"/></xf>'
            . '</cellXfs>'
            . '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
            . '</styleSheet>';
    }
}
