<?php

namespace app\admin\model;

use think\Model;

/**
 * 询盘渠道 crm_inquiry
 */
class CrmInquiry extends Model
{
    protected $table = 'crm_inquiry';

    /**
     * 启用状态的渠道名称列表（下拉，新建表单继续使用）
     *
     * @return string[]
     */
    public static function listEnabledNames(): array
    {
        return (new static())
            ->where('status', 0)
            ->order('inquiry_name', 'asc')
            ->column('inquiry_name');
    }

    /**
     * 历史查询/统计筛选用渠道下拉选项（启用排前，已停用排后并标注“（已停用）”）。
     * 提交值 value 保持原始 inquiry_name，不得附带停用后缀。
     *
     * @param string[] $extraSnapshotNames 历史业务表已存在但字典表缺失的快照名称（可选兜底）
     * @return array<int, array{id:int,value:string,label:string,status:int}>
     */
    public static function listAllForFilter(array $extraSnapshotNames = []): array
    {
        $rows = (new static())
            ->field('id,inquiry_name,status')
            ->order('status', 'asc')
            ->order('inquiry_name', 'asc')
            ->order('id', 'asc')
            ->select();

        $rowsArr = is_array($rows) ? $rows : (method_exists($rows, 'toArray') ? $rows->toArray() : []);
        $seen = [];
        $enabled = [];
        $disabled = [];

        foreach ($rowsArr as $row) {
            $name = trim((string)($row['inquiry_name'] ?? ''));
            if ($name === '' || isset($seen[$name])) {
                continue;
            }
            $seen[$name] = true;
            $status = (int)($row['status'] ?? 0);
            $item = [
                'id' => (int)($row['id'] ?? 0),
                'value' => $name,
                'label' => ($status !== 0 && mb_strpos($name, '已停用') === false) ? ($name . '（已停用）') : $name,
                'status' => $status,
            ];
            if ($status === 0) {
                $enabled[] = $item;
            } else {
                $disabled[] = $item;
            }
        }

        foreach ($extraSnapshotNames as $rawName) {
            $name = trim((string)$rawName);
            if ($name === '' || isset($seen[$name])) {
                continue;
            }
            $seen[$name] = true;
            $disabled[] = [
                'id' => 0,
                'value' => $name,
                'label' => mb_strpos($name, '已停用') === false ? ($name . '（已停用）') : $name,
                'status' => 1,
            ];
        }

        return array_merge($enabled, $disabled);
    }

    /**
     * 按渠道名称反查全部匹配的渠道 ID（含已停用 status=1，用于历史询盘筛选）。
     *
     * @param string $name
     * @return int[]
     */
    public static function findIdsByName(string $name): array
    {
        $name = trim($name);
        if ($name === '') {
            return [];
        }
        $ids = (new static())
            ->where('inquiry_name', '=', $name)
            ->column('id');
        $result = [];
        foreach ((array)$ids as $id) {
            $idInt = (int)$id;
            if ($idInt > 0) {
                $result[$idInt] = $idInt;
            }
        }
        return array_values($result);
    }

    /**
     * 按 ID 集合获取渠道展示名映射（不限 status，已停用项追加“（已停用）”）。
     *
     * @param int[] $ids
     * @return array<int, string>
     */
    public static function getDisplayNameMapByIds(array $ids): array
    {
        $cleanIds = [];
        foreach ($ids as $id) {
            $idInt = (int)$id;
            if ($idInt > 0) {
                $cleanIds[$idInt] = $idInt;
            }
        }
        if (empty($cleanIds)) {
            return [];
        }
        $rows = (new static())
            ->where('id', 'in', array_values($cleanIds))
            ->field('id,inquiry_name,status')
            ->select();
        $rowsArr = is_array($rows) ? $rows : (method_exists($rows, 'toArray') ? $rows->toArray() : []);
        $map = [];
        foreach ($rowsArr as $row) {
            $id = (int)($row['id'] ?? 0);
            if ($id <= 0) {
                continue;
            }
            $name = trim((string)($row['inquiry_name'] ?? ''));
            if ($name === '') {
                $name = 'ID:' . $id;
            }
            if ((int)($row['status'] ?? 0) !== 0 && mb_strpos($name, '已停用') === false) {
                $name .= '（已停用）';
            }
            $map[$id] = $name;
        }
        return $map;
    }
}
