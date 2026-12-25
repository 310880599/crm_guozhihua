<?php

namespace app\admin\model;

use think\Model;

/**
 * 询盘端口 crm_inquiry_port
 */
class CrmInquiryPort extends Model
{
    protected $table = 'crm_inquiry_port';

    /**
     * 启用状态的端口名称列表（下拉，新建表单继续使用）
     *
     * @return string[]
     */
    public static function listEnabledNames(): array
    {
        return (new static())
            ->where('status', 0)
            ->order('port_name', 'asc')
            ->column('port_name');
    }

    /**
     * 历史查询/统计筛选用运营端口下拉选项（启用排前，已停用排后并标注“（已停用）”）。
     * 提交值 value 保持原始 port_name，不得附带停用后缀。
     *
     * @param string[] $extraSnapshotNames 历史业务表已存在但字典表缺失的快照名称（可选兜底）
     * @return array<int, array{id:int,value:string,label:string,status:int}>
     */
    public static function listAllForFilter(array $extraSnapshotNames = []): array
    {
        $rows = (new static())
            ->field('id,port_name,status')
            ->order('status', 'asc')
            ->order('port_name', 'asc')
            ->order('id', 'asc')
            ->select();

        $rowsArr = is_array($rows) ? $rows : (method_exists($rows, 'toArray') ? $rows->toArray() : []);
        $seen = [];
        $enabled = [];
        $disabled = [];

        foreach ($rowsArr as $row) {
            $name = trim((string)($row['port_name'] ?? ''));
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
     * 按 ID 集合获取端口展示名映射（不限 status，已停用项追加“（已停用）”）。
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
            ->field('id,port_name,status')
            ->select();
        $rowsArr = is_array($rows) ? $rows : (method_exists($rows, 'toArray') ? $rows->toArray() : []);
        $map = [];
        foreach ($rowsArr as $row) {
            $id = (int)($row['id'] ?? 0);
            if ($id <= 0) {
                continue;
            }
            $name = trim((string)($row['port_name'] ?? ''));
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
