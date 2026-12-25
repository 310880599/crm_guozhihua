<?php
/**
 * 内贸版 CRM 订单删除与订单回收身份白名单配置（服务端文件配置）
 *
 * 上线前核对清单（必须在线上库核验）：
 * 1. super_admin_id: 超级管理员 admin_id（固定 1，服务端同时实时校验 username === 'admin' 且 is_open === 1），
 *    为唯一允许执行「回收站永久删除」的账号。
 * 2. approved_delete_whitelist_ids: 允许执行以下操作的账号 ID 白名单：
 *    - 审核通过订单软删除（移入订单回收）
 *    - 真正审核失败订单物理删除（需通过发货等关联阻断检查）
 *    - 访问订单回收菜单、列表、只读详情、回收单合同附件预览及恢复订单
 *
 * 重要行为说明（禁止误作“全局止血开关”）：
 * - 当 approved_delete_whitelist_ids 设为 [] 时，OrderRecycleService::getApprovedDeleteWhitelistIds()
 *   会兜底返回 [1]，并不会禁用删除或恢复；
 * - 设为 [1] 只会移除郭海波权限，超级管理员 admin(1) 仍可操作；
 * - 永久删除另有独立的 admin(1) 权限判断（OrderRecycleService::canForceDeleteOrder()），不依赖本白名单；
 * - 若需紧急停止所有删除/恢复/永久删除写入，必须通过应急补丁在变更入口统一拒绝执行，而非仅修改本白名单。
 *
 * 严禁回退为 group_id = 15（财务整组）或 OrderService::canManageAllOrders() 授权！
 */
return [
    'super_admin_id' => 1,
    'approved_delete_whitelist_ids' => [
        1,   // admin（超级管理员）
        393, // 郭海波（本地库已核验 admin_id=393；上线前务必在线上库重新核验郭海波真实 admin_id 与 is_open=1）
    ],
];
