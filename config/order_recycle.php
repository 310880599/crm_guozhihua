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
 * 严禁回退为 group_id = 15（财务整组）或 OrderService::canManageAllOrders() 授权！
 */
return [
    'super_admin_id' => 1,
    'approved_delete_whitelist_ids' => [
        1,   // admin（超级管理员）
        393, // 郭海波（本地库已核验 admin_id=393；上线前务必在线上库重新核验郭海波真实 admin_id 与 is_open=1）
    ],
];
