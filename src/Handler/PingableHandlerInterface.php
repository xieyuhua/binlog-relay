<?php

declare(strict_types=1);

namespace BinlogRelay\Handler;

/**
 * 可选：持有外部连接的 handler 实现本接口，在批次边界做探活 / 重建。
 *
 * 约定：
 * - HandlerChain 在每批调用 handle() 之前，先对实现了本接口的 handler 调用 ping()
 * - ping() 应保证「下一批 handle() 能拿到可用连接」：活着就复用，断了就重建
 * - handle() 内部不再建立连接，只使用 ping() 保证过的连接
 *
 * 这样把「连接生命周期」从热路径 handle() 里剥离：
 * - 连接建立：构造时（或注入现成连接）
 * - 探活 / 重连：批次边界，由 ping() 负责
 * - handle()：只跑 SQL，不再关心连接是否存活
 *
 * @see \BinlogRelay\Replication\Support\PdoConnection 自带 ping() 的现成实现
 */
interface PingableHandlerInterface extends HandlerInterface
{
    /**
     * 探活；连接断开时重建。
     *
     * 实现应当吞掉「重连成功」的正常路径，只在无法恢复时抛异常——
     * 抛出会让当前批失败、点位不推进，交由外层重试。
     */
    public function ping(): void;
}
