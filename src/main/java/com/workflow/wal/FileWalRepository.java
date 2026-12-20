/** 模块说明：实现固定段文件、分段 group-commit 的本地 WAL。 */
package com.workflow.wal;

import com.workflow.changeset.ChangeSet;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.zip.CRC32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.workflow.common.ShardHash;
import java.nio.file.AtomicMoveNotSupportedException;


/**
 * 本地 WAL 的生产实现。
 *
 * <p>固定数量的 WAL 段文件分别追加和 force，实例通过相同的 hash 固定到段，
 * 所以同一实例仍只有一个写者；不同实例可以并行等待不同文件的 fsync。每个
 * group-commit 批次只 force 一次。单段构造函数保留 wal.log 兼容旧数据。</p>
 */
public final class FileWalRepository implements WalRepository, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(FileWalRepository.class);
    private static final int MAGIC = 0x57414C31;
    private static final short VERSION = 1;
    private static final int HEADER_BYTES = Integer.BYTES + Short.BYTES + Integer.BYTES + Long.BYTES;
    private static final int TRAILER_BYTES = Integer.BYTES;
    private static final int MAX_PAYLOAD_BYTES = 64 * 1024 * 1024;

    private final Path directory;
    private final int shardCount;
    private final int segmentCount;
    private final ObjectMapper objectMapper;
    private final LongSupplier lsnGenerator;
    private final Object[] segmentLocks;
    /** 方法说明：允许不同 WAL 段并行追加，同时让 GC/关闭/恢复扫描获得一致快照。 */
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    /** 方法说明：保护总容量预留账本，避免并行段写入突破 WAL 硬上限。 */
    private final Object capacityLock = new Object();
    private long knownWalBytes = -1L;
    private long reservedWalBytes;
    private boolean walBytesUnknown;
    private final long maxWalBytes;
    private final long minFreeBytes;
    private final Map<Integer, FileChannel> channels = new ConcurrentHashMap<>();
    private volatile Map<Integer, List<WalEntry>> replayIndex;

    /** 方法说明：初始化兼容单文件 WAL。 */
    public FileWalRepository(Path directory, int shardCount,
                             ObjectMapper objectMapper, LongSupplier lsnGenerator) {
        this(directory, shardCount, 1, objectMapper, lsnGenerator);
    }

    /** 方法说明：初始化固定数量 WAL 段，段数量必须与 WAL 分发通道一致。 */
    public FileWalRepository(Path directory, int shardCount, int segmentCount,
                             ObjectMapper objectMapper, LongSupplier lsnGenerator) {
        this(directory, shardCount, segmentCount, objectMapper, lsnGenerator,
                Long.MAX_VALUE, 0L);
    }

    /** 方法说明：初始化带总容量和磁盘剩余空间保护的本地 WAL。 */
    public FileWalRepository(Path directory, int shardCount, int segmentCount,
                             ObjectMapper objectMapper, LongSupplier lsnGenerator,
                             long maxWalBytes, long minFreeBytes) {
        this.directory = Objects.requireNonNull(directory, "directory is required");
        if (shardCount <= 0 || segmentCount <= 0) {
            throw new IllegalArgumentException("shardCount and segmentCount must be positive");
        }
        this.shardCount = shardCount;
        this.segmentCount = segmentCount;
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper is required");
        this.lsnGenerator = Objects.requireNonNull(lsnGenerator, "lsnGenerator is required");
        if (maxWalBytes <= 0 || minFreeBytes < 0) {
            throw new IllegalArgumentException("invalid WAL capacity limits");
        }
        this.maxWalBytes = maxWalBytes;
        this.minFreeBytes = minFreeBytes;
        this.segmentLocks = new Object[segmentCount];
        for (int i = 0; i < segmentCount; i++) {
            segmentLocks[i] = new Object();
        }
    }

    @Override
    /** 方法说明：本地文件 WAL 支持按刷盘检查点回收完整前缀。 */
    public boolean supportsGarbageCollection() {
        return true;
    }

    @Override
    /** 方法说明：按 WAL 段批量追加，完成一次 force 后才确认 Future。 */
    public List<Long> appendBatch(int segment, List<ChangeSet> batch) {
        if (batch == null || batch.isEmpty()) return List.of();
        validateSegment(segment);
        lifecycleLock.readLock().lock();
        try {
            synchronized (segmentLocks[segment]) {
                List<WalSerializedEntry> entries = new ArrayList<>(batch.size());
                for (ChangeSet changeSet : batch) {
                    if (changeSet == null || changeSet.getInstanceId() == null) {
                        throw new IllegalArgumentException("ChangeSet and instanceId are required");
                    }
                    long lsn = lsnGenerator.getAsLong();
                    changeSet.setLsn(lsn);
                    changeSet.freeze();
                    byte[] payload;
                    try {
                        payload = objectMapper.writeValueAsBytes(changeSet);
                    } catch (JacksonException error) {
                        throw new IllegalStateException("Failed to serialize ChangeSet WAL payload", error);
                    }
                    if (payload.length > MAX_PAYLOAD_BYTES) {
                        throw new IllegalArgumentException("ChangeSet WAL payload is too large");
                    }
                    entries.add(new WalSerializedEntry(lsn, payload));
                }
                return appendSerializedLocked(segment, entries);
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /** 预序列化的 WAL 条目：LSN 与 JSON 载荷在锁外/聚合线程生成，刷盘只做写+force。 */
    public record WalSerializedEntry(long lsn, byte[] payload) { }

    /** 方法说明：分配下一条 WAL 序号，供 Group Commit 聚合线程预序列化时使用。 */
    public long nextLsn() {
        return lsnGenerator.getAsLong();
    }

    /** 方法说明：写入预序列化条目（聚合线程已生成 LSN 与载荷，刷盘只做写+force）。 */
    public List<Long> appendSerialized(int segment, List<WalSerializedEntry> entries) {
        if (entries == null || entries.isEmpty()) return List.of();
        validateSegment(segment);
        lifecycleLock.readLock().lock();
        try {
            synchronized (segmentLocks[segment]) {
                return appendSerializedLocked(segment, entries);
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    /**
     * 方法说明：写入已预序列化条目（要求调用方已持 segment 锁），供 Group Commit
     * 双缓冲流水线复用：聚合线程预序列化，刷盘线程独占写+force，两阶段可重叠。
     */
    private List<Long> appendSerializedLocked(int segment, List<WalSerializedEntry> entries) {
        if (entries.isEmpty()) return List.of();
        boolean capacityReserved = false;
        long estimatedBytes = 0L;
        try {
            FileChannel file = open(segment);
            List<Long> lsns = new ArrayList<>(entries.size());
            for (WalSerializedEntry entry : entries) {
                if (entry.payload().length > MAX_PAYLOAD_BYTES) {
                    throw new IllegalArgumentException("ChangeSet WAL payload is too large");
                }
                estimatedBytes = Math.addExact(estimatedBytes,
                        HEADER_BYTES + (long) entry.payload().length + TRAILER_BYTES);
                lsns.add(entry.lsn());
            }
            reserveCapacity(estimatedBytes);
            capacityReserved = true;
            // 批内合并为一次写入：逐条 file.write 会产生每记录一次系统调用，
            // 合并后整个批次一次 write 循环，减少 syscall 次数与分段写放大。
            // 批次总字节可能超过单 ByteBuffer 的 int 上限（防御：超大 payload/批次），
            // 按段切分写入，每段独立 write 循环，格式与单条写入完全一致。
            int chunkSize = Math.toIntExact(Math.min(estimatedBytes, Integer.MAX_VALUE));
            ByteBuffer batchBuffer = ByteBuffer.allocate(chunkSize);
            for (WalSerializedEntry entry : entries) {
                ByteBuffer record = recordBuffer(entry.lsn(), entry.payload());
                if (batchBuffer.remaining() < record.remaining()) {
                    batchBuffer.flip();
                    while (batchBuffer.hasRemaining()) {
                        file.write(batchBuffer);
                    }
                    batchBuffer.clear();
                }
                batchBuffer.put(record);
            }
            batchBuffer.flip();
            while (batchBuffer.hasRemaining()) {
                file.write(batchBuffer);
            }
            // force(true) 确保文件内容 AND 元数据（size）都持久化到存储设备。
            // 追加写场景下文件 size 是元数据，force(false) 跳过元数据刷盘可能导致
            // OS 崩溃后文件系统日志未提交新 size，追加的字节不可见 → 数据丢失。
            file.force(true);
            completeCapacityReservation(estimatedBytes);
            capacityReserved = false;
            replayIndex = null;
            return lsns;
        } catch (IOException error) {
            if (capacityReserved) releaseCapacityReservation(estimatedBytes);
            invalidateKnownWalBytes();
            throw new IllegalStateException("Failed to append local WAL segment=" + segment, error);
        } catch (RuntimeException error) {
            if (capacityReserved) releaseCapacityReservation(estimatedBytes);
            invalidateKnownWalBytes();
            throw error;
        }
    }

    @Override
    /** 方法说明：按实例分片和数据库 checkpoint 查询所有 WAL 段的未落库记录。 */
    public List<WalEntry> selectUnflushedSinceLsn(int shard, long sinceLsn) {
        validateShard(shard);
        return loadIndex().getOrDefault(shard, List.of()).stream()
                .filter(entry -> entry.lsn() > sinceLsn).toList();
    }

    @Override
    /** 方法说明：返回所有 WAL 段中存在未落库记录的实例分片。 */
    public List<Integer> selectUnflushedShardKeys() {
        return loadIndex().keySet().stream().sorted().toList();
    }

    /**
     * 方法说明：按各分片 MySQL checkpoint 回收 WAL 段的安全前缀。
     *
     * 只有当一个段开头的完整记录都满足 checkpoint(shard) >= record.lsn 时才会移除；
     * 遇到任意未刷盘记录就停止，保留该记录及之后的全部数据。这样不依赖规划中的
     * runtime_snapshot，也不会因某个分片尚未确认而误删其他分片的恢复日志。
     */
    @Override
    public long garbageCollect(Map<Integer, Long> flushedCheckpoints) {
        if (flushedCheckpoints == null || flushedCheckpoints.isEmpty()) {
            return 0L;
        }
        lifecycleLock.writeLock().lock();
        try {
            long removed = 0L;
            for (int segment = 0; segment < segmentCount; segment++) {
                synchronized (segmentLocks[segment]) {
                    removed += garbageCollectSegment(segment, flushedCheckpoints);
                }
            }
            if (removed > 0L) {
                replayIndex = null;
            }
            refreshKnownWalBytes();
            return removed;
        } catch (IOException error) {
            invalidateKnownWalBytes();
            throw new IllegalStateException("Failed to refresh local WAL capacity after GC", error);
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    @Override
    /** 方法说明：关闭所有 WAL 段文件句柄。 */
    public void close() {
        lifecycleLock.writeLock().lock();
        try {
            for (int segment = 0; segment < segmentCount; segment++) {
                synchronized (segmentLocks[segment]) {
                    FileChannel file = channels.remove(segment);
                    if (file == null) continue;
                    try {
                        file.close();
                    } catch (IOException error) {
                        throw new IllegalStateException("Failed to close local WAL segment=" + segment, error);
                    }
                }
            }
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    /** 方法说明：首次恢复时扫描每个段一次并建立按实例分片的内存索引。 */
    private Map<Integer, List<WalEntry>> loadIndex() {
        Map<Integer, List<WalEntry>> cached = replayIndex;
        if (cached != null) return cached;
        lifecycleLock.writeLock().lock();
        try {
            cached = replayIndex;
            if (cached != null) return cached;
            Map<Integer, List<WalEntry>> index = new HashMap<>();
            for (int segment = 0; segment < segmentCount; segment++) {
                synchronized (segmentLocks[segment]) { scanSegment(segment, index); }
            }
            index.replaceAll((ignored, entries) -> List.copyOf(entries));
            Map<Integer, List<WalEntry>> immutable = Map.copyOf(index);
            replayIndex = immutable;
            refreshKnownWalBytes();
            return immutable;
        } catch (IOException error) {
            throw new IllegalStateException("Failed to refresh local WAL capacity after recovery scan", error);
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    /** 方法说明：扫描单个 WAL 段并在坏尾处截断，保留前缀可恢复性。 */
    private void scanSegment(int segment, Map<Integer, List<WalEntry>> index) {
        Path path = pathOf(segment);
        if (!Files.exists(path)) return;
        try {
            FileChannel file = open(segment);
            long position = 0L;
            long size = file.size();
            while (position < size) {
                RecordResult result = readRecord(file, position, size);
                if (result == null) {
                    long truncatedBytes = size - position;
                    if (truncatedBytes > 0L) {
                        log.error("本地 WAL 段检测到损坏/撕裂尾部并截断，该区域记录未完成确认可安全丢弃 segment={} position={} size={} truncatedBytes={} path={}",
                                segment, position, size, truncatedBytes, path.getFileName());
                    }
                    file.truncate(position);
                    break;
                }
                position = result.nextPosition();
                ChangeSet changeSet = objectMapper.readValue(result.payload(), ChangeSet.class);
                changeSet.setLsn(result.lsn());
                changeSet.freeze();
                int shard = ShardHash.shardOf(changeSet.getInstanceId(), shardCount);
                index.computeIfAbsent(shard, ignored -> new ArrayList<>())
                        .add(new WalEntry(result.lsn(), shard, changeSet, Instant.now()));
            }
        } catch (IOException error) {
            throw new IllegalStateException("Failed to read local WAL segment=" + segment, error);
        }
    }

    /** 方法说明：读取段记录并只压缩已经被所有相关分片 checkpoint 覆盖的前缀。 */
    private long garbageCollectSegment(int segment, Map<Integer, Long> checkpoints) {
        Path path = pathOf(segment);
        if (!Files.exists(path)) return 0L;
        try {
            FileChannel file = open(segment);
            long size = file.size();
            long position = 0L;
            List<RawRecord> records = new ArrayList<>();
            // 顺序扫描段内完整记录并解析其所属分片，损坏尾记录直接放弃压缩
            while (position < size) {
                RecordResult result = readRecord(file, position, size);
                if (result == null) {
                    // 坏尾由正常扫描负责截断；GC 不碰不完整记录，避免扩大损坏范围。
                    return 0L;
                }
                ChangeSet changeSet = objectMapper.readValue(result.payload(), ChangeSet.class);
                int shard = ShardHash.shardOf(changeSet.getInstanceId(), shardCount);
                records.add(new RawRecord(result.lsn(), shard, result.payload()));
                position = result.nextPosition();
            }
            // 仅移除所有相关分片检查点均已覆盖的连续前缀
            int removeCount = 0;
            while (removeCount < records.size()) {
                RawRecord record = records.get(removeCount);
                long checkpoint = checkpoints.getOrDefault(record.shard(), -1L);
                if (checkpoint < record.lsn()) break;
                removeCount++;
            }
            if (removeCount == 0) return 0L;
            if (removeCount == records.size()) {
                recycleFullyFlushedSegment(file);
                return removeCount;
            }

            // 用新文件重写未覆盖尾记录并原子替换，保留原始 LSN 与 payload
            Path temporary = path.resolveSibling(path.getFileName() + ".gc-" + System.nanoTime());
            try {
                try (FileChannel replacement = FileChannel.open(temporary,
                        StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                    for (int i = removeCount; i < records.size(); i++) {
                        RawRecord record = records.get(i);
                        writeRecord(replacement, record.lsn(), record.payload());
                    }
                    replacement.force(true);
                }
                file.close();
                channels.remove(segment);
                try {
                    Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException notSupported) {
                    // 文件系统不支持原子替换（如部分网络盘）：回退普通替换并记录，便于确认部署环境能力
                    log.debug("WAL 文件原子替换不受支持，回退普通替换 path={}", path);
                    Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
                }
                return removeCount;
            } finally {
                Files.deleteIfExists(temporary);
            }
        } catch (IOException error) {
            throw new IllegalStateException("Failed to garbage collect local WAL segment=" + segment, error);
        }
    }

    /** 方法说明：整段记录均已被 checkpoint 覆盖时清空并复用原文件，避免删除/重建文件。 */
    private void recycleFullyFlushedSegment(FileChannel file) throws IOException {
        file.truncate(0L);
        file.position(0L);
        file.force(true);
    }

    /** 方法说明：获取或打开指定 WAL 段的读写通道，并将写位置定位到文件末尾。 */
    private FileChannel open(int segment) throws IOException {
        FileChannel current = channels.get(segment);
        if (current != null && current.isOpen()) return current;
        Files.createDirectories(directory);
        FileChannel created = FileChannel.open(pathOf(segment),
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        created.position(created.size());
        channels.put(segment, created);
        return created;
    }

    /** 方法说明：在写入前原子预留容量，允许不同 segment 并行写而不突破满盘保护。 */
    private void reserveCapacity(long estimatedBytes) throws IOException {
        synchronized (capacityLock) {
            if (walBytesUnknown && reservedWalBytes > 0L) {
                throw new IOException("WAL capacity accounting is recovering from a partial write");
            }
            if (knownWalBytes < 0L || walBytesUnknown) {
                knownWalBytes = scanWalBytes();
                walBytesUnknown = false;
            }
            long projectedBytes = Math.addExact(
                    Math.addExact(knownWalBytes, reservedWalBytes), estimatedBytes);
            long usableBytes = Files.getFileStore(directory).getUsableSpace();
            long projectedFreeBytes = usableBytes - Math.addExact(reservedWalBytes, estimatedBytes);
            if (projectedBytes > maxWalBytes || projectedFreeBytes < minFreeBytes) {
                throw new WalCapacityExceededException(
                        "local WAL capacity protected currentBytes=" + knownWalBytes
                                + " reservedBytes=" + reservedWalBytes
                                + " estimatedBytes=" + estimatedBytes
                                + " maxWalBytes=" + maxWalBytes
                                + " usableBytes=" + usableBytes
                                + " minFreeBytes=" + minFreeBytes);
            }
            reservedWalBytes = Math.addExact(reservedWalBytes, estimatedBytes);
        }
    }

    /** 方法说明：force 成功后把容量预留转为已持久化字节。 */
    private void completeCapacityReservation(long bytes) {
        synchronized (capacityLock) {
            reservedWalBytes -= bytes;
            if (!walBytesUnknown) {
                knownWalBytes = Math.addExact(knownWalBytes, bytes);
            }
        }
    }

    /** 方法说明：写入失败后释放预留并让下一次操作重新统计实际文件大小。 */
    private void releaseCapacityReservation(long bytes) {
        synchronized (capacityLock) {
            reservedWalBytes -= bytes;
        }
    }

    /** 方法说明：部分写入或恢复扫描异常时放弃缓存容量，避免账本掩盖实际文件状态。 */
    private void invalidateKnownWalBytes() {
        synchronized (capacityLock) {
            knownWalBytes = -1L;
            walBytesUnknown = true;
        }
    }

    /** 方法说明：GC/恢复完成后刷新总 WAL 字节数，后续并发追加继续使用精确预留。 */
    private void refreshKnownWalBytes() throws IOException {
        synchronized (capacityLock) {
            knownWalBytes = scanWalBytes();
            walBytesUnknown = false;
        }
    }

    /** 方法说明：只在容量账本失效或 GC/恢复边界扫描各 WAL 段一次。 */
    private long scanWalBytes() throws IOException {
        Files.createDirectories(directory);
        long currentBytes = 0L;
        for (int segment = 0; segment < segmentCount; segment++) {
            Path path = pathOf(segment);
            if (Files.exists(path)) {
                currentBytes = Math.addExact(currentBytes, Files.size(path));
            }
        }
        return currentBytes;
    }

    /** 方法说明：根据 WAL 段数量返回单段或多段模式下的文件路径。 */
    private Path pathOf(int segment) {
        return segmentCount == 1 ? directory.resolve("wal.log")
                : directory.resolve("wal-" + segment + ".log");
    }

    /** 方法说明：校验 WAL 段编号在合法范围内。 */
    private void validateSegment(int segment) {
        if (segment < 0 || segment >= segmentCount) throw new IllegalArgumentException("invalid WAL segment=" + segment);
    }

    /** 方法说明：校验分片编号在合法范围内。 */
    private void validateShard(int shard) {
        if (shard < 0 || shard >= shardCount) throw new IllegalArgumentException("invalid WAL shard=" + shard);
    }

    /** 方法说明：构造单条 WAL 记录并完整写入指定通道。 */
    private void writeRecord(FileChannel file, long lsn, byte[] payload) throws IOException {
        ByteBuffer record = recordBuffer(lsn, payload);
        while (record.hasRemaining()) file.write(record);
    }

    /** 方法说明：构造单条 WAL 记录（MAGIC + VERSION + length + LSN + payload + CRC），供批内合并写入复用。 */
    private ByteBuffer recordBuffer(long lsn, byte[] payload) {
        CRC32 crc = new CRC32();
        ByteBuffer checksum = ByteBuffer.allocate(Long.BYTES + payload.length);
        checksum.putLong(lsn).put(payload);
        crc.update(checksum.array());
        ByteBuffer record = ByteBuffer.allocate(HEADER_BYTES + payload.length + TRAILER_BYTES);
        record.putInt(MAGIC).putShort(VERSION).putInt(payload.length).putLong(lsn)
                .put(payload).putInt((int) crc.getValue()).flip();
        return record;
    }


    /** 方法说明：从指定位置读取一条 WAL 记录，校验魔数、版本、长度与 CRC，损坏或不完整时返回 null。 */
    private RecordResult readRecord(FileChannel file, long position, long size) throws IOException {
        if (size - position < HEADER_BYTES) return null;
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        readFully(file, header, position);
        header.flip();
        if (header.getInt() != MAGIC || header.getShort() != VERSION) return null;
        int payloadLength = header.getInt();
        long lsn = header.getLong();
        long total = HEADER_BYTES + (long) payloadLength + TRAILER_BYTES;
        if (payloadLength < 0 || payloadLength > MAX_PAYLOAD_BYTES || size - position < total) return null;
        ByteBuffer body = ByteBuffer.allocate(payloadLength + TRAILER_BYTES);
        readFully(file, body, position + HEADER_BYTES);
        body.flip();
        byte[] payload = new byte[payloadLength];
        body.get(payload);
        int expectedCrc = body.getInt();
        CRC32 crc = new CRC32();
        ByteBuffer checksum = ByteBuffer.allocate(Long.BYTES + payload.length);
        checksum.putLong(lsn).put(payload);
        crc.update(checksum.array());
        return (int) crc.getValue() == expectedCrc
                ? new RecordResult(lsn, payload, position + total) : null;
    }

    /** 方法说明：从指定文件位置循环读取填满缓冲区，遇到文件末尾提前结束则抛出异常。 */
    private void readFully(FileChannel file, ByteBuffer buffer, long position) throws IOException {
        while (buffer.hasRemaining()) {
            if (file.read(buffer, position + buffer.position()) < 0) throw new IOException("unexpected end of local WAL");
        }
    }

    /** 方法说明：WAL 记录解析结果：LSN、JSON 载荷与下一条记录偏移位置。 */
    private record RecordResult(long lsn, byte[] payload, long nextPosition) { }

    /** 方法说明：GC 重写段时保留原始 LSN、分片和已校验 payload。 */
    private record RawRecord(long lsn, int shard, byte[] payload) { }
}
