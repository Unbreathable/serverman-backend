package dev.serverman.chunks;

import java.io.*;
import java.util.*;
import net.minecraft.nbt.*;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;

public final class ChunkStorage {
    private static final String PATH = System.getenv("SERVERMAN_CHUNK_SOCK");
    private static ChunkSocket socket;
    private static IOException connectionFailure;

    public static final int BATCH_SIZE = 512;
    private static final int MAX_KEYS = 8192;
    private static final int CACHE_BYTES = 32 * 1024 * 1024;

    // Producers run on game threads. Never hold this lock during socket I/O.
    private final LinkedHashSet<ChunkPos> queued = new LinkedHashSet<>();
    private final LinkedHashSet<ChunkPos> scans = new LinkedHashSet<>();
    private final LinkedHashMap<ChunkPos, byte[]> cache = new LinkedHashMap<>();
    private int cachedBytes;

    public void queue(ChunkPos pos) {
        synchronized (queued) {
            if (queued.size() < MAX_KEYS) queued.add(pos);
        }
    }

    public void queueScan(ChunkPos pos) {
        synchronized (queued) {
            if (scans.size() == MAX_KEYS) scans.removeFirst();
            scans.add(pos);
        }
    }

    // The region worker serializes reads, scans and writes for this storage.
    // Cache misses too, since generation scans often revisit absent chunks.
    private byte[] fetch(RegionStorageInfo info, ChunkPos pos, boolean scanning) throws IOException {
        var batch = new LinkedHashSet<ChunkPos>();
        synchronized (queued) {
            queued.remove(pos);
            if (scanning) scans.remove(pos);
            if (cache.containsKey(pos)) return cache.get(pos);
            batch.add(pos);
            while (!queued.isEmpty() && batch.size() < BATCH_SIZE) {
                ChunkPos next = queued.removeFirst();
                if (!cache.containsKey(next)) batch.add(next);
            }
            // A scan can outlive a prefetched entry. Keep the hint until its
            // visitor runs so evicted entries can be fetched together again.
            if (scanning) {
                for (ChunkPos next : scans) {
                    if (batch.size() == BATCH_SIZE) break;
                    if (!cache.containsKey(next)) batch.add(next);
                }
            }
        }

        if (batch.size() == 1) {
            byte[] data = client().get(key(info, pos));
            remember(pos, data);
            return data;
        }
        var keys = batch.stream().map(p -> key(info, p)).toList();
        byte[][] result = client().batchGet(keys);
        int i = 0;
        for (ChunkPos next : batch) remember(next, result[i++]);
        return result[0];
    }

    private void remember(ChunkPos pos, byte[] data) {
        cache.put(pos, data);
        if (data != null) cachedBytes += data.length;
        while (cache.size() > MAX_KEYS || cachedBytes > CACHE_BYTES) {
            byte[] removed = cache.pollFirstEntry().getValue();
            if (removed != null) cachedBytes -= removed.length;
        }
    }

    public static boolean enabled(RegionStorageInfo info) {
        return PATH != null && "chunk".equals(info.type());
    }

    private static synchronized ChunkSocket client() throws IOException {
        if (socket == null) {
            if (connectionFailure != null) throw new IOException("Chunk helper unavailable", connectionFailure);
            try {
                socket = new ChunkSocket(PATH);
            } catch (IOException e) {
                connectionFailure = e;
                throw e;
            }
        }
        return socket;
    }

    static String key(RegionStorageInfo info, ChunkPos pos) {
        var id = info.dimension().identifier();
        String dimension = id.getNamespace().equals("minecraft") ? id.getPath() : id.toString();
        return "virtual:chunk:" + dimension + ":" + pos.x() + ":" + pos.z();
    }

    public CompoundTag read(RegionStorageInfo info, ChunkPos pos) throws IOException {
        byte[] data = fetch(info, pos, false);
        if (data == null) return null;
        return NbtIo.read(new DataInputStream(new ByteArrayInputStream(data)));
    }

    public void scan(RegionStorageInfo info, ChunkPos pos, StreamTagVisitor visitor) throws IOException {
        byte[] data = fetch(info, pos, true);
        if (data != null) {
            NbtIo.parse(new DataInputStream(new ByteArrayInputStream(data)), visitor, NbtAccounter.unlimitedHeap());
        }
    }

    private void invalidate(ChunkPos pos) {
        byte[] previous = cache.remove(pos);
        if (previous != null) cachedBytes -= previous.length;
    }

    private static byte[] encode(CompoundTag tag) throws IOException {
        var buffer = new ByteArrayOutputStream();
        NbtIo.write(tag, new DataOutputStream(buffer));
        return buffer.toByteArray();
    }

    public void write(RegionStorageInfo info, ChunkPos pos, CompoundTag tag) throws IOException {
        invalidate(pos);
        if (tag == null) {
            client().delete(key(info, pos));
        } else {
            client().put(key(info, pos), encode(tag));
        }
    }

    public void writeBatch(RegionStorageInfo info, Map<ChunkPos, CompoundTag> saves) throws IOException {
        var keys = new ArrayList<String>();
        var chunks = new ArrayList<byte[]>();
        long bytes = 0;
        for (var entry : saves.entrySet()) {
            var pos = entry.getKey();
            invalidate(pos);
            byte[] data = encode(entry.getValue());
            if (!keys.isEmpty() && bytes + data.length > CACHE_BYTES) {
                client().batchPut(keys, chunks);
                keys.clear();
                chunks.clear();
                bytes = 0;
            }
            keys.add(key(info, pos));
            chunks.add(data);
            bytes += data.length;
        }
        client().batchPut(keys, chunks);
    }
}
