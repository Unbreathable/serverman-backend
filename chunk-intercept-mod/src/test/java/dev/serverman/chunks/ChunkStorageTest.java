package dev.serverman.chunks;

import java.io.*;
import java.net.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.List;
import java.util.concurrent.*;
import net.fabricmc.api.ModInitializer;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.visitors.CollectToTag;
import net.minecraft.world.level.*;
import net.minecraft.world.level.chunk.storage.*;

public class ChunkStorageTest implements ModInitializer {
    private static final ChunkPos POS = new ChunkPos(-3, 12);
    private final CompletableFuture<Void> received = new CompletableFuture<>();
    private final CompletableFuture<Void> acknowledge = new CompletableFuture<>();

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError();
    }

    @Override
    public void onInitialize() {
        try {
            run();
            System.out.println("Chunk storage smoke test passed");
            System.exit(0);
        } catch (Throwable error) {
            error.printStackTrace();
            System.exit(1);
        }
    }

    private void run() throws Exception {
        Path path = Path.of("test.sock");
        Path root = Files.createTempDirectory(Path.of("."), "world");
        try (var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(UnixDomainSocketAddress.of(path));
            var helper = Executors.newVirtualThreadPerTaskExecutor();
            var handled = helper.submit(() -> {
                try (var peer = server.accept()) {
                    terrain(peer);
                    receiveBatch(peer);
                }
                try (var peer = server.accept()) {
                    multiplex(peer);
                }
                return null;
            });

            var tag = new CompoundTag();
            tag.putString("sample", "hello");
            for (String type : List.of("chunk", "entities", "poi")) {
                Path dir = root.resolve(type);
                var info = new RegionStorageInfo("test", Level.NETHER, type);
                try (var storage = new RegionFileStorage(info, dir, false)) {
                    if (type.equals("chunk")) {
                        var chunks = ((BatchAccess) (Object) storage).servermanChunks();
                        chunks.queue(POS);
                        chunks.queue(new ChunkPos(-2, 12));
                        check(storage.read(POS) == null);
                        check(storage.read(new ChunkPos(-2, 12)) == null);
                    }
                    storage.write(POS, tag);
                    check(tag.equals(storage.read(POS)));
                    var visitor = new CollectToTag();
                    storage.scanChunk(POS, visitor);
                    check(tag.equals(visitor.getResult()));
                    storage.write(POS, null);
                    check(storage.read(POS) == null);
                }
                check(Files.exists(dir.resolve("r.-1.0.mca")) == !type.equals("chunk"));
            }
            saveBatch(root, tag);
            try (var client = new ChunkSocket(path.toString())) {
                var first = helper.submit(() -> client.get("a"));
                var second = helper.submit(() -> client.get("b"));
                check(first.get()[0] == 'a');
                check(second.get()[0] == 'b');
                var batch = client.batchGet(List.of("a", "b"));
                check(batch[0] == null && batch[1][0] == 'b');
                try {
                    client.get("error");
                    throw new AssertionError("Expected helper failure");
                } catch (IOException expected) {
                    check(expected.getCause().getMessage().contains("status 2"));
                }
            }
            handled.get(5, TimeUnit.SECONDS);
            helper.close();
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private void saveBatch(Path root, CompoundTag tag) throws Exception {
        var info = new RegionStorageInfo("test", Level.OVERWORLD, "chunk");
        try (var worker = new IOWorker(info, root.resolve("region"), false) {}) {
            // Hold the first supplier until the other foreground tasks are queued.
            var start = new CompletableFuture<Void>();
            var saves = new java.util.ArrayList<CompletableFuture<Void>>();
            for (int i = 0; i < 512; i++) {
                saves.add(worker.store(new ChunkPos(i, 0), () -> {
                    start.join();
                    return tag;
                }));
            }
            var flush = worker.synchronize(true);
            start.complete(null);
            try {
                received.get(10, TimeUnit.SECONDS);
                check(!flush.isDone());
                check(saves.stream().noneMatch(CompletableFuture::isDone));
            } finally {
                acknowledge.complete(null);
            }
            flush.get(10, TimeUnit.SECONDS);
            for (var save : saves) save.get(10, TimeUnit.SECONDS);

            var retryStart = new CompletableFuture<Void>();
            var first = worker.store(POS, () -> {
                retryStart.join();
                return tag;
            });
            var second = worker.store(new ChunkPos(-2, 12), tag);
            var failedFlush = worker.synchronize(true);
            retryStart.complete(null);
            for (var future : List.of(first, second, failedFlush)) {
                try {
                    future.get(10, TimeUnit.SECONDS);
                    throw new AssertionError("Failed batch was acknowledged");
                } catch (ExecutionException expected) {
                    check(expected.getCause() instanceof IOException);
                }
            }
        }
    }

    private void receiveBatch(SocketChannel peer) throws IOException {
        var in = new DataInputStream(Channels.newInputStream(peer));
        var out = new DataOutputStream(Channels.newOutputStream(peer));
        check(in.readByte() == 5);
        int id = in.readInt();
        check(in.readUnsignedShort() == 512);
        for (int i = 0; i < 512; i++) {
            check(key(in).equals("virtual:chunk:overworld:" + i + ":0"));
            var bytes = in.readNBytes(in.readInt());
            var tag = net.minecraft.nbt.NbtIo.readCompressed(new ByteArrayInputStream(bytes), net.minecraft.nbt.NbtAccounter.unlimitedHeap());
            check(tag.getStringOr("sample", "").equals("hello"));
        }
        received.complete(null);
        acknowledge.join();
        out.writeInt(id);
        out.writeByte(0);

        check(in.readByte() == 5);
        int failedId = in.readInt();
        check(in.readUnsignedShort() == 2);
        for (int i = 0; i < 2; i++) {
            key(in);
            in.skipNBytes(in.readInt());
        }
        out.writeInt(failedId);
        out.writeByte(2);
    }

    private static String key(DataInputStream in) throws IOException {
        return new String(in.readNBytes(in.readUnsignedShort()), StandardCharsets.UTF_8);
    }

    private static void terrain(SocketChannel peer) throws IOException {
        var in = new DataInputStream(Channels.newInputStream(peer));
        var out = new DataOutputStream(Channels.newOutputStream(peer));
        check(in.readByte() == 4);
        int batchId = in.readInt();
        check(in.readUnsignedShort() == 2);
        check(key(in).equals("virtual:chunk:the_nether:-3:12"));
        check(key(in).equals("virtual:chunk:the_nether:-2:12"));
        out.writeInt(batchId);
        out.write(new byte[]{0, 0, 2, 0, 0});

        byte[] stored = null;
        for (int op : new int[]{2, 1, 3, 1}) {
            check(in.readUnsignedByte() == op);
            int id = in.readInt();
            check(key(in).equals("virtual:chunk:the_nether:-3:12"));
            if (op == 2) {
                stored = in.readNBytes(in.readInt());
                check(stored.length >= 2 && stored[0] == 0x1f && stored[1] == (byte) 0x8b);
            }
            if (op == 3) stored = null;
            out.writeInt(id);
            out.writeByte(op == 1 && stored == null ? 1 : 0);
            if (op == 1 && stored != null) {
                out.writeInt(stored.length);
                out.write(stored);
            }
        }
    }

    private static void multiplex(SocketChannel peer) throws IOException {
        var in = new DataInputStream(Channels.newInputStream(peer));
        var out = new DataOutputStream(Channels.newOutputStream(peer));
        int[] ids = new int[2];
        String[] keys = new String[2];
        for (int i = 0; i < 2; i++) {
            check(in.readByte() == 1);
            ids[i] = in.readInt();
            keys[i] = key(in);
        }
        for (int i = 1; i >= 0; i--) {
            out.writeInt(ids[i]);
            out.writeByte(0);
            out.writeInt(1);
            out.writeByte(keys[i].charAt(0));
        }
        check(in.readByte() == 4);
        int id = in.readInt();
        check(in.readUnsignedShort() == 2);
        check(key(in).equals("a") && key(in).equals("b"));
        out.writeInt(id);
        out.write(new byte[]{0, 0, 2, 0, 1, 0, 0, 0, 1, 'b'});
        check(in.readByte() == 1);
        out.writeInt(in.readInt());
        check(key(in).equals("error"));
        out.writeByte(2);
    }
}
