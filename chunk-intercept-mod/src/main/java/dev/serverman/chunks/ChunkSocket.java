package dev.serverman.chunks;

import java.io.*;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.*;

final class ChunkSocket implements Closeable {
    private static final int GET = 1, PUT = 2, DELETE = 3, BATCH_GET = 4, BATCH_PUT = 5;
    private static final int OK = 0, NOT_FOUND = 1;
    private static final int MAX_BYTES = 512 * 1024 * 1024;

    private record Request(int op, int count, CompletableFuture<byte[][]> result) {}

    private final ConcurrentMap<Integer, Request> pending = new ConcurrentHashMap<>();
    private final SocketChannel channel;
    private final DataInputStream in;
    private final DataOutputStream out;
    private int nextId;

    ChunkSocket(String path) throws IOException {
        channel = SocketChannel.open(StandardProtocolFamily.UNIX);
        try {
            channel.connect(UnixDomainSocketAddress.of(path));
            in = new DataInputStream(new BufferedInputStream(Channels.newInputStream(channel)));
            out = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(channel)));
            Thread.ofPlatform().daemon().name("Serverman chunk responses").start(this::receive);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    byte[] get(String key) throws IOException {
        return exchange(GET, List.of(key), null)[0];
    }

    byte[][] batchGet(List<String> keys) throws IOException {
        return exchange(BATCH_GET, keys, null);
    }

    void put(String key, byte[] data) throws IOException {
        exchange(PUT, List.of(key), List.of(data));
    }

    void batchPut(List<String> keys, List<byte[]> chunks) throws IOException {
        exchange(BATCH_PUT, keys, chunks);
    }

    void delete(String key) throws IOException {
        exchange(DELETE, List.of(key), null);
    }

    private byte[][] exchange(int op, List<String> keys, List<byte[]> data) throws IOException {
        if (keys.isEmpty() || keys.size() > ChunkStorage.BATCH_SIZE) throw new IOException("Invalid key count");
        if (data != null && (data.size() != keys.size() || data.stream().mapToLong(d -> d.length).sum() > MAX_BYTES)) {
            throw new IOException("Invalid write batch");
        }
        var request = new Request(op, keys.size(), new CompletableFuture<>());
        try {
            send(request, keys, data);
            return request.result.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted waiting for chunk response");
        } catch (ExecutionException e) {
            throw new IOException("Chunk operation " + op + " failed for " + keys.getFirst(), e.getCause());
        } catch (IOException e) {
            fail(e);
            throw e;
        }
    }

    // Serialize complete frames only. Other workers can submit while we await a reply.
    private synchronized void send(Request request, List<String> keys, List<byte[]> data) throws IOException {
        int id;
        do {
            id = nextId++;
        } while (pending.putIfAbsent(id, request) != null);
        if (!channel.isOpen()) throw new EOFException("Chunk socket closed");
        request.result.orTimeout(30, TimeUnit.SECONDS).whenComplete((value, error) -> {
            if (error instanceof TimeoutException) fail(new IOException("Chunk socket timeout", error));
        });
        out.writeByte(request.op);
        out.writeInt(id);
        if (request.op == BATCH_GET || request.op == BATCH_PUT) out.writeShort(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            byte[] bytes = keys.get(i).getBytes(StandardCharsets.UTF_8);
            if (bytes.length == 0 || bytes.length > 512) throw new IOException("Chunk key too long");
            out.writeShort(bytes.length);
            out.write(bytes);
            if (data != null) {
                byte[] chunk = data.get(i);
                out.writeInt(chunk.length);
                out.write(chunk);
            }
        }
        out.flush();
    }

    private void receive() {
        try {
            while (true) {
                int id = in.readInt();
                Request request = pending.get(id);
                if (request == null) throw new IOException("Unknown chunk request " + id);
                byte[][] result = response(request);
                pending.remove(id);
                request.result.complete(result);
            }
        } catch (IOException e) {
            fail(e);
        }
    }

    private byte[][] response(Request request) throws IOException {
        int status = in.readUnsignedByte();
        byte[][] result = new byte[request.count][];
        if (status == NOT_FOUND && (request.op == GET || request.op == DELETE)) return result;
        if (status != OK) throw new IOException("Chunk helper returned status " + status);

        if (request.op == GET) {
            result[0] = payload(MAX_BYTES);
        } else if (request.op == BATCH_GET) {
            if (in.readUnsignedShort() != request.count) throw new IOException("Wrong batch size");
            int remaining = MAX_BYTES;
            for (int i = 0; i < result.length; i++) {
                int found = in.readUnsignedByte();
                if (found == 0) continue;
                if (found != 1) throw new IOException("Invalid batch flag");
                result[i] = payload(remaining);
                remaining -= result[i].length;
            }
        }
        return result;
    }

    private byte[] payload(int limit) throws IOException {
        int size = in.readInt();
        if (size < 0 || size > limit) throw new IOException("Invalid chunk payload size");
        byte[] data = new byte[size];
        in.readFully(data);
        return data;
    }

    // A lost write acknowledgement leaves storage state uncertain. Require a restart.
    private void fail(IOException error) {
        try {
            channel.close();
        } catch (IOException e) {
            error.addSuppressed(e);
        }
        pending.forEach((id, request) -> request.result.completeExceptionally(error));
        pending.clear();
    }

    public void close() {
        fail(new EOFException("Chunk socket closed"));
    }
}
