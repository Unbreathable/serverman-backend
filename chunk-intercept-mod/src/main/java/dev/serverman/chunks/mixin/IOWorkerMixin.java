package dev.serverman.chunks.mixin;

import dev.serverman.chunks.BatchAccess;
import dev.serverman.chunks.ChunkStorage;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.IOWorker;
import net.minecraft.world.level.chunk.storage.RegionFileStorage;
import org.spongepowered.asm.mixin.*;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfoReturnable;

@Mixin(IOWorker.class)
abstract class IOWorkerMixin {
    @Shadow @Final private RegionFileStorage storage;

    @Shadow @Final private SequencedMap<ChunkPos, PendingStoreAccessor> pendingWrites;
    @Shadow protected abstract void tellStorePending();

    // Drain consecutive saves on the vanilla worker. Keep deletes in their
    // original position and let vanilla handle single writes and deletes.
    @Inject(method = "storePendingChunk", at = @At("HEAD"), cancellable = true)
    private void servermanSave(CallbackInfo callback) {
        if (pendingWrites.size() < 2 || !ChunkStorage.enabled(storage.info())) return;

        var saves = new LinkedHashMap<ChunkPos, CompoundTag>();
        for (var entry : pendingWrites.entrySet()) {
            CompoundTag tag = entry.getValue().servermanData();
            if (tag == null) break;
            saves.put(entry.getKey(), tag);
            if (saves.size() == ChunkStorage.BATCH_SIZE) break;
        }
        if (saves.size() < 2) return;

        callback.cancel();
        var results = new ArrayList<CompletableFuture<Void>>(saves.size());
        for (var pos : saves.keySet()) results.add(pendingWrites.remove(pos).servermanResult());
        try {
            ((BatchAccess) (Object) storage).servermanChunks().writeBatch(storage.info(), saves);
            results.forEach(result -> result.complete(null));
        } catch (Exception error) {
            results.forEach(result -> result.completeExceptionally(error));
        } finally {
            tellStorePending();
        }
    }

    // Only announce demand. Vanilla still resolves pending writes before each read.
    @Inject(method = "loadAsync", at = @At("HEAD"))
    private void servermanQueue(ChunkPos pos, CallbackInfoReturnable<CompletableFuture<Optional<CompoundTag>>> result) {
        if (ChunkStorage.enabled(storage.info())) {
            ((BatchAccess) (Object) storage).servermanChunks().queue(pos);
        }
    }

    // Vanilla visits all 32x32 positions, waiting for each scan before issuing the next.
    @Inject(method = "createOldDataForRegion", at = @At("HEAD"))
    private void servermanRegion(int x, int z, CallbackInfoReturnable<CompletableFuture<BitSet>> result) {
        if (ChunkStorage.enabled(storage.info())) {
            var chunks = ((BatchAccess) (Object) storage).servermanChunks();
            ChunkPos.rangeClosed(ChunkPos.minFromRegion(x, z), ChunkPos.maxFromRegion(x, z))
                    .forEach(chunks::queueScan);
        }
    }
}
