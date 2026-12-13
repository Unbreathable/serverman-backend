package dev.serverman.chunks.mixin;

import dev.serverman.chunks.ChunkStorage;
import dev.serverman.chunks.BatchAccess;
import java.io.IOException;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.StreamTagVisitor;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionFileStorage;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;
import org.spongepowered.asm.mixin.*;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfoReturnable;

@Mixin(RegionFileStorage.class)
abstract class RegionFileStorageMixin implements BatchAccess {
    @Unique private final ChunkStorage servermanStorage = new ChunkStorage();

    @Override
    public ChunkStorage servermanChunks() {
        return servermanStorage;
    }

    @Shadow @Final private RegionStorageInfo info;

    @Inject(method = "read", at = @At("HEAD"), cancellable = true)
    private void servermanRead(ChunkPos pos, CallbackInfoReturnable<CompoundTag> result) throws IOException {
        if (ChunkStorage.enabled(info)) {
            result.setReturnValue(servermanStorage.read(info, pos));
        }
    }

    @Inject(method = "scanChunk", at = @At("HEAD"), cancellable = true)
    private void servermanScan(ChunkPos pos, StreamTagVisitor visitor, CallbackInfo callback) throws IOException {
        if (ChunkStorage.enabled(info)) {
            servermanStorage.scan(info, pos, visitor);
            callback.cancel();
        }
    }

    @Inject(method = "write", at = @At("HEAD"), cancellable = true)
    private void servermanWrite(ChunkPos pos, CompoundTag tag, CallbackInfo callback) throws IOException {
        if (ChunkStorage.enabled(info)) {
            servermanStorage.write(info, pos, tag);
            callback.cancel();
        }
    }
}
