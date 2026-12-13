package dev.serverman.chunks.mixin;

import java.util.concurrent.CompletableFuture;
import net.minecraft.nbt.CompoundTag;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.gen.Accessor;

@Mixin(targets = "net.minecraft.world.level.chunk.storage.IOWorker$PendingStore")
public interface PendingStoreAccessor {
    @Accessor("data") CompoundTag servermanData();
    @Accessor("result") CompletableFuture<Void> servermanResult();
}
