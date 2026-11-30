package com.dripps.voxyserver.server;

import com.dripps.voxyserver.Voxyserver;
import me.cortex.voxy.commonImpl.WorldIdentifier;
import net.minecraft.commands.CommandSourceStack;
import net.minecraft.network.chat.Component;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerLevel;
import net.minecraft.world.level.dimension.DimensionType;
import net.minecraft.world.level.storage.LevelResource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

public class WorldImportCoordinator {
    private final ServerLodEngine engine;
    private final LodStreamingService streamingService;

    private final Object lock = new Object();
    private final ArrayDeque<ImportRequest> queue = new ArrayDeque<>();

    private volatile ActiveImport activeImport;
    private volatile long activeRunId;
    private volatile long nextRunId = 1L;

    public WorldImportCoordinator(ServerLodEngine engine, LodStreamingService streamingService) {
        this.engine = engine;
        this.streamingService = streamingService;
    }

    public String getStatusSummary() {
        ActiveImport active = this.activeImport;
        synchronized (this.lock) {
            int queued = this.queue.size();
            if (active == null) {
                if (queued == 0) {
                    return "no import is running";
                }
                return "queued " + queued + " dimension(s)";
            }

            int done = active.processedChunks.get();
            long elapsedMs = Math.max(1L, System.currentTimeMillis() - active.startedAtMs);
            double cps = active.cps;

            String base = "running "
                    + active.dimensionId
                    + " "
                    + done
                    + " chunks"
                    + " at " + String.format("%.1f", cps) + " c/s"
                    + " in "
                    + formatDuration(elapsedMs);

            if (queued > 0) {
                base += ", " + queued + " queued";
            }
            return base + "; " + active.importer.summary();
        }
    }

    public boolean startAll(CommandSourceStack source, boolean force) {
        MinecraftServer server = source.getServer();
        List<ImportRequest> requests = new ArrayList<>();

        for (ServerLevel level : server.getAllLevels()) {
            Path regionPath = getRegionPath(server, level);
            if (!Files.isDirectory(regionPath)) {
                continue;
            }
            requests.add(new ImportRequest(server, level, regionPath, source, force));
        }

        if (requests.isEmpty()) {
            source.sendFailure(Component.literal("no importable regoion folders found"));
            return false;
        }

        String dimensions = requests.stream()
                .map(request -> request.dimensionId)
                .toList()
                .toString();

        long runId;
        synchronized (this.lock) {
            if (this.activeImport != null || this.activeRunId != 0L) {
                source.sendFailure(Component.literal("an import is already running"));
                return false;
            }
            runId = this.nextRunId++;
            this.activeRunId = runId;
            this.queue.clear();
            this.queue.addAll(requests);
        }

        source.sendSuccess(() -> Component.literal("queued import for " + requests.size() + " dimension(s): " + dimensions), true);
        this.startNext(runId);
        return true;
    }

    public boolean startCurrent(CommandSourceStack source, boolean force) {
        if (!(source.getEntity() instanceof net.minecraft.server.level.ServerPlayer player)) {
            source.sendFailure(Component.literal("current can only be used by a player"));
            return false;
        }
        return this.startDimension(source, player.level(), force);
    }

    public boolean startDimension(CommandSourceStack source, ServerLevel level, boolean force) {
        MinecraftServer server = source.getServer();
        Path regionPath = getRegionPath(server, level);
        if (!Files.isDirectory(regionPath)) {
            source.sendFailure(Component.literal("no region folder found for " + level.dimension().identifier()));
            return false;
        }

        long runId;
        synchronized (this.lock) {
            if (this.activeImport != null || this.activeRunId != 0L) {
                source.sendFailure(Component.literal("an import is already running"));
                return false;
            }
            runId = this.nextRunId++;
            this.activeRunId = runId;
            this.queue.clear();
            this.queue.addLast(new ImportRequest(server, level, regionPath, source, force));
        }

        source.sendSuccess(() -> Component.literal("queued import for " + level.dimension().identifier()), true);
        this.startNext(runId);
        return true;
    }

    public boolean cancel(CommandSourceStack source) {
        ActiveImport active;
        int removed;
        synchronized (this.lock) {
            active = this.activeImport;
            removed = this.queue.size();
            this.queue.clear();
            this.activeRunId = 0L;
        }

        if (active == null) {
            if (removed == 0) {
                source.sendFailure(Component.literal("no import is running"));
                return false;
            }
            source.sendSuccess(() -> Component.literal("cleared queued imports"), true);
            return true;
        }

        active.cancelled = true;
        active.importer.shutdown();
        source.sendSuccess(() -> Component.literal("cancelled import for " + active.dimensionId), true);
        return true;
    }

    public void shutdown() {
        ActiveImport active;
        synchronized (this.lock) {
            this.queue.clear();
            this.activeRunId = 0L;
            active = this.activeImport;
        }
        if (active != null) {
            active.cancelled = true;
            active.importer.shutdown();
        }
    }

    private void startNext(long runId) {
        ImportRequest request;
        synchronized (this.lock) {
            if (runId != this.activeRunId || this.activeImport != null) {
                return;
            }
            request = this.queue.pollFirst();
            if (request == null) {
                this.activeRunId = 0L;
                return;
            }
        }

        WorldIdentifier worldId = WorldIdentifier.of(request.level);
        if (worldId == null) {
            request.server.execute(() -> {
                sendFailure(request.source, "could not make up one's mind voxy world for " + request.dimensionId);
                this.onImportFinished(runId, null, request, false, 0);
            });
            return;
        }

        var world = this.engine.getOrCreate(worldId, request.level.dimension().identifier());
        if (world == null) {
            request.server.execute(() -> {
                sendFailure(request.source, "could not create voxy world for " + request.dimensionId);
                this.onImportFinished(runId, null, request, false, 0);
            });
            return;
        }

        ResumableWorldImporter importer = new ResumableWorldImporter(
                world, request.level, request.regionPath, this.engine.importCheckpointPath(worldId), request.force);

        ActiveImport active = new ActiveImport(request, importer);
        synchronized (this.lock) {
            if (runId != this.activeRunId) {
                importer.shutdown();
                return;
            }
            this.activeImport = active;
        }

        request.server.execute(() -> {
            sendSuccess(request.source, "starting import for " + request.dimensionId);
        });

        importer.runImport(
                (finished, outOf) -> {
                    active.processedChunks.set(finished);

                    if (com.dripps.voxyserver.util.ServerStatsTracker.INSTANCE != null) {
                        com.dripps.voxyserver.util.ServerStatsTracker.INSTANCE.markVoxelized();
                    }

                    long now = System.currentTimeMillis();
                    long elapsed = now - active.lastUpdateMs;
                    if (elapsed < 1000L) {
                        return;
                    }
                    int delta = finished - active.lastSnapshotChunks;
                    double cps = delta / (elapsed / 1000.0);
                    active.cps = cps;
                    active.lastSnapshotChunks = finished;
                    active.lastUpdateMs = now;

                    String cpsStr = String.format("%.1f", cps);
                    String regions = active.importer.summary();

                    request.server.execute(() -> {
                        String msg = "importing "
                                + active.dimensionId
                                + " "
                                + finished
                                + " chunks at "
                                + cpsStr
                                + " c/s"
                                + "; " + regions;
                        sendSuccess(request.source, msg);
                    });
                },
                total -> request.server.execute(() -> this.onImportFinished(runId, active, request, importer.isCompleted(), total))
        );
    }

    private void onImportFinished(long runId, ActiveImport active, ImportRequest request, boolean completed, int totalChunks) {
        boolean cancelled = active != null && active.cancelled;

        synchronized (this.lock) {
            if (this.activeImport != null && Objects.equals(this.activeImport, active)) {
                this.activeImport = null;
            }
        }

        if (completed && !cancelled) {
            this.streamingService.clearDimensionForReadyPlayers(request.level);
            boolean warnings = active.importer.hasWarnings();
            String msg = "finished import" + (warnings ? " with warnings" : "") + " for "
                    + request.dimensionId
                    + " with "
                    + totalChunks
                    + " chunks; " + active.importer.summary();
            if (warnings) {
                sendFailure(request.source, msg);
            } else {
                sendSuccess(request.source, msg);
            }
            this.startNext(runId);
            return;
        }

        if (cancelled) {
            String msg = "import cancelled for " + request.dimensionId;
            sendSuccess(request.source, msg);
        } else {
            String msg = "import ended early for " + request.dimensionId
                    + (active == null ? "" : "; " + active.importer.summary());
            sendFailure(request.source, msg);
        }

        synchronized (this.lock) {
            this.queue.clear();
            if (this.activeRunId == runId) {
                this.activeRunId = 0L;
            }
        }
    }

    private static Path getRegionPath(MinecraftServer server, ServerLevel level) {
        return DimensionType.getStorageFolder(level.dimension(), server.getWorldPath(LevelResource.ROOT))
                .resolve("region");
    }

    private static void sendSuccess(CommandSourceStack source, String message) {
        source.sendSuccess(() -> Component.literal(message), true);
    }

    private static void sendFailure(CommandSourceStack source, String message) {
        source.sendFailure(Component.literal(message));
    }

    private static String formatDuration(long elapsedMs) {
        long seconds = elapsedMs / 1000L;
        long minutes = seconds / 60L;
        long remSeconds = seconds % 60L;
        if (minutes > 0) {
            return minutes + "m " + remSeconds + "s";
        }
        return Math.max(1L, seconds) + "s";
    }

    private static final class ImportRequest {
        private final MinecraftServer server;
        private final ServerLevel level;
        private final Path regionPath;
        private final CommandSourceStack source;
        private final String dimensionId;
        private final boolean force;

        private ImportRequest(MinecraftServer server, ServerLevel level, Path regionPath, CommandSourceStack source, boolean force) {
            this.server = server;
            this.level = level;
            this.regionPath = regionPath;
            this.source = source;
            this.force = force;
            this.dimensionId = level.dimension().identifier().toString().toLowerCase(Locale.ROOT);
        }
    }

    private static final class ActiveImport {
        private final ResumableWorldImporter importer;
        private final String dimensionId;
        private final long startedAtMs;
        private final AtomicInteger processedChunks = new AtomicInteger();
        private volatile long lastUpdateMs;
        private volatile int lastSnapshotChunks;
        private volatile double cps;
        private volatile boolean cancelled;

        private ActiveImport(ImportRequest request, ResumableWorldImporter importer) {
            this.importer = importer;
            this.dimensionId = request.dimensionId;
            this.startedAtMs = System.currentTimeMillis();
            this.lastUpdateMs = this.startedAtMs;
        }
    }
}
