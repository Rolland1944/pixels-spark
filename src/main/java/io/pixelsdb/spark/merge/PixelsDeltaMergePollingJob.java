package io.pixelsdb.spark.merge;

import io.pixelsdb.spark.config.PixelsSparkConfig;
import io.pixelsdb.spark.source.PixelsPollingBatchFetcher;
import io.pixelsdb.spark.source.PixelsSourceOptions;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public final class PixelsDeltaMergePollingJob
{
    private static final Logger LOG = LoggerFactory.getLogger(PixelsDeltaMergePollingJob.class);
    private static final long WORKER_RETRY_SLEEP_MS = 1000L;
    private static final String POLLER_PARALLELISM_ENV = "PIXELS_SOURCE_POLLER_PARALLELISM";
    private static final int DEFAULT_POLLER_PARALLELISM = 16;

    private PixelsDeltaMergePollingJob()
    {
    }

    public static void run(SparkSession spark, PixelsDeltaMergeOptions options)
    {
        PixelsSourceOptions sourceOptions = new PixelsSourceOptions(toSourceOptions(options));
        List<Integer> buckets = PixelsPollingBatchFetcher.buckets(sourceOptions);
        int pollerParallelism = resolvePollerParallelism(buckets.size());
        int maxPendingBatches = Math.max(1, PixelsSparkConfig.instance()
                .getIntOrDefault(PixelsSparkConfig.DELTA_MAX_PENDING_BATCHES, 8));
        BlockingQueue<EmittedBatch> emittedBatches = new LinkedBlockingQueue<>(maxPendingBatches);
        List<List<Integer>> bucketGroups = groupBuckets(buckets, pollerParallelism);
        List<Thread> workers = new ArrayList<>(bucketGroups.size());
        WorkerState[] states = new WorkerState[bucketGroups.size()];

        LOG.info("pollingQueue table={}.{} maxPendingBatches={} buckets={} pollerParallelism={}",
                options.getDatabase(), options.getTable(), maxPendingBatches, buckets.size(), bucketGroups.size());

        for (int i = 0; i < bucketGroups.size(); i++)
        {
            List<Integer> assignedBuckets = bucketGroups.get(i);
            WorkerState state = new WorkerState(assignedBuckets);
            states[i] = state;
            Thread worker = new Thread(() -> runBucketWorker(sourceOptions, state, emittedBatches, isOneShot(options)),
                    "pixels-poll-" + options.getTable() + "-worker-" + i);
            worker.setDaemon(true);
            worker.start();
            workers.add(worker);
        }

        long batchId = 0L;
        try
        {
            while (!Thread.currentThread().isInterrupted())
            {
                EmittedBatch emitted = emittedBatches.poll(200, TimeUnit.MILLISECONDS);
                if (emitted != null)
                {
                    Dataset<Row> batch = PixelsPollingBatchFetcher.toDataset(spark, sourceOptions, emitted.rows);
                    String effectiveSinkMode = options.sinkModeForBucket(emitted.bucketId);
                    PixelsDeltaMergeOptions bucketOptions = effectiveSinkMode.equals(options.getSinkMode())
                            ? options
                            : options.withSinkMode(effectiveSinkMode);
                    LOG.info("pollingProcess table={}.{} bucket={} batchId={} rows={} sinkMode={}",
                            options.getDatabase(), options.getTable(), emitted.bucketId, batchId,
                            emitted.rows.size(), effectiveSinkMode);
                    PixelsDeltaMergeJob.processBatch(batch, batchId++, bucketOptions);
                }

                if (isOneShot(options) && allWorkersStopped(states) && emittedBatches.isEmpty())
                {
                    return;
                }

                if (!isOneShot(options) && allWorkersStopped(states) && emittedBatches.isEmpty())
                {
                    throw new IllegalStateException("All polling workers stopped for table "
                            + options.getDatabase() + "." + options.getTable());
                }
            }
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        finally
        {
            for (Thread worker : workers)
            {
                worker.interrupt();
            }
        }
    }

    private static void runBucketWorker(
            PixelsSourceOptions sourceOptions,
            WorkerState state,
            BlockingQueue<EmittedBatch> emittedBatches,
            boolean oneShot)
    {
        try
        {
            while (!Thread.currentThread().isInterrupted())
            {
                for (int bucketId : state.bucketIds)
                {
                    try
                    {
                        PixelsPollingBatchFetcher.BucketBatch batch =
                                PixelsPollingBatchFetcher.pollBucket(sourceOptions, bucketId);
                        if (!batch.isEmpty())
                        {
                            LOG.info("pollingQueuePutStart table={}.{} bucket={} rows={} queueSize={}",
                                    sourceOptions.getDatabase(),
                                    sourceOptions.getTable(),
                                    bucketId,
                                    batch.size(),
                                    emittedBatches.size());
                            emittedBatches.put(new EmittedBatch(batch.getBucketId(), batch.getRows()));
                            LOG.info("pollingQueuePutEnd table={}.{} bucket={} rows={} queueSize={}",
                                    sourceOptions.getDatabase(),
                                    sourceOptions.getTable(),
                                    bucketId,
                                    batch.size(),
                                    emittedBatches.size());
                        }
                        if (oneShot)
                        {
                            continue;
                        }
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    catch (Exception e)
                    {
                        LOG.warn("bucket polling failed bucket={} table={}.{}; retrying after {} ms",
                                bucketId, sourceOptions.getDatabase(), sourceOptions.getTable(),
                                WORKER_RETRY_SLEEP_MS, e);
                        try
                        {
                            Thread.sleep(WORKER_RETRY_SLEEP_MS);
                        }
                        catch (InterruptedException interrupted)
                        {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                }
                if (oneShot)
                {
                    return;
                }
            }
        }
        finally
        {
            state.stopped = true;
        }
    }

    private static boolean allWorkersStopped(WorkerState[] states)
    {
        for (WorkerState state : states)
        {
            if (!state.stopped)
            {
                return false;
            }
        }
        return true;
    }

    private static Map<String, String> toSourceOptions(PixelsDeltaMergeOptions options)
    {
        Map<String, String> values = new LinkedHashMap<>();
        values.put(PixelsSourceOptions.HOST, options.getRpcHost());
        values.put(PixelsSourceOptions.PORT, String.valueOf(options.getRpcPort()));
        values.put(PixelsSourceOptions.DATABASE, options.getDatabase());
        values.put(PixelsSourceOptions.TABLE, options.getTable());
        values.put(PixelsSourceOptions.BENCHMARK, options.getBenchmark());
        values.put(PixelsSourceOptions.BUCKETS, joinBuckets(options.getBuckets()));
        values.put(PixelsSourceOptions.METADATA_HOST, options.getMetadataHost());
        values.put(PixelsSourceOptions.METADATA_PORT, String.valueOf(options.getMetadataPort()));
        return values;
    }

    private static String joinBuckets(List<Integer> buckets)
    {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < buckets.size(); i++)
        {
            if (i > 0)
            {
                builder.append(',');
            }
            builder.append(buckets.get(i));
        }
        return builder.toString();
    }

    private static boolean isOneShot(PixelsDeltaMergeOptions options)
    {
        return "once".equalsIgnoreCase(options.getTriggerMode())
                || "available-now".equalsIgnoreCase(options.getTriggerMode());
    }

    private static int resolvePollerParallelism(int bucketCount)
    {
        if (bucketCount <= 0)
        {
            return 1;
        }

        String envValue = System.getenv(POLLER_PARALLELISM_ENV);
        if (envValue != null && !envValue.trim().isEmpty())
        {
            return Math.max(1, Math.min(bucketCount, Integer.parseInt(envValue.trim())));
        }

        int configured = PixelsSparkConfig.instance().getIntOrDefault(
                PixelsSparkConfig.SOURCE_POLLER_PARALLELISM,
                DEFAULT_POLLER_PARALLELISM);
        return Math.max(1, Math.min(bucketCount, configured));
    }

    private static List<List<Integer>> groupBuckets(List<Integer> buckets, int pollerParallelism)
    {
        int groupCount = Math.max(1, Math.min(buckets.size(), pollerParallelism));
        List<List<Integer>> groups = new ArrayList<>(groupCount);
        for (int i = 0; i < groupCount; i++)
        {
            groups.add(new ArrayList<>());
        }
        for (int i = 0; i < buckets.size(); i++)
        {
            groups.get(i % groupCount).add(buckets.get(i));
        }
        return groups;
    }

    private static final class EmittedBatch
    {
        private final int bucketId;
        private final List<Row> rows;

        private EmittedBatch(int bucketId, List<Row> rows)
        {
            this.bucketId = bucketId;
            this.rows = rows;
        }
    }

    private static final class WorkerState
    {
        private final List<Integer> bucketIds;
        private volatile boolean stopped;

        private WorkerState(List<Integer> bucketIds)
        {
            this.bucketIds = bucketIds;
            this.stopped = false;
        }
    }
}
