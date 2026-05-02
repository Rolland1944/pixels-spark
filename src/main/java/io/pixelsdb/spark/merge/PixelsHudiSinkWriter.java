package io.pixelsdb.spark.merge;

import io.pixelsdb.spark.benchmark.BenchmarkTableDefinition;
import io.pixelsdb.spark.benchmark.BenchmarkTableRegistry;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructField;

import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

final class PixelsHudiSinkWriter implements PixelsSinkWriter
{
    private static final String OPERATION_UPSERT = "upsert";
    private static final String OPERATION_DELETE = "delete";

    @Override
    public void write(Dataset<Row> batch, Long batchId, PixelsDeltaMergeOptions options)
    {
        BenchmarkTableDefinition definition = BenchmarkTableRegistry.require(
                options.getBenchmark(),
                options.getTable());
        List<String> primaryKeys = definition.getPrimaryKeyColumns();
        String recordKeyField = effectiveRecordKeyField(options, primaryKeys);
        if (recordKeyField == null)
        {
            throw new IllegalStateException("Table " + options.getDatabase() + "." + options.getTable()
                    + " does not have a primary key in benchmark definition; pass --recordkey-field");
        }

        PixelsDeltaPreparedBatch preparedBatch = PixelsDeltaPreparedBatchFactory.prepare(
                batch,
                effectivePrimaryKeys(primaryKeys, recordKeyField),
                options);
        try
        {
            Dataset<Row> upserts = normalizeHudiColumns(hudiColumnsOnly(preparedBatch.getInserts()), options)
                    .unionByName(normalizeHudiColumns(hudiColumnsOnly(preparedBatch.getUpdates()), options));
            if (!upserts.isEmpty())
            {
                upserts.write()
                        .format("hudi")
                        .options(buildOptions(options, OPERATION_UPSERT, recordKeyField))
                        .mode("append")
                        .save(options.getTargetPath());
            }

            Dataset<Row> deletes = normalizeHudiColumns(hudiColumnsOnly(preparedBatch.getDeletes()), options);
            if (!deletes.isEmpty())
            {
                deletes.write()
                        .format("hudi")
                        .options(buildOptions(options, OPERATION_DELETE, recordKeyField))
                        .mode("append")
                        .save(options.getTargetPath());
            }
        }
        finally
        {
            preparedBatch.close();
        }
    }

    private static Map<String, String> buildOptions(
            PixelsDeltaMergeOptions options,
            String operation,
            String recordKeyField)
    {
        Map<String, String> hoodieOptions = new LinkedHashMap<>();
        hoodieOptions.put("hoodie.table.name", options.getHudiTableName());
        hoodieOptions.put("hoodie.datasource.write.table.type", options.getHudiTableType());
        hoodieOptions.put("hoodie.datasource.write.operation", operation);
        hoodieOptions.put("hoodie.datasource.write.recordkey.field", recordKeyField);
        hoodieOptions.put("hoodie.datasource.write.precombine.field", require(options.getHudiPrecombineField(),
                "Hudi precombine field is required"));
        hoodieOptions.put("hoodie.datasource.write.partitionpath.field", "");
        hoodieOptions.put("hoodie.datasource.write.keygenerator.class", options.getHudiKeyGeneratorClass());
        hoodieOptions.put("hoodie.index.type", options.getHudiIndexType().toUpperCase(Locale.ROOT));
        hoodieOptions.put("hoodie.metadata.enable", "true");
        hoodieOptions.put("hoodie.metadata.record.index.enable", "true");
        hoodieOptions.put("hoodie.metadata.global.record.level.index.enable", "true");
        hoodieOptions.put("hoodie.write.markers.type", "DIRECT");
        hoodieOptions.put("hoodie.compact.inline", String.valueOf(options.isHudiCompactInline()));
        hoodieOptions.put("hoodie.compact.schedule.inline",
                String.valueOf(options.isHudiCompactScheduleInline()));
        hoodieOptions.put("hoodie.compact.inline.trigger.strategy",
                options.getHudiCompactInlineTriggerStrategy());
        hoodieOptions.put("hoodie.compact.inline.max.delta.commits",
                String.valueOf(options.getHudiCompactInlineMaxDeltaCommits()));
        hoodieOptions.put("hoodie.datasource.compaction.async.enable",
                String.valueOf(options.isHudiCompactionAsyncEnable()));
        hoodieOptions.put("hoodie.datasource.write.streaming.disable.compaction",
                String.valueOf(options.isHudiStreamingDisableCompaction()));

        if (options.isHudiMetaSyncEnable())
        {
            hoodieOptions.put("hoodie.datasource.meta.sync.enable", "true");
            hoodieOptions.put("hoodie.datasource.meta_sync.condition.sync", "true");
            hoodieOptions.put("hoodie.datasource.hive_sync.enable", String.valueOf(options.isHudiHiveSyncEnable()));
            hoodieOptions.put("hoodie.datasource.hive_sync.mode", options.getHudiHiveSyncMode());
            putIfPresent(hoodieOptions, "hoodie.datasource.hive_sync.metastore.uris",
                    options.getHudiHiveSyncMetastoreUris());
            putIfPresent(hoodieOptions, "hoodie.datasource.hive_sync.database",
                    options.getHudiHiveSyncDatabase());
            putIfPresent(hoodieOptions, "hoodie.datasource.hive_sync.table",
                    options.getHudiHiveSyncTable());
            hoodieOptions.put("hoodie.datasource.hive_sync.use_jdbc", "false");
            hoodieOptions.put("hoodie.datasource.hive_sync.partition_fields", "");
            hoodieOptions.put("hoodie.datasource.hive_sync.partition_extractor_class",
                    "org.apache.hudi.hive.NonPartitionedExtractor");
            hoodieOptions.put("hoodie.datasource.hive_sync.support_timestamp", "true");
        }
        return hoodieOptions;
    }

    private static void putIfPresent(Map<String, String> options, String key, String value)
    {
        if (value != null && !value.trim().isEmpty())
        {
            options.put(key, value.trim());
        }
    }

    private static String require(String value, String message)
    {
        if (value == null || value.trim().isEmpty())
        {
            throw new IllegalArgumentException(message);
        }
        return value.trim();
    }

    private static Dataset<Row> hudiColumnsOnly(Dataset<Row> rows)
    {
        List<String> columns = new ArrayList<>();
        for (StructField field : rows.schema().fields())
        {
            if (!PixelsDeltaMergeColumns.BUCKET_ID.equals(field.name()))
            {
                columns.add(field.name());
            }
        }
        return rows.selectExpr(columns.toArray(new String[0]));
    }

    private static Dataset<Row> normalizeHudiColumns(Dataset<Row> rows, PixelsDeltaMergeOptions options)
    {
        Dataset<Row> normalized = alignToExistingHudiSchema(rows, options);
        if (!options.isHudiLowercaseColumns())
        {
            return normalized;
        }

        for (String column : normalized.columns())
        {
            String lower = column.toLowerCase(Locale.ROOT);
            if (!column.equals(lower))
            {
                normalized = normalized.withColumnRenamed(column, lower);
            }
        }
        return normalized;
    }

    private static Dataset<Row> alignToExistingHudiSchema(Dataset<Row> rows, PixelsDeltaMergeOptions options)
    {
        Map<String, String> targetColumnsByLowercase = new LinkedHashMap<>();
        try
        {
            for (StructField field : rows.sparkSession().read()
                    .format("hudi")
                    .load(options.getTargetPath())
                    .schema()
                    .fields())
            {
                if (!field.name().startsWith("_hoodie_"))
                {
                    targetColumnsByLowercase.put(field.name().toLowerCase(Locale.ROOT), field.name());
                }
            }
        }
        catch (RuntimeException ignored)
        {
            return rows;
        }

        Dataset<Row> normalized = rows;
        for (String column : rows.columns())
        {
            String targetColumn = targetColumnsByLowercase.get(column.toLowerCase(Locale.ROOT));
            if (targetColumn != null && !targetColumn.equals(column))
            {
                normalized = normalized.withColumnRenamed(column, targetColumn);
            }
        }
        return normalized;
    }

    private static String effectiveRecordKeyField(PixelsDeltaMergeOptions options, List<String> primaryKeys)
    {
        if (options.getHudiRecordKeyField() != null && !options.getHudiRecordKeyField().trim().isEmpty())
        {
            return options.getHudiRecordKeyField().trim();
        }
        if (primaryKeys.isEmpty())
        {
            return null;
        }
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < primaryKeys.size(); i++)
        {
            if (i > 0)
            {
                builder.append(',');
            }
            builder.append(primaryKeys.get(i));
        }
        return builder.toString();
    }

    private static List<String> effectivePrimaryKeys(List<String> primaryKeys, String recordKeyField)
    {
        if (!primaryKeys.isEmpty())
        {
            return primaryKeys;
        }
        List<String> keys = new ArrayList<>();
        for (String key : recordKeyField.split(","))
        {
            String trimmed = key.trim();
            if (!trimmed.isEmpty())
            {
                keys.add(trimmed);
            }
        }
        return keys;
    }
}
