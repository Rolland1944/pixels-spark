package io.pixelsdb.spark.merge;

import io.pixelsdb.spark.benchmark.BenchmarkTableDefinition;
import io.pixelsdb.spark.benchmark.BenchmarkTableRegistry;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;

import java.util.Arrays;
import java.util.List;

final class PixelsDeltaSinkWriter implements PixelsSinkWriter
{
    @Override
    public void write(Dataset<Row> batch, Long batchId, PixelsDeltaMergeOptions options)
    {
        BenchmarkTableDefinition definition = BenchmarkTableRegistry.require(
                options.getBenchmark(),
                options.getTable());
        if (definition.getPrimaryKeyColumns().isEmpty())
        {
            throw new IllegalStateException("Table " + options.getDatabase() + "." + options.getTable()
                    + " does not have a primary key in benchmark definition");
        }

        SparkSession spark = batch.sparkSession();
        List<String> primaryKeys = definition.getPrimaryKeyColumns();
        StructType targetSchema = PixelsDeltaMergeSupport.targetSchema(batch.schema(), options);
        PixelsDeltaMergeSupport.ensureTargetTable(spark, targetSchema, options);
        PixelsDeltaMergeSupport.ensureTargetTableProperties(spark, options);
        PixelsDeltaMergeSupport.ensureTargetColumns(spark, targetSchema, options);
        PixelsDeltaMergeSupport.validateTargetSchema(spark, targetSchema, options);

        PixelsDeltaMergeContext context = new PixelsDeltaMergeContext(
                spark,
                options,
                targetSchema,
                primaryKeys,
                PixelsDeltaMergeSupport.buildMergeCondition(primaryKeys));

        PixelsDeltaPreparedBatch preparedBatch = PixelsDeltaPreparedBatchFactory.prepare(batch, primaryKeys, options);
        try
        {
            applyHandlers(
                    Arrays.asList(
                            new PixelsDeltaInsertHandler(),
                            new PixelsDeltaUpdateHandler(),
                            new PixelsDeltaDeleteHandler()),
                    Arrays.asList(
                            preparedBatch.getInserts(),
                            preparedBatch.getUpdates(),
                            preparedBatch.getDeletes()),
                    context);
        }
        finally
        {
            preparedBatch.close();
        }
    }

    private static void applyHandlers(
            List<PixelsDeltaOperationHandler> handlers,
            List<Dataset<Row>> operationBatches,
            PixelsDeltaMergeContext context)
    {
        for (int i = 0; i < handlers.size(); i++)
        {
            PixelsDeltaOperationHandler handler = handlers.get(i);
            Dataset<Row> rows = operationBatches.get(i);
            if (handler.canHandle(rows, context))
            {
                handler.handle(rows, context);
            }
        }
    }
}
