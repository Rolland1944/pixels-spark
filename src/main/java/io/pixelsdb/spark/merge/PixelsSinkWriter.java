package io.pixelsdb.spark.merge;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

interface PixelsSinkWriter
{
    void write(Dataset<Row> batch, Long batchId, PixelsDeltaMergeOptions options);
}
