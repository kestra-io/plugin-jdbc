package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.plugin.jdbc.AbstractCellConverter;
import io.kestra.plugin.jdbc.AbstractJdbcBatch;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.time.ZoneId;
import java.util.Arrays;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Bulk insert rows into Apache IoTDB using prepared statements",
    description = """
        Reads ION-formatted data from Kestra internal storage and performs JDBC batch inserts.
        Data is processed in chunks (default 1,000 rows). Provide `columns` when input rows are maps so the
        column order matches the INSERT placeholders.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Fetch rows from an Apache IoTDB table and bulk insert them into another table",
            full = true,
            code = """
                id: iotdb_batch
                namespace: company.team

                tasks:
                  - id: extract
                    type: io.kestra.plugin.jdbc.iotdb.Query
                    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
                    username: "{{ secret('IOTDB_USERNAME') }}"
                    password: "{{ secret('IOTDB_PASSWORD') }}"
                    sql: SELECT time, device, temperature, note FROM readings
                    fetchType: STORE

                  - id: insert
                    type: io.kestra.plugin.jdbc.iotdb.Batch
                    from: "{{ outputs.extract.uri }}"
                    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
                    username: "{{ secret('IOTDB_USERNAME') }}"
                    password: "{{ secret('IOTDB_PASSWORD') }}"
                    sql: INSERT INTO readings_archive (time, device, temperature, note) VALUES (?, ?, ?, ?)
                    columns: [time, device, temperature, note]
                """
        )
    },
    metrics = {
        @Metric(name = "records", type = Counter.TYPE, unit = "records", description = "The number of records processed."),
        @Metric(name = "updated", type = Counter.TYPE, unit = "records", description = "The number of records updated."),
        @Metric(name = "query", type = Counter.TYPE, unit = "queries", description = "The number of batch queries executed."),
        @Metric(name = "duration", type = Timer.TYPE, description = "The duration of the batch execution, including input handling and retries."),
        @Metric(name = "rows.affected", type = Counter.TYPE, unit = "rows", description = "The number of rows affected, as reported by the JDBC driver.")
    }
)
public class Batch extends AbstractJdbcBatch implements IotdbConnectionInterface {
    @Override
    protected AbstractCellConverter getCellConverter(ZoneId zoneId) {
        return new IotdbBatchCellConverter(zoneId);
    }

    // IoTDB executeBatch returns status codes; each batch entry inserts one input row.
    @Override
    protected int[] normalizeBatchCounts(int[] counts) {
        int[] normalized = new int[counts.length];
        Arrays.fill(normalized, 1);
        return normalized;
    }
}
