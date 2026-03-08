const fs = require('fs');
const path = require('path');
const QueryStream = require('pg-query-stream');
const { createObjectCsvStringifier } = require('csv-writer');
const pool = require('../db');
const { log, logError } = require('./logger');

const OUTPUT_DIR = path.join(__dirname, '../../output');

// Ensure output directory exists
if (!fs.existsSync(OUTPUT_DIR)) {
    fs.mkdirSync(OUTPUT_DIR, { recursive: true });
}

async function getWatermark(consumerId) {
    const client = await pool.connect();
    try {
        const result = await client.query(
            'SELECT last_exported_at FROM watermarks WHERE consumer_id = $1',
            [consumerId]
        );
        return result.rows.length ? result.rows[0].last_exported_at : null;
    } finally {
        client.release();
    }
}

async function runExportJob(jobId, consumerId, exportType, outputFilename) {
    const startTime = Date.now();
    log('Export job started', { jobId, consumerId, exportType });

    const client = await pool.connect();
    let rowsExported = 0;
    const outputPath = path.join(OUTPUT_DIR, outputFilename);

    // We'll use a transaction for reads to ensure consistency 
    // and to update the watermark atomically at the end.
    try {
        await client.query('BEGIN');

        // Note: For pg-query-stream with large datasets, it's safe to use a cursor
        // but it doesn't support complex transactions with updates cleanly in the same connection sometimes.
        // We'll read the data, keep track of the maximum updated_at, and then update at the end.

        let watermark = await getWatermark(consumerId);
        let queryText = '';
        let queryParams = [];

        if (exportType === 'full') {
            queryText = 'SELECT * FROM users WHERE is_deleted = false';
        } else if (exportType === 'incremental') {
            if (!watermark) {
                throw new Error("Cannot perform incremental export without a prior watermark");
            }
            queryText = 'SELECT * FROM users WHERE updated_at > $1 AND is_deleted = false';
            queryParams = [watermark];
        } else if (exportType === 'delta') {
            if (!watermark) {
                // If there's no watermark, delta implies full
                queryText = 'SELECT * FROM users';
            } else {
                queryText = 'SELECT * FROM users WHERE updated_at > $1';
                queryParams = [watermark];
            }
        } else {
            throw new Error(`Invalid exportType: ${exportType}`);
        }

        // Add order by to ensure stable ordering and correct watermark tracking
        queryText += ' ORDER BY updated_at ASC';

        const query = new QueryStream(queryText, queryParams);
        const stream = client.query(query);

        const writeStream = fs.createWriteStream(outputPath);

        // Setup headers
        const headers = [
            { id: 'id', title: 'id' },
            { id: 'name', title: 'name' },
            { id: 'email', title: 'email' },
            { id: 'created_at', title: 'created_at' },
            { id: 'updated_at', title: 'updated_at' },
            { id: 'is_deleted', title: 'is_deleted' }
        ];

        if (exportType === 'delta') {
            headers.unshift({ id: 'operation', title: 'operation' }); // Add to front
        }

        const csvStringifier = createObjectCsvStringifier({ header: headers });
        writeStream.write(csvStringifier.getHeaderString());

        let maxUpdatedAt = watermark;

        // Process stream
        await new Promise((resolve, reject) => {
            stream.on('data', (row) => {
                let csvRow = { ...row };

                // Track highest updated_at
                const rowUpdatedAt = new Date(row.updated_at);
                if (!maxUpdatedAt || rowUpdatedAt > new Date(maxUpdatedAt)) {
                    maxUpdatedAt = row.updated_at;
                }

                if (exportType === 'delta') {
                    if (row.is_deleted) {
                        csvRow.operation = 'DELETE';
                    } else if (new Date(row.created_at).getTime() === rowUpdatedAt.getTime()) {
                        csvRow.operation = 'INSERT';
                    } else {
                        csvRow.operation = 'UPDATE';
                    }
                }

                // Convert dates to ISO strings for output compatibility
                csvRow.created_at = new Date(row.created_at).toISOString();
                csvRow.updated_at = new Date(row.updated_at).toISOString();

                // Object stringifier expects chunks as arrays of objects
                writeStream.write(csvStringifier.stringifyRecords([csvRow]));
                rowsExported++;
            });

            stream.on('end', () => {
                writeStream.end();
            });

            writeStream.on('finish', resolve);

            stream.on('error', reject);
            writeStream.on('error', reject);
        });

        // Update watermark ONLY if job succeeds and we exported rows
        if (rowsExported > 0 && maxUpdatedAt) {
            await client.query(`
                INSERT INTO watermarks (consumer_id, last_exported_at, updated_at) 
                VALUES ($1, $2, NOW()) 
                ON CONFLICT (consumer_id)
                DO UPDATE SET last_exported_at = EXCLUDED.last_exported_at, updated_at = NOW()
            `, [consumerId, maxUpdatedAt]);
        }

        await client.query('COMMIT');

        const duration = Date.now() - startTime;
        log('Export job completed', { jobId, rowsExported, duration });

    } catch (error) {
        await client.query('ROLLBACK');
        logError('Export job failed', { jobId, error: error.message });
        // Attempt to remove the file if failure occurred
        if (fs.existsSync(outputPath)) {
            fs.unlinkSync(outputPath);
        }
    } finally {
        client.release();
    }
}

module.exports = {
    getWatermark,
    runExportJob
};
