const oracledb = require('oracledb');
const fs = require('fs');
const csv = require('csv-parser');
const fastCsv = require('fast-csv');

const BATCH_SIZE = 1000; // Can adjust for testing (e.g., 1)
let batchNumber = 0;

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

async function updateHTPFactors(csvFilePath, notFoundCsvPath) {
    let connection;
    let totalUpdates = 0;
    const notFoundIds = [];
    let batch = [];

    try {
        connection = await oracledb.getConnection({
            user: 'DIGITAL',
            password: 'l#phi1Ag',
            connectString: `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=art-exaprod-scan.arcci.local)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=NEUTRNOS.client.exaprod.oraclevcn.com)))`
        });

        console.log("Connected to Oracle DB successfully!");

        const stream = fs.createReadStream(csvFilePath).pipe(csv());

        stream.on('data', async (row) => {
            batch.push({
                NATIONAL_ID: row.LA_NATIONAL_ID,
                HTP_RETAIL_TPL: row.LA_HTP_RETAIL_TPL,
                HTP_RETAIL_SMART: row.LA_HTP_RETAIL_SMART,
                HTP_RETAIL_COMP: row.LA_HTP_RETAIL_COMP
            });

            if (batch.length >= BATCH_SIZE) {
                stream.pause(); // pause stream while processing
                batchNumber++;
                const updates = await processBatch(batch, connection, notFoundIds, batchNumber);
                totalUpdates += updates;
                batch = [];
                stream.resume(); // resume stream after processing
            }
        });

        stream.on('end', async () => {
            // Process any remaining rows
            if (batch.length > 0) {
                batchNumber++;
                const updates = await processBatch(batch, connection, notFoundIds, batchNumber);
                totalUpdates += updates;
            }

            // Write not found IDs to CSV
            if (notFoundIds.length > 0) {
                const ws = fs.createWriteStream(notFoundCsvPath);
                fastCsv.write(notFoundIds.map(id => ({ NATIONAL_ID: id })), { headers: true }).pipe(ws);
                console.log(`Not found IDs written to ${notFoundCsvPath}`);
            }

            console.log(`\nAll batches processed.`);
            console.log(`Total rows updated: ${totalUpdates}`);
            console.log(`Total IDs not found: ${notFoundIds.length}`);

            // Close connection
            try {
                await connection.close();
                console.log("Connection closed.");
            } catch (err) {
                console.error("Error closing connection:", err);
            }
        });

        stream.on('error', (err) => {
            console.error("Error reading CSV:", err);
        });

    } catch (err) {
        console.error("Error:", err);
        if (connection) {
            try {
                await connection.close();
            } catch { }
        }
    }
}

let totalUpdates = 0;
async function processBatch(batch, connection, notFoundIds, batchNumber) {
    let batchUpdates = 0;

    if (batch.length === 0) return batchUpdates;

    try {
        const binds = batch.map(row => ({
            tpl: row.HTP_RETAIL_TPL,
            smart: row.HTP_RETAIL_SMART,
            comp: row.HTP_RETAIL_COMP,
            nid: row.NATIONAL_ID
        }));

        // executeMany returns an object with rowsAffected as TOTAL affected count
        const result = await connection.executeMany(
            `
  MERGE INTO DIGITAL."HTP_FACTOR" t
  USING (
    SELECT :nid AS NATIONAL_ID,
           :tpl AS HTP_RETAIL_TPL,
           :smart AS HTP_RETAIL_SMART,
           :comp AS HTP_RETAIL_COMP
    FROM dual
  ) s
  ON (t.NATIONAL_ID = s.NATIONAL_ID)
  WHEN MATCHED THEN 
    UPDATE SET 
      t.HTP_RETAIL_TPL   = s.HTP_RETAIL_TPL,
      t.HTP_RETAIL_SMART = s.HTP_RETAIL_SMART,
      t.HTP_RETAIL_COMP  = s.HTP_RETAIL_COMP
  WHEN NOT MATCHED THEN 
    INSERT (
      NATIONAL_ID, HTP_RETAIL_TPL, HTP_RETAIL_SMART, HTP_RETAIL_COMP
    )
    VALUES (
      s.NATIONAL_ID, s.HTP_RETAIL_TPL, s.HTP_RETAIL_SMART, s.HTP_RETAIL_COMP
    )
  `,
            binds,
            { autoCommit: true }
        );


        batchUpdates = result.rowsAffected || 0;
        totalUpdates += batchUpdates;
        // Detect which NATIONAL_IDs were not updated (optional)
        // Because rowsAffected is total, we cannot know exact per-row with executeMany
        // So for missing NATIONAL_IDs, you can optionally run a SELECT beforehand
        // For large datasets, skipping per-row check is faster

        console.log(`Batch ${batchNumber} processed (${batch.length} rows). Total updates in this batch: ${batchUpdates} - total updated until now - ${totalUpdates}`);

        await sleep(1000);

    } catch (err) {
        console.error(`Error processing batch ${batchNumber}:`, err);
        // If batch fails completely, optionally mark all NATIONAL_IDs as not found
        batch.forEach(row => notFoundIds.push(row.NATIONAL_ID));
    }

    return batchUpdates;
}


// Call the function
updateHTPFactors('sheet5.csv', 'not_found_ids.csv');
// SHEET 1 -> 900002 Records

// Batch 180 processed (1000 rows). Total updates in this batch: 966
// SHEET 1 LOGS:

// All batches processed.
// Total rows updated: 690656
// Total IDs not found: 0
// Connection closed.


// SHEET 2 LOGS:

// All batches processed.
// Total rows updated: 865629
// Total IDs not found: 0
// Connection closed.

// 1556285


// SHEET 3 LOGS:
// 769708

// 3rd completed now 4th


// SHEET 4 :

// All batches processed.
// Total rows updated: 769552
// Total IDs not found: 0
// Connection closed.

// SHEET 5 :

// All batches processed.
// Total rows updated: 625941
// Total IDs not found: 0
// Connection closed.


// UPSERT STARTED NOW:
