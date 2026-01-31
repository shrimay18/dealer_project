const express = require('express');
const { Pool } = require('pg');
const cors = require('cors');
const multer = require('multer');
const csv = require('csv-parser');
const fs = require('fs');
const format = require('pg-format');

const app = express();
app.use(cors());
app.use(express.json());

const pool = new Pool({
    user: 'postgres',
    host: 'localhost',
    database: 'dealer_analytics',
    password: 'password',
    port: 5435,
});

const upload = multer({ dest: 'uploads/' });

// --- CONFIGURATION: THE BRAIN OF THE SYSTEM ---
// This tells the backend how to handle each bucket type.
const BUCKET_CONFIG = {
    sales: {
        tableName: 'sales_data',
        columns: [
            { dbField: 'car_model', label: 'Car Model', type: 'text', mandatory: true },
            { dbField: 'car_color', label: 'Car Color', type: 'text', mandatory: false },
            { dbField: 'sale_amount', label: 'Sale Amount', type: 'number', mandatory: true },
            { dbField: 'discount_given', label: 'Discount', type: 'number', mandatory: false },
            { dbField: 'customer_city', label: 'City', type: 'text', mandatory: true },
            { dbField: 'payment_mode', label: 'Payment Mode', type: 'text', mandatory: false },
            { dbField: 'sales_person', label: 'Sales Person', type: 'text', mandatory: true },
            { dbField: 'sale_date', label: 'Sale Date', type: 'date', mandatory: true }
        ]
    },
    users: {
        tableName: 'users_data',
        columns: [
            { dbField: 'user_name', label: 'User Name', type: 'text', mandatory: true },
            { dbField: 'user_email', label: 'Email', type: 'text', mandatory: true },
            { dbField: 'lifetime_value', label: 'Lifetime Value (LTV)', type: 'number', mandatory: false },
            { dbField: 'age', label: 'Age', type: 'number', mandatory: false },
            { dbField: 'signup_date', label: 'Signup Date', type: 'date', mandatory: true }
        ]
    }
};

// 1. GET BUCKET SCHEMA
// The frontend calls this to know what columns to show in the Mapping Screen
app.get('/api/schema/:bucket', (req, res) => {
    const bucket = req.params.bucket;
    if (!BUCKET_CONFIG[bucket]) return res.status(404).send("Bucket not found");
    res.json(BUCKET_CONFIG[bucket].columns);
});

// 2. UPLOAD (Same as before)
app.post('/api/upload-preview', upload.single('file'), (req, res) => {
    fs.createReadStream(req.file.path)
        .pipe(csv())
        .on('headers', (headers) => {
            res.json({ headers, filename: req.file.filename });
        });
});

// 3. DYNAMIC SAVE
// Now handles any bucket by looking up the config
app.post('/api/save-data', (req, res) => {
    const { bucket, filename, mapping } = req.body;
    
    const config = BUCKET_CONFIG[bucket];
    if (!config) return res.status(400).send("Invalid bucket");

    const results = [];
    const dbColumns = config.columns.map(c => c.dbField); // e.g. ['car_model', 'sale_amount'...]

    fs.createReadStream(`uploads/${filename}`)
        .pipe(csv())
        .on('data', (data) => {
            const rowValues = [];
            
            config.columns.forEach(col => {
                const csvHeader = mapping[col.dbField]; // What the user mapped this to
                let value = data[csvHeader]; // The actual value from CSV

                // If not mapped, value is undefined. 
                // If it's mandatory and missing, we might have an issue, but we'll assume frontend validation for now.
                
                if (!value) {
                    value = null; // Send NULL to DB if missing
                } else if (col.type === 'number') {
                    value = parseFloat(value) || 0;
                } else if (col.type === 'date') {
                    value = new Date(value);
                }
                
                rowValues.push(value);
            });
            results.push(rowValues);
        })
        .on('end', async () => {
            if (results.length === 0) return res.send("No data");

            // Construct Query: INSERT INTO table (col1, col2) VALUES ...
            const sql = format(
                `INSERT INTO ${config.tableName} (${dbColumns.join(', ')}) VALUES %L`, 
                results
            );

            try {
                await pool.query(sql);
                res.send("Data imported successfully!");
            } catch (err) {
                console.error(err);
                res.status(500).send("Error saving data: " + err.message);
            }
        });
});

// 4. DYNAMIC REPORT
// 4. DYNAMIC REPORT WITH SAFETY CHECK
app.post('/api/report', async (req, res) => {
    const { bucket, metric, targetColumn, groupByColumn, filterYear } = req.body;
    
    const config = BUCKET_CONFIG[bucket];
    if (!config) return res.status(400).send("Invalid bucket");

    // --- SAFETY CHECK START ---
    // Does the requested 'targetColumn' actually exist in this bucket?
    const validTarget = config.columns.find(c => c.dbField === targetColumn);
    if (!validTarget && targetColumn) {
        return res.status(400).send(`Column '${targetColumn}' does not exist in ${bucket}`);
    }

    // Does the requested 'groupByColumn' actually exist?
    // If user sent 'car_model' but we are in 'users', this will be undefined.
    const validGroup = config.columns.find(c => c.dbField === groupByColumn);
    
    // If the group column is invalid for this bucket, force it to 'none'
    let finalGroupCol = (validGroup) ? groupByColumn : 'none';
    // --- SAFETY CHECK END ---

    let selectClause = "";
    let groupByClause = "";
    
    if (finalGroupCol && finalGroupCol !== 'none') {
        selectClause = `${finalGroupCol} as label, ${metric}(${targetColumn}) as value`;
        groupByClause = `GROUP BY ${finalGroupCol} ORDER BY value DESC`;
    } else {
        selectClause = `'Grand Total' as label, ${metric}(${targetColumn}) as value`;
        groupByClause = "";
    }

    let sql = `SELECT ${selectClause} FROM ${config.tableName}`;
    let params = [];
    let whereConditions = [];
    let paramIndex = 1;

    if (filterYear) {
        const dateCol = config.columns.find(c => c.type === 'date');
        if (dateCol) {
            whereConditions.push(`EXTRACT(YEAR FROM ${dateCol.dbField}) = $${paramIndex}`);
            params.push(filterYear);
            paramIndex++;
        }
    }

    if (whereConditions.length > 0) {
        sql += " WHERE " + whereConditions.join(" AND ");
    }
    
    sql += " " + groupByClause;

    try {
        const result = await pool.query(sql, params);
        res.json(result.rows);
    } catch (err) {
        console.error(err);
        res.status(500).send(err.message);
    }
});

app.post('/api/undo-upload', async (req, res) => {
    const { bucket } = req.body;
    const config = BUCKET_CONFIG[bucket];
    if (!config) return res.status(400).send("Invalid bucket");

    // Logic: Find the latest 'uploaded_at' time and delete rows matching it
    const sql = `
        DELETE FROM ${config.tableName} 
        WHERE uploaded_at = (
            SELECT MAX(uploaded_at) FROM ${config.tableName}
        )
    `;

    try {
        const result = await pool.query(sql);
        // result.rowCount tells us how many rows were deleted
        if (result.rowCount === 0) {
            res.send("Nothing to undo (Table is empty).");
        } else {
            res.send(`Successfully removed ${result.rowCount} rows from the last upload.`);
        }
    } catch (err) {
        res.status(500).send(err.message);
    }
});

// 6. CLEAR WHOLE BUCKET
// Danger zone: Wipes the entire table
app.delete('/api/clear-data/:bucket', async (req, res) => {
    const { bucket } = req.params;
    const config = BUCKET_CONFIG[bucket];
    if (!config) return res.status(400).send("Invalid bucket");

    try {
        // TRUNCATE is faster than DELETE for clearing tables
        await pool.query(`TRUNCATE TABLE ${config.tableName}`);
        res.send(`All data in '${bucket}' has been deleted.`);
    } catch (err) {
        res.status(500).send(err.message);
    }
});

app.listen(3001, () => console.log('Server running on 3001'));