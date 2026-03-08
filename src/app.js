const express = require('express');

const app = express();

app.use(express.json());

// Healthcheck endpoint
app.get('/health', (req, res) => {
    res.status(200).json({
        status: "ok",
        timestamp: new Date().toISOString()
    });
});

const exportsRouter = require('./routes/exports');
app.use('/exports', exportsRouter);

module.exports = app;
