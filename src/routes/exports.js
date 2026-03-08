const express = require('express');
const { v4: uuidv4 } = require('uuid');
const { getWatermark, runExportJob } = require('../services/exportService');

const router = express.Router();

function requireConsumer(req, res, next) {
    const consumerId = req.headers['x-consumer-id'];
    if (!consumerId) {
        return res.status(400).json({ error: 'Missing X-Consumer-ID header' });
    }
    req.consumerId = consumerId;
    next();
}

router.get('/watermark', requireConsumer, async (req, res) => {
    try {
        const watermark = await getWatermark(req.consumerId);
        if (!watermark) {
            return res.status(404).json({ error: 'No watermark found for consumer' });
        }
        res.status(200).json({
            consumerId: req.consumerId,
            lastExportedAt: watermark.toISOString()
        });
    } catch (error) {
        console.error(error);
        res.status(500).json({ error: 'Internal Server Error' });
    }
});

function handleExport(exportType) {
    return async (req, res) => {
        try {
            const consumerId = req.consumerId;
            const jobId = uuidv4();
            const timestamp = Date.now();
            const outputFilename = `${exportType}_${consumerId}_${timestamp}.csv`;

            // If it's incremental or delta, we might need to check if watermark exists 
            // according to my service logic. But for delta, it acts as full if no watermark.
            // For incremental, it fails if no watermark. Let's handle that.
            if (exportType === 'incremental') {
                const watermark = await getWatermark(consumerId);
                if (!watermark) {
                    return res.status(400).json({ error: 'Cannot perform incremental export without a prior watermark' });
                }
            }

            // Fire and forget
            runExportJob(jobId, consumerId, exportType, outputFilename).catch(console.error);

            res.status(202).json({
                jobId,
                status: 'started',
                exportType,
                outputFilename
            });
        } catch (error) {
            console.error(error);
            res.status(500).json({ error: 'Internal Server Error' });
        }
    };
}

router.post('/full', requireConsumer, handleExport('full'));
router.post('/incremental', requireConsumer, handleExport('incremental'));
router.post('/delta', requireConsumer, handleExport('delta'));

module.exports = router;
