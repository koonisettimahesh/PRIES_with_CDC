const request = require('supertest');
const app = require('../../src/app');

// Mock exportService so we don't need a real DB connection
jest.mock('../../src/services/exportService', () => ({
    getWatermark: jest.fn(),
    runExportJob: jest.fn().mockResolvedValue()
}));

const { getWatermark } = require('../../src/services/exportService');

describe('API Endpoints', () => {
    beforeEach(() => {
        jest.clearAllMocks();
    });

    describe('GET /health', () => {
        it('should return 200 OK', async () => {
            const res = await request(app).get('/health');
            expect(res.statusCode).toEqual(200);
            expect(res.body).toHaveProperty('status', 'ok');
        });
    });

    describe('POST /exports/full', () => {
        it('should return 400 without X-Consumer-ID header', async () => {
            const res = await request(app).post('/exports/full');
            expect(res.statusCode).toEqual(400);
        });

        it('should return 202 Accepted and start job with X-Consumer-ID', async () => {
            const res = await request(app)
                .post('/exports/full')
                .set('X-Consumer-ID', 'test-consumer');

            expect(res.statusCode).toEqual(202);
            expect(res.body).toHaveProperty('jobId');
            expect(res.body).toHaveProperty('status', 'started');
            expect(res.body).toHaveProperty('exportType', 'full');
        });
    });

    describe('POST /exports/incremental', () => {
        it('should fail if no prior watermark exists', async () => {
            getWatermark.mockResolvedValue(null);
            const res = await request(app)
                .post('/exports/incremental')
                .set('X-Consumer-ID', 'test-consumer');

            expect(res.statusCode).toEqual(400);
            expect(res.body.error).toMatch(/prior watermark/i);
        });

        it('should accept if watermark exists', async () => {
            getWatermark.mockResolvedValue(new Date());
            const res = await request(app)
                .post('/exports/incremental')
                .set('X-Consumer-ID', 'test-consumer');

            expect(res.statusCode).toEqual(202);
            expect(res.body).toHaveProperty('exportType', 'incremental');
        });
    });

    describe('POST /exports/delta', () => {
        it('should return 202 Accepted', async () => {
            getWatermark.mockResolvedValue(new Date());
            const res = await request(app)
                .post('/exports/delta')
                .set('X-Consumer-ID', 'test-consumer');

            expect(res.statusCode).toEqual(202);
            expect(res.body).toHaveProperty('exportType', 'delta');
        });
    });

    describe('GET /exports/watermark', () => {
        it('should return 404 if no watermark found', async () => {
            getWatermark.mockResolvedValue(null);
            const res = await request(app)
                .get('/exports/watermark')
                .set('X-Consumer-ID', 'test-consumer');

            expect(res.statusCode).toEqual(404);
        });

        it('should return 200 and watermark timestamp', async () => {
            const date = new Date('2026-01-01T00:00:00.000Z');
            getWatermark.mockResolvedValue(date);
            const res = await request(app)
                .get('/exports/watermark')
                .set('X-Consumer-ID', 'test-consumer');

            expect(res.statusCode).toEqual(200);
            expect(res.body.lastExportedAt).toEqual(date.toISOString());
            expect(res.body.consumerId).toEqual('test-consumer');
        });
    });
});
