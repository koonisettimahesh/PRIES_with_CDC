const { getWatermark, runExportJob } = require('../../src/services/exportService');
const pool = require('../../src/db');
const fs = require('fs');
const QueryStream = require('pg-query-stream');
const EventEmitter = require('events');

jest.mock('../../src/db', () => ({
    connect: jest.fn()
}));
jest.mock('fs', () => ({
    existsSync: jest.fn(),
    mkdirSync: jest.fn(),
    createWriteStream: jest.fn(),
    unlinkSync: jest.fn()
}));
jest.mock('pg-query-stream');
jest.mock('csv-writer', () => ({
    createObjectCsvStringifier: jest.fn(() => ({
        getHeaderString: jest.fn().mockReturnValue('header\n'),
        stringifyRecords: jest.fn().mockReturnValue('record1\n')
    }))
}));
jest.mock('../../src/services/logger', () => ({
    log: jest.fn(),
    logError: jest.fn()
}));

const mockClient = {
    query: jest.fn(),
    release: jest.fn()
};

describe('exportService', () => {
    let mockStream;
    let mockWriteStream;

    beforeEach(() => {
        jest.clearAllMocks();
        pool.connect.mockResolvedValue(mockClient);
        fs.existsSync.mockReturnValue(true);

        mockStream = new EventEmitter();
        mockWriteStream = new EventEmitter();
        mockWriteStream.write = jest.fn();
        mockWriteStream.end = jest.fn(() => mockWriteStream.emit('finish'));

        fs.createWriteStream.mockReturnValue(mockWriteStream);
    });

    describe('getWatermark', () => {
        it('should return null if no watermark found', async () => {
            mockClient.query.mockResolvedValue({ rows: [] });
            const res = await getWatermark('consumer-1');
            expect(res).toBeNull();
            expect(mockClient.release).toHaveBeenCalled();
        });

        it('should return date if watermark found', async () => {
            const date = new Date('2026-01-01T00:00:00Z');
            mockClient.query.mockResolvedValue({ rows: [{ last_exported_at: date }] });
            const res = await getWatermark('consumer-1');
            expect(res).toEqual(date);
        });
    });

    describe('runExportJob', () => {
        it('should fail with invalid exportType', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [] });
                }
                return mockStream;
            });

            await runExportJob('job-1', 'consumer-1', 'invalid_type', 'out.csv');

            expect(mockClient.query).toHaveBeenCalledWith('BEGIN');
            expect(mockClient.query).toHaveBeenCalledWith('ROLLBACK');
            expect(mockClient.release).toHaveBeenCalled();
        });

        it('should run full export successfully', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'COMMIT' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [] });
                    if (q.includes('INSERT INTO watermarks')) return Promise.resolve();
                }
                return mockStream;
            });

            const jobPromise = runExportJob('job-1', 'consumer-1', 'full', 'out.csv');

            setTimeout(() => {
                mockStream.emit('data', {
                    id: '1', name: 'John', email: 'j@example.com',
                    created_at: new Date('2026-01-01').toISOString(),
                    updated_at: new Date('2026-01-02').toISOString(),
                    is_deleted: false
                });
                mockStream.emit('end');
            }, 10);

            await jobPromise;

            expect(mockClient.query).toHaveBeenCalledWith('COMMIT');
        });

        it('should fail incremental export if no watermark', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [] });
                }
                return mockStream;
            });

            await runExportJob('job-1', 'consumer-1', 'incremental', 'out.csv');
            expect(mockClient.query).toHaveBeenCalledWith('ROLLBACK');
        });

        it('should run incremental export successfully given watermark', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'COMMIT' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [{ last_exported_at: new Date('2026-01-01') }] });
                    if (q.includes('INSERT INTO watermarks')) return Promise.resolve();
                }
                return mockStream;
            });

            const jobPromise = runExportJob('job-1', 'consumer-1', 'incremental', 'out.csv');

            setTimeout(() => {
                mockStream.emit('end');
            }, 10);

            await jobPromise;
            expect(mockClient.query).toHaveBeenCalledWith('COMMIT');
        });

        it('should run delta export successfully with operations', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'COMMIT' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [{ last_exported_at: new Date('2026-01-01') }] });
                    if (q.includes('INSERT INTO watermarks')) return Promise.resolve();
                }
                return mockStream;
            });

            const jobPromise = runExportJob('job-1', 'consumer-1', 'delta', 'out.csv');

            setTimeout(() => {
                mockStream.emit('data', {
                    created_at: new Date('2026-01-02T10:00:00Z'),
                    updated_at: new Date('2026-01-02T10:00:00Z'),
                    is_deleted: false
                });
                mockStream.emit('data', {
                    created_at: new Date('2026-01-02T10:00:00Z'),
                    updated_at: new Date('2026-01-02T11:00:00Z'),
                    is_deleted: false
                });
                mockStream.emit('data', {
                    created_at: new Date('2026-01-02T10:00:00Z'),
                    updated_at: new Date('2026-01-02T12:00:00Z'),
                    is_deleted: true
                });
                mockStream.emit('end');
            }, 10);

            await jobPromise;
            expect(mockClient.query).toHaveBeenCalledWith('COMMIT');
        });

        it('should run delta export successfully with NO watermark (acts as full)', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'COMMIT' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [] });
                    if (q.includes('INSERT INTO watermarks')) return Promise.resolve();
                }
                return mockStream;
            });

            const jobPromise = runExportJob('job-1', 'consumer-1', 'delta', 'out.csv');

            setTimeout(() => {
                mockStream.emit('end');
            }, 10);

            await jobPromise;
            expect(mockClient.query).toHaveBeenCalledWith('COMMIT');
        });

        it('should handle stream error', async () => {
            mockClient.query.mockImplementation((q) => {
                if (typeof q === 'string') {
                    if (q === 'BEGIN' || q === 'ROLLBACK') return Promise.resolve();
                    if (q.includes('SELECT last_exported_at')) return Promise.resolve({ rows: [] });
                }
                return mockStream;
            });

            const jobPromise = runExportJob('job-1', 'consumer-1', 'full', 'out.csv');

            setTimeout(() => {
                mockStream.emit('error', new Error('Stream failed'));
            }, 10);

            await jobPromise;
            expect(mockClient.query).toHaveBeenCalledWith('ROLLBACK');
        });
    });
});
