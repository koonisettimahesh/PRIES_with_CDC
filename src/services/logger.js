function log(event, data) {
    const logEntry = {
        timestamp: new Date().toISOString(),
        event,
        ...data
    };
    console.log(JSON.stringify(logEntry));
}

function logError(event, errorData) {
    const logEntry = {
        timestamp: new Date().toISOString(),
        event,
        ...errorData
    };
    console.error(JSON.stringify(logEntry));
}

module.exports = { log, logError };
