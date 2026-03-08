require('dotenv').config();
const app = require('./app');

const PORT = process.env.PORT || 8080;

app.listen(PORT, () => {
    console.log(JSON.stringify({
        msg: "Server internal log: Express started",
        port: PORT,
        status: "up"
    }));
});
