require('dotenv').config();
const express = require('express');
const app = express();
const http = require('http');
const server = http.createServer(app);
const cors = require('cors');
const sql = require('./config/connectDB');

app.use(express.json());
app.use(express.urlencoded({limit: '300mb', extended: true }));
app.use(cors({
    origin: ['http://localhost:5173'],
    methods: ['GET', 'POST', 'PUT', 'DELETE', "OPTIONS"],
    allowedHeaders: ['Origin', 'Content-Type', 'Accept', 'Tokenizer', 'Authorization'],
    credentials: true
}));

app.get("/api/db/gateway/health", async (req,res)=>{
    res.status(200).json({
        status: "OK"
    })
})

app.post("/api/db/gateway/query", async (req, res) => {

    const {query} = req.body;

    sql.query(query, (err, suc)=>{
        if(err) {
            res.status(500).json({
                ...err
            });
        }else{
            res.status(200).json({
                ...suc
            });
        }
    })
});

app.post("/api/db/gateway/mutate", async (req, res) => {

    const {query} = req.body;

    sql.mutate(query, (err, suc)=>{
        if(err) {
            res.status(500).json({
                ...err
            });
        }else{
            res.status(200).json({
                ...suc
            });
        }
    })
});

server.listen(process.env.PORT, () => {
    console.log(`DB Gateway is running on port ${process.env.PORT}`);
});