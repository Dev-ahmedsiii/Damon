import express from "express";
import fs from "fs-extra";
import pino from "pino";
import { Boom } from "@hapi/boom";
import {
    makeWASocket,
    useMultiFileAuthState,
    delay,
    makeCacheableSignalKeyStore,
    DisconnectReason,
    fetchLatestBaileysVersion,
    downloadContentFromMessage
} from "@whiskeysockets/baileys";
import path from "path";
import { Mutex } from "async-mutex";
import helmet from "helmet";
import rateLimit from "express-rate-limit";
import cors from "cors";
import { fileURLToPath } from "url";
import { dirname } from "path";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// إعدادات الخادم
const PORT = process.env.PORT || 3000;
const RATE_LIMIT_WINDOW = 15 * 60 * 1000; // 15 دقيقة
const RATE_LIMIT_MAX = 100; // 100 طلب لكل نافذة

// تهيئة Express مع Middleware
const app = express();
app.use(helmet());
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// إعدادات Rate Limiting
const limiter = rateLimit({
    windowMs: RATE_LIMIT_WINDOW,
    max: RATE_LIMIT_MAX,
    message: "Too many requests from this IP, please try again later"
});
app.use(limiter);

// إعدادات الجلسة
const SESSION_ROOT = path.join(__dirname, "sessions");
const logger = pino({
    level: process.env.LOG_LEVEL || "info",
    transport: {
        target: "pino-pretty",
        options: {
            colorize: true,
            translateTime: "SYS:yyyy-mm-dd HH:MM:ss",
            ignore: "pid,hostname"
        }
    }
});

// تخزين الجلسات النشطة
const activeSockets = new Map();
const connectionLocks = new Map();

// دالة إنشاء مسار الجلسة
const getSessionPath = (phoneNumber) => path.join(SESSION_ROOT, phoneNumber);

// دالة إنشاء قفل لكل رقم
const getMutex = (phoneNumber) => {
    if (!connectionLocks.has(phoneNumber)) {
        connectionLocks.set(phoneNumber, new Mutex());
    }
    return connectionLocks.get(phoneNumber);
};

// دالة جمع معلومات ملفات الجلسة
async function getSessionFiles(phoneNumber) {
    const sessionPath = getSessionPath(phoneNumber);
    const files = [];

    try {
        // ملف الاعتماد
        const credsPath = path.join(sessionPath, "creds.json");
        if (await fs.pathExists(credsPath)) {
            const stats = await fs.stat(credsPath);
            files.push({
                name: "creds.json",
                path: credsPath,
                size: stats.size,
                type: "credentials",
                lastModified: stats.mtime
            });
        }

        // ملف الرسائل
        const messagesPath = path.join(sessionPath, "messages.json");
        if (await fs.pathExists(messagesPath)) {
            const stats = await fs.stat(messagesPath);
            files.push({
                name: "messages.json",
                path: messagesPath,
                size: stats.size,
                type: "messages",
                lastModified: stats.mtime
            });
        }

        // مجلد الوسائط
        const mediaPath = path.join(sessionPath, "media");
        if (await fs.pathExists(mediaPath)) {
            const mediaFiles = await fs.readdir(mediaPath);
            for (const file of mediaFiles) {
                const filePath = path.join(mediaPath, file);
                const stats = await fs.stat(filePath);
                files.push({
                    name: file,
                    path: filePath,
                    size: stats.size,
                    type: "media",
                    lastModified: stats.mtime
                });
            }
        }
    } catch (err) {
        logger.error(`Error reading session files for ${phoneNumber}:`, err);
    }

    return files;
}

// دالة إنشاء أرشيف للجلسة
async function createSessionArchive(phoneNumber) {
    const sessionPath = getSessionPath(phoneNumber);
    const archivePath = path.join(SESSION_ROOT, `session_${phoneNumber}_${Date.now()}.zip`);

    return new Promise((resolve, reject) => {
        const output = fs.createWriteStream(archivePath);
        const archive = archiver('zip', { zlib: { level: 9 } });

        output.on('close', () => resolve(archivePath));
        archive.on('error', err => reject(err));

        archive.pipe(output);
        archive.directory(sessionPath, false);
        archive.finalize();
    });
}

// دالة بدء تشغيل البوت
async function startBot(sock, phoneNumber) {
    logger.info(`Starting WhatsApp bot for ${phoneNumber}`);

    // handlers للبوت
    sock.ev.on("messages.upsert", async (m) => {
        const message = m.messages[0];
        if (!message.message) return;

        logger.info(`Received message from ${phoneNumber}:`, message);

        // يمكنك إضافة معالجة الرسائل هنا
        try {
            if (message.message.conversation) {
                const text = message.message.conversation.toLowerCase();

                if (text.includes("مرحبا") || text.includes("اهلا")) {
                    await sock.sendMessage(message.key.remoteJid, {
                        text: "مرحبا! كيف يمكنني مساعدتك؟"
                    });
                }
            }
        } catch (err) {
            logger.error("Error processing message:", err);
        }
    });

    sock.ev.on("presence.update", (update) => {
        logger.debug(`Presence update for ${phoneNumber}:`, update);
    });

    sock.ev.on("contacts.update", (update) => {
        logger.debug(`Contacts update for ${phoneNumber}:`, update);
    });

    sock.ev.on("groups.update", (update) => {
        logger.info(`Groups update for ${phoneNumber}:`, update);
    });
}

// دالة إعادة الاتصال
async function reconnectSocket(phoneNumber) {
    const releaseLock = await getMutex(phoneNumber).acquire();
    let sock;

    try {
        const sessionPath = getSessionPath(phoneNumber);
        await fs.ensureDir(sessionPath);

        const { state, saveCreds } = await useMultiFileAuthState(sessionPath);

        const version = await fetchLatestBaileysVersion();
        sock = makeWASocket({
            version: version.version,
            auth: {
                creds: state.creds,
                keys: makeCacheableSignalKeyStore(state.keys, logger)
            },
            logger,
            printQRInTerminal: false,
            browser: ["Ubuntu", "Chrome", "20.0.04"],
            connectTimeoutMs: 300000,
            defaultQueryTimeoutMs: 300000,
            keepAliveIntervalMs: 30000,
            retryRequestDelayMs: 2000,
            markOnlineOnConnect: false,
            syncFullHistory: false
        });

        activeSockets.set(phoneNumber, sock);

        sock.ev.on("creds.update", async () => {
            try {
                await saveCreds();
            } catch (err) {
                logger.error("Credentials save error:", err);
            }
        });

        sock.ev.on("connection.update", (update) => {
            const { connection, lastDisconnect } = update;

            if (connection === "open") {
                logger.info(`Reconnected successfully for ${phoneNumber}`);
            }

            if (connection === "close") {
                const statusCode = new Boom(lastDisconnect?.error).output?.statusCode;
                logger.warn(`Connection closed for ${phoneNumber}: ${statusCode}`);

                const shouldReconnect =
                    statusCode !== DisconnectReason.loggedOut &&
                    statusCode !== DisconnectReason.badSession &&
                    statusCode !== DisconnectReason.connectionReplaced;

                if (shouldReconnect) {
                    logger.info(`Attempting to reconnect for ${phoneNumber}...`);
                    setTimeout(() => reconnectSocket(phoneNumber), 5000);
                }
            }
        });

        logger.info(`Socket created for ${phoneNumber}`);
        return sock;
    } catch (err) {
        logger.error(`Reconnection error for ${phoneNumber}:`, err);
        setTimeout(() => reconnectSocket(phoneNumber), 10000);
        throw err;
    } finally {
        releaseLock();
    }
}

// دالة إنشاء جلسة جديدة
async function createNewSession(phoneNumber, res) {
    const releaseLock = await getMutex(phoneNumber).acquire();
    let sock;
    let timeout = setTimeout(() => {}, 0);

    try {
        const sessionPath = getSessionPath(phoneNumber);
        await fs.ensureDir(sessionPath);

        const { state, saveCreds } = await useMultiFileAuthState(sessionPath);

        const version = await fetchLatestBaileysVersion();
        sock = makeWASocket({
            version: version.version,
            auth: {
                creds: state.creds,
                keys: makeCacheableSignalKeyStore(state.keys, logger)
            },
            logger,
            printQRInTerminal: false,
            browser: ["Ubuntu", "Chrome", "20.0.04"],
            connectTimeoutMs: 300000,
            defaultQueryTimeoutMs: 300000,
            keepAliveIntervalMs: 30000,
            retryRequestDelayMs: 2000,
            markOnlineOnConnect: false,
            syncFullHistory: false
        });

        activeSockets.set(phoneNumber, sock);

        // إعدادات Timeout
        timeout = setTimeout(() => {
            if (!res.headersSent) {
                res.status(504).json({
                    error: "انتهت مهلة الاتصال، حاول مرة أخرى"
                });
            }
            cleanupSocket(phoneNumber, true);
        }, 300000); // 5 دقائق

        sock.ev.on("creds.update", async () => {
            try {
                await saveCreds();
            } catch (err) {
                logger.error("Credentials save error:", err);
            }
        });

        sock.ev.on("connection.update", async (update) => {
            const { connection, lastDisconnect, qr } = update;

            if (connection === "connecting") {
                logger.info(`Connecting to WhatsApp for ${phoneNumber}...`);
            }

            if (connection === "open") {
                clearTimeout(timeout);
                logger.info(`WhatsApp connected successfully for ${phoneNumber}`);

                const sessionFiles = await getSessionFiles(phoneNumber);

                if (!res.headersSent) {
                    res.json({
                        status: "connected",
                        message: "تم الاتصال بنجاح",
                        phoneNumber,
                        sessionPath: sessionPath,
                        sessionFiles: sessionFiles.map(f => ({
                            name: f.name,
                            size: f.size,
                            type: f.type,
                            lastModified: f.lastModified
                        })),
                        qr // يمكنك إرسال كود QR هنا إذا لزم الأمر
                    });
                }

                if (!sock.botStarted) {
                    sock.botStarted = true;
                    startBot(sock, phoneNumber);
                }
            }

            if (connection === "close") {
                clearTimeout(timeout);
                const statusCode = new Boom(lastDisconnect?.error).output?.statusCode;
                logger.warn(`Connection closed for ${phoneNumber}: ${statusCode}`);

                const shouldReconnect =
                    statusCode !== DisconnectReason.loggedOut &&
                    statusCode !== DisconnectReason.badSession &&
                    statusCode !== DisconnectReason.connectionReplaced;

                if (shouldReconnect) {
                    logger.info(`Attempting to reconnect for ${phoneNumber}...`);
                    setTimeout(() => reconnectSocket(phoneNumber), 5000);
                } else {
                    cleanupSocket(phoneNumber, true);
                    if (!res.headersSent) {
                        res.status(500).json({
                            error: "فشل الاتصال بواتساب، حاول مجددًا"
                        });
                    }
                }
            }
        });

        if (!sock.authState.creds.registered) {
            await delay(1500);
            if (sock) {
                try {
                    const code = await sock.requestPairingCode(phoneNumber, "DAMON512");
                    if (!res.headersSent) {
                        res.json({ code });
                    }
                    logger.info(`Pairing code generated for ${phoneNumber}`);
                } catch (err) {
                    logger.error("Pairing code error:", err);
                    if (!res.headersSent) {
                        res.status(500).json({
                            error: "تعذر إنشاء كود الربط، حاول مرة أخرى"
                        });
                    }
                    cleanupSocket(phoneNumber, true);
                }
            }
        }

    } catch (err) {
        logger.error("General connection error:", err);
        clearTimeout(timeout);
        if (!res.headersSent) {
            res.status(500).json({
                error: "حدث خطأ أثناء الاتصال، حاول مرة أخرى"
            });
        }
        cleanupSocket(phoneNumber, true);
        throw err;
    } finally {
        releaseLock();
    }
}

// دالة تنظيف الجلسة
async function cleanupSocket(phoneNumber, force = false) {
    const sock = activeSockets.get(phoneNumber);
    if (sock && (force || !sock.connected)) {
        try {
            sock.ev.removeAllListeners();
            await sock.end(undefined);
            activeSockets.delete(phoneNumber);
            logger.info(`Cleaned up socket for ${phoneNumber}`);
        } catch (err) {
            logger.error(`Error during cleanup for ${phoneNumber}:`, err);
        }
    }
}

// روت الاتصال
app.get("/connect", async (req, res) => {
    const num = req.query.number;
    if (!num) {
        return res.status(400).json({
            error: "يرجى إدخال رقم الهاتف في الرابط ?number="
        });
    }

    const phoneNumber = String(num).replace(/[^0-9]/g, "");
    if (phoneNumber.length < 8 || phoneNumber.length > 15) {
        return res.status(400).json({
            error: "رقم الهاتف غير صحيح"
        });
    }

    // التحقق من وجود جلسة نشطة
    const existingSocket = activeSockets.get(phoneNumber);
    if (existingSocket) {
        const sessionFiles = await getSessionFiles(phoneNumber);
        return res.json({
            status: "already_connected",
            message: "الرقم متصل بالفعل",
            phoneNumber,
            sessionPath: getSessionPath(phoneNumber),
            sessionFiles: sessionFiles.map(f => ({
                name: f.name,
                size: f.size,
                type: f.type,
                lastModified: f.lastModified
            }))
        });
    }

    // إنشاء جلسة جديدة
    try {
        await createNewSession(phoneNumber, res);
    } catch (err) {
        logger.error(`Error creating session for ${phoneNumber}:`, err);
        res.status(500).json({
            error: "حدث خطأ أثناء إنشاء الجلسة"
        });
    }
});

// روت الحصول على أرشيف الجلسة
app.get("/session/:phoneNumber/archive", async (req, res) => {
    const phoneNumber = req.params.phoneNumber.replace(/[^0-9]/g, "");

    try {
        const archivePath = await createSessionArchive(phoneNumber);
        res.download(archivePath, `session_${phoneNumber}.zip`, (err) => {
            fs.unlink(archivePath, () => {});
            if (err) {
                logger.error("Error sending archive:", err);
            }
        });
    } catch (err) {
        logger.error(`Error creating archive for ${phoneNumber}:`, err);
        res.status(500).json({
            error: "فشل إنشاء أرشيف الجلسة"
        });
    }
});

// روت disconnect
app.get("/disconnect/:phoneNumber", async (req, res) => {
    const phoneNumber = req.params.phoneNumber.replace(/[^0-9]/g, "");

    try {
        await cleanupSocket(phoneNumber, true);
        res.json({
            status: "disconnected",
            message: "تم قطع الاتصال بنجاح",
            phoneNumber
        });
    } catch (err) {
        logger.error(`Error disconnecting ${phoneNumber}:`, err);
        res.status(500).json({
            error: "فشل قطع الاتصال"
        });
    }
});

// روت الحالة
app.get("/status/:phoneNumber", async (req, res) => {
    const phoneNumber = req.params.phoneNumber.replace(/[^0-9]/g, "");

    const sock = activeSockets.get(phoneNumber);
    if (!sock) {
        return res.json({
            status: "disconnected",
            phoneNumber
        });
    }

    res.json({
        status: "connected",
        phoneNumber,
        isRegistered: sock.authState.creds.registered,
        connectionStatus: sock.connected ? "connected" : "connecting"
    });
});

// بدء الخادم
app.listen(PORT, () => {
    logger.info(`WhatsApp Bot Server running on port ${PORT}`);
    logger.info(`Session directory: ${SESSION_ROOT}`);
});

// معالجة الإغلاق النظيف
process.on("SIGINT", async () => {
    logger.info("Shutting down gracefully...");

    for (const [phoneNumber, sock] of activeSockets.entries()) {
        try {
            sock.ev.removeAllListeners();
            await sock.end(undefined);
            logger.info(`Cleaned up socket for ${phoneNumber}`);
        } catch (err) {
            logger.error(`Error during cleanup for ${phoneNumber}:`, err);
        }
    }

    process.exit(0);
});

process.on("SIGTERM", async () => {
    logger.info("Shutting down gracefully...");
    await cleanupAllSockets();
    process.exit(0);
});

async function cleanupAllSockets() {
    for (const [phoneNumber, sock] of activeSockets.entries()) {
        try {
            sock.ev.removeAllListeners();
            await sock.end(undefined);
            logger.info(`Cleaned up socket for ${phoneNumber}`);
        } catch (err) {
            logger.error(`Error during cleanup for ${phoneNumber}:`, err);
        }
    }
}

export default app;
