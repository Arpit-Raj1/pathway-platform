import { createTransport } from "nodemailer";
import { compile } from "ejs";
import { join } from "path";
import { readFileSync } from "fs";

// In-memory cache to prevent re-reading/re-compiling templates on every email
const templateCache = {};

/**
 * Retrieves a compiled EJS template from cache or disk.
 * @param {string} templatePath - Absolute path to the template file
 */
const getTemplate = (templatePath) => {
    if (!templateCache[templatePath]) {
        const str = readFileSync(templatePath, "utf8");
        templateCache[templatePath] = compile(str);
    }
    return templateCache[templatePath];
};

/**
 * internal function to send the email.
 * Note: 'transport' and 'logger' are injected via .bind() in initEmail.
 */
const sendEmail = async (transport, logger, template, email, subject, vars) => {
    const templatePath = join(process.cwd(), "email_templates", `${template}.ejs`);

    try {
        const compiled = getTemplate(templatePath);
        const html = compiled(vars);

        const info = await transport.sendMail({
            from: process.env.SMTP_FROM,
            to: email,
            subject: subject,
            html,
        });
        
        logger.info(`SMTP | Email sent: ${info.messageId}`);
    } catch (err) {
        logger.error("SMTP | Error sending email:", err);
        throw new Error(`Unable to send email: ${err}`);
    }
};

/**
 * Initializes the SMTP transport and returns the sending function.
 * @param {object} logger - The logging instance
 */
const initEmail = async (logger) => {
    // Remove potential accidental quotes from env variables
    const cleanHost = process.env.SMTP_HOST ? process.env.SMTP_HOST.replace(/^["']|["']$/g, '') : '';

    const transport = createTransport({
        host: cleanHost,
        port: Number(process.env.SMTP_PORT),
        secure: Number(process.env.SMTP_PORT) === 465, // True for 465, false for other ports
        auth: {
            user: process.env.SMTP_USER,
            pass: process.env.SMTP_PASS,
        },
        pool: true, // Use pooled connections for better performance
        maxConnections: 5,
        maxMessages: 100,
    });

    try {
        await transport.verify();
        logger.info("SMTP | Connection verified successfully!");
    } catch (err) {
        logger.error("SMTP | Invalid email configuration:", err);
        throw new Error("Invalid email configuration!");
    }

    // Return the sendEmail function with 'transport' and 'logger' pre-filled (curried)
    return sendEmail.bind(null, transport, logger);
};

export default initEmail;