import { betterAuth } from "better-auth";
import { mongodbAdapter } from "better-auth/adapters/mongodb";

function createAuthClient(db, client, sendEmail) {
    return betterAuth({
        // Database adapter configuration
        database: mongodbAdapter(db, {
            client
        }),

        // Email/Password authentication settings
        emailAndPassword: {
            enabled: true,
            requireEmailVerification: true,
        },

        // Social login providers (Google)
        socialProviders: {
            google: {
                clientId: process.env.GOOGLE_CLIENT_ID,
                clientSecret: process.env.GOOGLE_CLIENT_SECRET,
                prompt: "select_account consent",
                accessType: "offline",
            },
        },

        // CORS and security settings
        trustedOrigins: [
            process.env.FRONTEND_URL,
            "http://localhost:3000"
        ],

        // Email verification logic
        emailVerification: {
            sendOnSignUp: true,
            sendVerificationEmail: async ({ user, url, token }) => {
                await sendEmail(
                    "verify",
                    user.email,
                    "Velora - Email Verification",
                    {
                        name: user.name,
                        backendURL: `${process.env.BACKEND_URL}/`,
                        redirectURL: `${process.env.FRONTEND_URL}/login`,
                        token: token
                    }
                );
            },
        },

        // Sign-up flow behavior
        signUp: {
            autoSignIn: false
        }
    });
}

export default createAuthClient;